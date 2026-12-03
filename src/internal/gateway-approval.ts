import { computeSnapshotChecksum, type SnapshotChecksum } from './digest.js'
import { validateExecutionAuditEvent, type ExecutionAuditEnvelope, type ExecutionAuditEvent } from './execution-audit.js'
import { copyLocalJson, localId, LocalStoreError, localObject, localTimestamp } from './local-store.js'
import { ExecutionGatewayError, type ExactActionBinding, type ExactApprovalRequest, type ExactApprovalDecision } from './gateway-contract.js'
import type { ActionProposal } from './action-contract.js'
import type { Run } from './task-run.js'

export function approvalRequestId(binding: ExactActionBinding, hash: SnapshotChecksum) { return `approval-request-${hash(binding)}` }
export function approvalDecisionId(requestId: string) { return `approval-decision-${computeSnapshotChecksum(requestId)}` }

export function makeApprovalRequest(binding: ExactActionBinding, proposal: ActionProposal, createdAt: string, expiresAt: string,
  hash: SnapshotChecksum): ExactApprovalRequest {
  return parseApprovalRequest({ schemaVersion: 'exact-approval-request/v0.1', id: approvalRequestId(binding, hash),
    binding, proposal, createdAt, expiresAt }, binding, proposal, hash)
}
export function parseApprovalRequest(value: unknown, binding: ExactActionBinding, proposal: ActionProposal,
  hash: SnapshotChecksum): ExactApprovalRequest {
  try {
    const raw = localObject(copyLocalJson(value), ['schemaVersion', 'id', 'binding', 'proposal', 'createdAt', 'expiresAt'])
    if (raw.schemaVersion !== 'exact-approval-request/v0.1' || raw.id !== approvalRequestId(binding, hash)
      // Compare the normalized content independently of its identity hash.
      || computeSnapshotChecksum(raw.binding) !== computeSnapshotChecksum(binding)
      || computeSnapshotChecksum(raw.proposal) !== computeSnapshotChecksum(proposal)
      || !localTimestamp(raw.createdAt) || !localTimestamp(raw.expiresAt) || raw.expiresAt <= raw.createdAt) throw new Error()
    return Object.freeze(raw) as unknown as ExactApprovalRequest
  } catch { throw new ExecutionGatewayError('invalid-approval') }
}
export function parseApprovalDecision(value: unknown, request: ExactApprovalRequest, hash: SnapshotChecksum): ExactApprovalDecision {
  try {
    const raw = localObject(copyLocalJson(value), ['schemaVersion', 'id', 'requestId', 'requestDigest', 'bindingDigest',
      'approverId', 'decision', 'decidedAt'])
    if (raw.schemaVersion !== 'exact-approval-decision/v0.1' || raw.id !== approvalDecisionId(request.id)
      || raw.requestId !== request.id || raw.requestDigest !== hash(request)
      || raw.bindingDigest !== hash(request.binding) || !localId(raw.approverId)
      || !['APPROVED', 'DENIED'].includes(raw.decision as string) || !localTimestamp(raw.decidedAt)
      || raw.decidedAt < request.createdAt || raw.decidedAt >= request.expiresAt) throw new Error()
    return Object.freeze(raw) as unknown as ExactApprovalDecision
  } catch { throw new ExecutionGatewayError('invalid-approval') }
}

function nativeAuditIdentity(proposal: ActionProposal, type: ExecutionAuditEvent['type'], code: string) {
  return `event-${computeSnapshotChecksum([proposal.id, proposal.revision, type, code])}`
}

const proposalAuditCodes = [
  ['approval-requested', 'exact-action-requested'],
  ['approval-recorded', 'exact-action-approved'],
  ['approval-recorded', 'exact-action-denied'],
  ['action-proposed', 'registered-proposal'],
  ['policy-evaluated', 'exact-approval-policy-allow'],
  ['policy-evaluated', 'policy-allow'],
  ['execution-started', 'reserved-before-adapter'],
  ['execution-authority-granted', 'ephemeral-permit-created'],
  ['execution-result-recorded', 'confirmed-success'],
  ['execution-result-recorded', 'confirmed-failure'],
  ['execution-result-recorded', 'execution-unknown'],
  ['reconciliation-started', 'interrupted-worker-no-retry'],
] as const

export function nativeAuditEvent(proposal: ActionProposal, type: ExecutionAuditEvent['type'], code: string,
  occurredAt: string, actorId = 'action-gateway-host'): ExecutionAuditEvent {
  return validateExecutionAuditEvent({
    schemaVersion: 'execution-audit-event/v0.1', id: nativeAuditIdentity(proposal, type, code),
    projectId: proposal.projectId, taskId: proposal.taskId, runId: proposal.runId, type, actorId,
    occurredAt, observationCode: code, subjectRef: { kind: 'proposal', id: proposal.id, revision: proposal.revision },
  })
}

/** Check the approval anchors on a protected view, including lawful incomplete prefixes. */
export function verifyOrderedApprovalHistory(proposal: ActionProposal, run: Run, request: ExactApprovalRequest | null,
  decision: ExactApprovalDecision | null, events: readonly ExecutionAuditEnvelope[], approverId: string,
  inheritedJournalLength?: number) {
  const corrupt = () => { throw new LocalStoreError('corrupt-record') }
  if (decision && (!request || decision.approverId !== approverId)) corrupt()

  const waitId = request && `await-${computeSnapshotChecksum(request.id)}`
  const resolveId = decision && `resolve-${computeSnapshotChecksum(decision.id)}`
  const outcome = decision?.decision === 'APPROVED' ? 'approved' : 'denied'
  let waited = false
  let resolved = false
  for (const [index, event] of run.appliedEvents.entries()) {
    const refersToProposal = 'actionRef' in event && event.actionRef.id === proposal.id
    if (event.id === waitId || (event.type === 'await-approval' && refersToProposal)) {
      if (!request || event.type !== 'await-approval' || event.id !== waitId || event.actionRef.revision !== proposal.revision
        || !refersToProposal || index !== proposal.runRevision - 1 || event.expectedRevision !== proposal.runRevision
        || event.occurredAt < request.createdAt) corrupt()
      waited = true
    }
    if (event.id === resolveId || (event.type === 'resolve-approval' && refersToProposal)) {
      if (!decision || event.type !== 'resolve-approval' || event.id !== resolveId || event.actionRef.revision !== proposal.revision
        || !refersToProposal || index !== proposal.runRevision || event.expectedRevision !== proposal.runRevision + 1
        || event.approvalRef.id !== decision.id || event.approvalRef.revision !== 1
        || event.outcome !== outcome || event.occurredAt < decision.decidedAt) corrupt()
      resolved = true
    }
  }

  const requestEvent = request && nativeAuditEvent(proposal, 'approval-requested', 'exact-action-requested', request.createdAt)
  const decisionEvent = decision && nativeAuditEvent(proposal, 'approval-recorded', `exact-action-${outcome}`,
    decision.decidedAt, decision.approverId)
  // An inherited line can claim this owner by its derived ID even when its subject differs.
  const ownerIds = new Set(proposalAuditCodes.map(([type, code]) => nativeAuditIdentity(proposal, type, code)))
  let requestAnchored = false
  let decisionAnchored = false
  for (const { event, sequence } of events) {
    if (!ownerIds.has(event.id) && !(event.subjectRef.kind === 'proposal' && event.subjectRef.id === proposal.id)) continue
    const afterCut = inheritedJournalLength !== undefined && sequence > inheritedJournalLength
    if (requestEvent && computeSnapshotChecksum(event) === computeSnapshotChecksum(requestEvent)
      && !requestAnchored && !decisionAnchored) {
      if (afterCut && !waited) corrupt()
      requestAnchored = true
    } else if (decisionEvent && computeSnapshotChecksum(event) === computeSnapshotChecksum(decisionEvent) && !decisionAnchored) {
      if (afterCut && (!requestAnchored || !waited || !resolved)) corrupt()
      decisionAnchored = true
    } else {
      corrupt()
    }
  }
  if (requestAnchored && !decision && !waited) corrupt()
  return { requestAnchored, approvalComplete: waited && resolved && requestAnchored && decisionAnchored }
}
