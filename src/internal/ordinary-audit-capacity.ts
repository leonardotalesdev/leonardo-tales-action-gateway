import { nativeRunId, operationId } from './action-allowance.js'
import {
  auditCapacityPolicy, auditCapacitySlots, AuditCapacityError, canAppendAuditCapacity, canReserveAuditCapacity,
  completionReservationBytes, preDispatchMaximumBytes, validateAuditCapacityEvent,
} from './audit-capacity.js'
import { computeSnapshotChecksum as digest } from './digest.js'
import { encodeExecutionAuditLine, planExecutionAuditAppend, readExecutionAuditBytes, type ExecutionAuditEvent } from './execution-audit.js'
import type { ExactActionBinding } from './gateway-contract.js'
import { actionAllowanceKind, LocalStoreError, type LocalRecord } from './local-store.js'
import type { projectProtectedAccounting } from './protected-accounting.js'

type Projection = Awaited<ReturnType<typeof projectProtectedAccounting>>
type OrdinaryClaim = 'result' | 'interruption'

const preparationKinds = [
  ['action-proposed', 'registered-proposal'],
  ['policy-evaluated', 'exact-approval-policy-allow'],
  ['execution-started', 'reserved-before-adapter'],
  ['execution-authority-granted', 'ephemeral-permit-created'],
] as const
const completionKinds = [
  ['execution-result-recorded', 'confirmed-success'],
  ['execution-result-recorded', 'confirmed-failure'],
  ['execution-result-recorded', 'execution-unknown'],
  ['reconciliation-started', 'interrupted-worker-no-retry'],
] as const

function requireOwner(condition: unknown): asserts condition {
  if (!condition) throw new LocalStoreError('corrupt-record')
}

function matchesEvent(event: ExecutionAuditEvent, owner: Pick<ExactActionBinding, 'projectId' | 'taskId' | 'runId' | 'proposalRef'>) {
  return event.projectId === owner.projectId && event.taskId === owner.taskId && event.runId === owner.runId
    && event.subjectRef.kind === 'proposal' && event.subjectRef.id === owner.proposalRef.id
    && event.subjectRef.revision === owner.proposalRef.revision
}

/** Price four new T5 lines. Sizing-only timestamps never become append plans. */
export function pricePreparation(journal: Uint8Array, projectId: string, binding: ExactActionBinding,
  fourEvents: readonly ExecutionAuditEvent[]): number {
  requireOwner(binding.projectId === projectId && fourEvents.length === preparationKinds.length)
  const prior = readExecutionAuditBytes(journal, projectId)
  const futureIds = new Set([...preparationKinds, ...completionKinds].map(([type, code]) =>
    `event-${digest([binding.proposalRef.id, binding.proposalRef.revision, type, code])}`))
  // An inherited line may have been outside the earlier producer contract. It
  // cannot supply evidence for this prospective hold.
  for (const { event } of prior) {
    requireOwner(!futureIds.has(event.id) && (event.subjectRef.kind !== 'proposal'
      || event.subjectRef.id !== binding.proposalRef.id
      || event.type === 'approval-requested' || event.type === 'approval-recorded'))
  }
  let previousHash = prior.at(-1)?.chainHash ?? null
  let byteLength = 0
  for (const [index, [type, code]] of preparationKinds.entries()) {
    const event = validateAuditCapacityEvent(fourEvents[index])
    requireOwner(matchesEvent(event, binding) && event.type === type && event.observationCode === code)
    const line = encodeExecutionAuditLine(event, prior.length + index + 1, previousHash)
    previousHash = line.envelope.chainHash
    byteLength += line.byteLength
  }
  if (byteLength > preDispatchMaximumBytes) throw new AuditCapacityError('invalid-capacity')
  return byteLength
}

/** Price an exact ordinary append from the same I2 view as the selected operation. */
export function priceOrdinaryAppend(journal: Uint8Array, projectId: string, projection: Projection,
  value: ExecutionAuditEvent, claim?: OrdinaryClaim): ReturnType<typeof planExecutionAuditAppend> | null {
  const event = validateAuditCapacityEvent(value)
  const operation = projection.selected?.value
  requireOwner(operation && projection.projectId === projectId && projection.journalBytes === journal.byteLength)
  const owner = { projectId, taskId: projection.taskId, runId: nativeRunId(operation.runId),
    proposalRef: { id: operationId(operation.key), revision: 1 } }
  requireOwner(matchesEvent(event, owner) && event.type !== 'reconciliation-decision-qualified')
  if (event.type === 'approval-recorded') requireOwner(event.actorId === projection.approverId)

  const requiredClaim = event.type === 'execution-result-recorded' ? 'result'
    : event.type === 'reconciliation-started' ? 'interruption' : undefined
  requireOwner(claim === requiredClaim)
  const plan = planExecutionAuditAppend(journal, projectId, event)
  let slotBytes = 0
  if (claim) {
    requireOwner(operation.phase === 'held' && operation.binding && matchesEvent(event, operation.binding))
    if (projection.slots) {
      requireOwner(projection.slots[claim] === (plan.byteLength === 0 ? 'spent' : 'outstanding'))
      if (plan.byteLength !== 0) slotBytes = auditCapacitySlots[claim]
    } else {
      // A verified inherited hold has no reservation and may use only the
      // unreserved space for an eligible T8 interruption.
      requireOwner(claim === 'interruption' && !projection.selected?.result)
    }
  } else if (event.type === 'approval-requested' || event.type === 'approval-recorded') {
    requireOwner(operation.phase === 'pending')
  } else {
    requireOwner(operation.phase === 'held' && projection.slots && !projection.slots.terminal)
  }
  return canAppendAuditCapacity(journal.byteLength, projection.outstandingBytes, plan.byteLength, slotBytes) ? plan : null
}

type Admission = Readonly<{ kind: 'held' | 'task-limit'; record: LocalRecord } | { kind: 'audit-capacity-exhausted' }>

/** Build the single operation-record replacement, keeping all evidence and pricing in one protected view. */
export function planOrdinaryAdmission(projection: Projection, binding: ExactActionBinding, preparationBytes: number): Admission {
  const operation = projection.selected?.value
  requireOwner(operation?.phase === 'pending' && !projection.selected?.result && !projection.slots
    && binding.projectId === projection.projectId && binding.taskId === projection.taskId
    && binding.runId === nativeRunId(operation.runId) && binding.baseRunRevision === operation.runRevision
    && binding.proposalRef.id === operationId(operation.key) && binding.proposalRef.revision === 1
    && binding.proposalDigest === operation.proposalDigest)
  if (!Number.isSafeInteger(preparationBytes) || preparationBytes <= 0 || preparationBytes > preDispatchMaximumBytes) {
    throw new AuditCapacityError('invalid-capacity')
  }
  const { digestVersion, ...payload } = operation
  const record = { kind: actionAllowanceKind, projectId: binding.projectId, id: binding.proposalRef.id, revision: 2, digestVersion }
  if (operation.amount > projection.totals.remaining) {
    return { kind: 'task-limit', record: { ...record,
      payload: { ...payload, binding, phase: 'blocked', refusalBasis: { reason: 'task_limit', ...projection.totals } } } }
  }
  if (!canReserveAuditCapacity(projection.journalBytes, projection.outstandingBytes, preparationBytes, completionReservationBytes)) {
    return { kind: 'audit-capacity-exhausted' }
  }
  return { kind: 'held', record: { ...record,
    payload: { ...payload, binding, phase: 'held', auditCapacityPlan: { policy: auditCapacityPolicy } } } }
}
