import { createTaskAllowance, nativeRunId, type Operation } from './action-allowance.js'
import { auditCapacityPolicy, auditCapacitySlots, validateAuditCapacityEvent, verifyAuditCapacity } from './audit-capacity.js'
import { computeSnapshotChecksum as digest, type SnapshotChecksum } from './digest.js'
import { auditJournalByteLimit, ExecutionAuditError, readExecutionAuditBytes, type ExecutionAuditEnvelope, type ExecutionAuditEvent } from './execution-audit.js'
import { parseAttempt, parseStoredProposal } from './execution-gateway.js'
import { executionStateIdentity, validateExecutionState, type ExecutionState } from './execution-state.js'
import { approvalDecisionId, parseApprovalDecision, parseApprovalRequest, verifyOrderedApprovalHistory } from './gateway-approval.js'
import type { ExactActionBinding, ExactApprovalDecision, ExactApprovalRequest } from './gateway-contract.js'
import { policyInput } from './gateway-policy.js'
import { actionAllowanceKind, copyLocalJson, LocalStoreError, localObject, taskManifestId, type LocalRecord, type LocalRecordPort } from './local-store.js'
import { gatewayAgent, historicalDefinition, historicalProfile, reconstructReconciliationSubject } from './reconciliation.js'
import { qualificationEvent } from './reconciliation-decision.js'
import { isReconciliationRecordId, parseReconciliationDecision, reconciliationEventId, type ReconciliationRecord } from './reconciliation-record.js'
import { projectManifest, taskStoreIdentity } from './store-manifest.js'
import type { Run, RunEvent } from './task-run.js'
import { restoreRun, restoreTask } from './task-run-store.js'

type StateReader = Pick<LocalRecordPort, 'list' | 'checksumFor'>
type Configuration = ReturnType<typeof projectManifest>['configuration']
type Attempt = ReturnType<typeof parseAttempt>
type Proposal = ReturnType<typeof parseStoredProposal>['proposal']
type SlotState = 'outstanding' | 'spent' | 'retired'
type Terminal = 'native' | 'reconciliation' | null
type OperationSlots = Readonly<Record<keyof typeof auditCapacitySlots, SlotState> & { terminal: Terminal }>

type ClassifierInput = Readonly<{
  /** Stable snapshot of checksum-verified record envelopes. The caller establishes durability. */
  state: StateReader
  journal: Uint8Array
  projectId: string
  storeGeneration: string
  /** The caller supplies the projected historical manifest and membership proved by the cutover commitment. */
  inheritedHeld?: ReadonlySet<string>
  inheritedJournalLength?: number
}>

const collections = [actionAllowanceKind, 'tasks', 'runs', 'proposals', 'approval-requests', 'approval-decisions', 'execution', 'gateway-attempts'] as const
const proposalObservations = [
  ['approval-requested', 'exact-action-requested'], ['approval-recorded', 'exact-action-approved'],
  ['approval-recorded', 'exact-action-denied'], ['action-proposed', 'registered-proposal'],
  ['policy-evaluated', 'exact-approval-policy-allow'], ['execution-started', 'reserved-before-adapter'],
  ['execution-authority-granted', 'ephemeral-permit-created'], ['execution-result-recorded', 'confirmed-success'],
  ['execution-result-recorded', 'confirmed-failure'], ['execution-result-recorded', 'execution-unknown'],
  ['reconciliation-started', 'interrupted-worker-no-retry'],
] as const

type Owner = {
  row: LocalRecord
  operation: Operation
  marked: boolean
  run: Run
  proposal?: Proposal
  binding?: ExactActionBinding
  request?: ExactApprovalRequest
  decision?: ExactApprovalDecision
  attempt?: Attempt
  execution?: ExecutionState
  reconciliation?: ReconciliationRecord
  observations: ExecutionAuditEnvelope[]
  qualification?: ExecutionAuditEnvelope
}

function requireEvidence(condition: unknown): asserts condition {
  if (!condition) throw new LocalStoreError('corrupt-record')
}

function same(left: unknown, right: unknown) { return digest(left) === digest(right) }

function eventId(proposalId: string, type: string, code: string) {
  return `event-${digest([proposalId, 1, type, code])}`
}

export function proposalObservationIds(proposalId: string) {
  return proposalObservations.map(([type, code]) => eventId(proposalId, type, code))
}

function snapshot(state: StateReader, projectId: string, records: readonly (readonly LocalRecord[])[]) {
  const rows = new Map<string, Map<string, LocalRecord>>()
  for (const [index, kind] of collections.entries()) {
    const items = new Map<string, LocalRecord>()
    for (const record of records[index]) {
      requireEvidence(record.kind === kind && record.projectId === projectId && !items.has(record.id))
      items.set(record.id, record)
    }
    rows.set(kind, items)
  }

  return {
    checksumFor: (version: LocalRecord['digestVersion']) => state.checksumFor(version),
    find(kind: string, id: string) { return rows.get(kind)?.get(id) },
    entries(kind: string) { return [...(rows.get(kind)?.values() ?? [])] },
    async read(kind: string, id: string) { return rows.get(kind)?.get(id) ?? null },
  }
}

export function operationReader(projectId: string, taskId: string, configuration: Configuration) {
  const { parseOperation } = createTaskAllowance(projectId, taskId, configuration.task.cap, configuration)
  return (row: LocalRecord) => {
    if (!row.payload || typeof row.payload !== 'object' || !Object.hasOwn(row.payload, 'auditCapacityPlan')) {
      return { operation: parseOperation(row), marked: false }
    }
    const keys = ['key', 'runId', 'runRevision', 'createdAt', 'inputDigest', 'proposalDigest', 'amount', 'phase', 'binding', 'auditCapacityPlan']
    const { auditCapacityPlan, ...payload } = localObject(row.payload, keys)
    const plan = localObject(auditCapacityPlan, ['policy'])
    const operation = parseOperation({ ...row, payload })
    requireEvidence(plan.policy === auditCapacityPolicy && operation.phase === 'held')
    return { operation, marked: true }
  }
}

function linkedProposal(owner: Owner, row: LocalRecord, hash: SnapshotChecksum, configuration: Configuration, taskRevision: number) {
  const { operation, run } = owner
  const proposalRecord = parseStoredProposal(row, operation.digestVersion, hash)
  const { proposal, binding } = proposalRecord
  const { projectId, taskId, id: runId } = run
  const { action, revision, approverId } = configuration
  const actionRef = { id: action, revision }
  const definition = historicalDefinition(actionRef)
  const scope = { id: `scope-${hash(configuration)}`, revision: 1, projectId, taskId, runId, agentRef: gatewayAgent,
    expiresAt: configuration.task.expiresAt }
  const executionBinding = { projectId, taskId, runId, proposalRef: { id: row.id, revision: 1 }, proposalDigest: operation.proposalDigest }
  const identity = executionStateIdentity(executionBinding, hash)
  const expectedBinding = {
    ...executionBinding, taskRevision, baseRunRevision: operation.runRevision, agentRef: gatewayAgent, actionRef,
    policyProfileRef: { id: historicalProfile.id, revision: historicalProfile.revision },
    policyInputDigest: hash(policyInput(proposal, historicalProfile, false)),
    definitionDigest: hash(copyLocalJson(definition)), adapterRef: { id: 'action-gateway-local-handler', revision },
    scopeDigest: hash({ scope, approvers: [approverId] }), executionId: identity.id, executionIdentity: identity.executionIdentity,
  }
  localObject(proposal, ['schemaVersion', 'id', 'revision', 'projectId', 'taskId', 'runId', 'runRevision', 'agentRef',
    'actionRef', 'input', 'target', 'createdAt', 'category', 'riskContext', 'executionAvailable'])
  const input = localObject(proposal.input, ['payload', 'amount', 'unit', 'operationKey'])
  const { riskLevel, sideEffect, auditRequired, approvalMayBeRequired } = definition
  requireEvidence(proposalRecord.taskRevision === taskRevision && proposal.schemaVersion === 'action-proposal/v0.1'
    && proposal.projectId === projectId && proposal.taskId === taskId && proposal.runId === runId && proposal.revision === 1
    && proposal.runRevision === operation.runRevision && proposal.createdAt === operation.createdAt
    && proposal.category === definition.category && proposal.executionAvailable === definition.executionAvailable
    && same(proposal.riskContext, { riskLevel, sideEffect, auditRequired, approvalMayBeRequired })
    && same(proposal.actionRef, actionRef) && same(proposal.agentRef, gatewayAgent)
    && same(proposal.target, { kind: 'logical-operation', resource: operation.key })
    && input.operationKey === operation.key && input.amount === operation.amount && input.unit === configuration.task.unit
    && input.payload && typeof input.payload === 'object' && !Array.isArray(input.payload)
    && hash(input.payload) === operation.inputDigest && hash(proposal) === operation.proposalDigest
    && same(binding, expectedBinding) && (!operation.binding || same(binding, operation.binding)))
  return proposalRecord
}

function attachOwnerRecords(owner: Owner, view: ReturnType<typeof snapshot>, configuration: Configuration,
  taskRevision: number, linked: Set<LocalRecord>) {
  const { operation, row } = owner
  const proposalRow = view.find('proposals', row.id)
  requireEvidence(proposalRow || operation.phase === 'pending')
  if (!proposalRow) return

  const version = operation.digestVersion
  const hash = view.checksumFor(version)
  const { proposal, binding, requestId } = linkedProposal(owner, proposalRow, hash, configuration, taskRevision)
  linked.add(proposalRow)
  owner.proposal = proposal
  owner.binding = binding
  const requestRow = view.find('approval-requests', requestId)
  if (requestRow) {
    linked.add(requestRow)
    requireEvidence(requestRow.revision === 1 && requestRow.digestVersion === version)
    const request = parseApprovalRequest(requestRow.payload, binding, proposal, hash)
    requireEvidence(request.createdAt >= proposal.createdAt && request.expiresAt <= configuration.task.expiresAt)
    owner.request = request
    const decisionRow = view.find('approval-decisions', approvalDecisionId(request.id))
    if (decisionRow) {
      linked.add(decisionRow)
      requireEvidence(decisionRow.revision === 1 && decisionRow.digestVersion === version)
      owner.decision = parseApprovalDecision(decisionRow.payload, request, hash)
      requireEvidence(owner.decision.approverId === configuration.approverId)
    }
  }
  requireEvidence(operation.phase === 'pending' || owner.decision?.decision === 'APPROVED')

  const record = view.find('gateway-attempts', binding.executionId)
  const executionRow = view.find('execution', binding.executionId)
  if (record) {
    const attempt = parseAttempt(record, binding.projectId, hash)
    linked.add(record)
    requireEvidence(operation.phase === 'held' && record.digestVersion === version && same(attempt.value.binding, binding))
    requireEvidence(attempt.value.createdAt >= owner.decision!.decidedAt)
    owner.attempt = attempt
  }
  if (executionRow) {
    const execution = validateExecutionState(executionRow.payload, hash)
    linked.add(executionRow)
    requireEvidence(operation.phase === 'held' && executionRow.digestVersion === version && executionRow.revision === execution.revision
      && execution.id === binding.executionId && execution.executionIdentity === binding.executionIdentity
      && execution.projectId === binding.projectId && execution.taskId === binding.taskId && execution.runId === binding.runId
      && same(execution.proposalRef, binding.proposalRef) && execution.proposalDigest === binding.proposalDigest
      && execution.createdAt >= operation.createdAt && (!owner.attempt || execution.createdAt <= owner.attempt.value.createdAt))
    owner.execution = execution
  }
  requireEvidence(!owner.attempt || owner.execution)
}

function readOwners(view: ReturnType<typeof snapshot>, configuration: Configuration, projectId: string) {
  const { taskId } = taskStoreIdentity(configuration.task.id)
  const parse = operationReader(projectId, taskId, configuration)
  const taskRow = view.find('tasks', taskId)
  const task = taskRow && restoreTask(taskRow.payload)
  requireEvidence(view.entries('tasks').length === (task ? 1 : 0) && (!task || (task.id === taskId && task.projectId === projectId)))
  const runs = new Map<string, Run>()
  for (const row of view.entries('runs')) {
    requireEvidence(task)
    const run = restoreRun(task, row.payload)
    requireEvidence(run.id === row.id && run.revision === row.revision && run.maxSteps === configuration.task.cap
      && same(run.agentDefinitionRef, gatewayAgent))
    runs.set(run.id, run)
  }
  const owners = new Map<string, Owner>()
  const linked = new Set<LocalRecord>()
  const unmarkedHeld = new Set<string>()
  const byExecution = new Set<string>()
  const byIdentity = new Set<string>()
  for (const row of view.entries(actionAllowanceKind)) {
    if (row.id === taskManifestId || isReconciliationRecordId(row.id)) continue
    const { operation, marked } = parse(row)
    const run = runs.get(nativeRunId(operation.runId))
    requireEvidence(run && run.revision >= operation.runRevision && operation.createdAt >= run.createdAt)
    if (!marked && operation.phase === 'held') unmarkedHeld.add(row.id)
    const owner: Owner = { row, operation, marked, run, observations: [] }
    owners.set(row.id, owner)
    attachOwnerRecords(owner, view, configuration, taskRow!.revision, linked)
    if (owner.binding) {
      const { executionId, executionIdentity } = owner.binding
      requireEvidence(!byExecution.has(executionId) && !byIdentity.has(executionIdentity))
      byExecution.add(executionId)
      byIdentity.add(executionIdentity)
    }
  }
  for (const kind of ['proposals', 'approval-requests', 'approval-decisions', 'execution', 'gateway-attempts']) {
    requireEvidence(view.entries(kind).every((row) => linked.has(row)))
  }
  return { owners, parse, unmarkedHeld }
}

type TerminalHistory = Readonly<{ journal: readonly ExecutionAuditEnvelope[]; storeGeneration: string }>

/** Select physical holds from verified owners. A terminal preflight also supplies the R2 journal. */
export async function readInheritedHeldIds(state: StateReader, projectId: string, configuration: Configuration,
  terminalHistory?: TerminalHistory) {
  const records = await Promise.all(collections.map((kind) => state.list(kind)))
  const view = snapshot(state, projectId, records)
  const { owners, unmarkedHeld } = readOwners(view, configuration, projectId)
  if (terminalHistory) verifyInheritedTerminals(view, owners, taskStoreIdentity(configuration.task.id).taskId, terminalHistory)
  return unmarkedHeld
}

function verifyInheritedTerminals(view: ReturnType<typeof snapshot>, owners: ReadonlyMap<string, Owner>, taskId: string,
  { journal, storeGeneration }: TerminalHistory) {
  const qualifications = attachDecisions(view.entries(actionAllowanceKind), owners, storeGeneration)
  attachJournal(owners, journal, journal.length, qualifications, taskId)
  for (const owner of owners.values()) {
    if (!owner.marked && owner.operation.phase === 'held') verifyInheritedWitness(owner, view)
  }
}

function hasNativeTerminalRecord(owner: Owner) {
  return owner.attempt?.value.phase === 'closed' || owner.execution?.status === 'executed' || owner.execution?.status === 'failed'
}

function inheritedWitness(owner?: Owner) {
  return owner && !owner.marked && (hasNativeTerminalRecord(owner) || owner.reconciliation !== undefined)
}

function verifyInheritedWitness(owner: Owner, view: ReturnType<typeof snapshot>) {
  const attempt = owner.attempt
  const confirmedLine = owner.observations.some((entry) => matchesObservation(entry, 'execution-result-recorded', 'confirmed-success')
    || matchesObservation(entry, 'execution-result-recorded', 'confirmed-failure'))
  if (hasNativeTerminalRecord(owner) || confirmedLine) {
    nativeSpending(owner, view.checksumFor(owner.operation.digestVersion))
    // A confirmed observation can precede closure. Only the original closed attempt can change the inherited balance.
    if (attempt?.value.phase !== 'closed') return
    const result = attempt.value.result
    if (result?.status === 'confirmed-success' || (result?.status === 'confirmed-failure' && result.effect === 'not-performed')) {
      return attempt.record.id
    }
  } else if (owner.qualification) {
    const result = owner.observations.at(-1)
    requireEvidence(result && matchesObservation(result, 'execution-result-recorded', 'execution-unknown')
      && result.sequence < owner.qualification.sequence)
  }
}

function attachJournal(owners: ReadonlyMap<string, Owner>, journal: readonly ExecutionAuditEnvelope[], inheritedJournalLength: number,
  qualifications: ReadonlyMap<string, Owner>, taskId: string) {
  const byEventId = new Map<string, Owner>()
  for (const owner of owners.values()) {
    for (const id of proposalObservationIds(owner.row.id)) byEventId.set(id, owner)
  }
  for (const entry of journal) {
    const { event, sequence } = entry
    requireEvidence(event.taskId === taskId)
    const qualification = qualifications.get(event.id)
    const { kind, id } = event.subjectRef
    if (qualification || event.type === 'reconciliation-decision-qualified' || (kind === 'artifact' && isReconciliationRecordId(id))) {
      requireEvidence(qualification?.reconciliation && !qualification.qualification
        && same(event, qualificationEvent(qualification.reconciliation, qualification.run.id)))
      if (sequence > inheritedJournalLength) validateAuditCapacityEvent(event)
      qualification.qualification = entry
      continue
    }
    const ownerById = byEventId.get(event.id)
    const ownerBySubject = kind === 'proposal' ? owners.get(id) : undefined
    if (sequence <= inheritedJournalLength && !ownerById?.marked && !ownerBySubject?.marked) {
      if (inheritedWitness(ownerById) || inheritedWitness(ownerBySubject)) {
        requireEvidence(ownerById && ownerById === ownerBySubject)
        verifyNativeObservation(ownerById, event)
      }
      if (ownerById && ownerById === ownerBySubject) ownerById.observations.push(entry)
      continue
    }
    const owner = ownerById
    requireEvidence(owner && owner === ownerBySubject && owner.proposal && event.runId === owner.run.id)
    validateAuditCapacityEvent(event)
    const approval = event.type === 'approval-requested' || event.type === 'approval-recorded'
    requireEvidence(approval || (owner.operation.phase === 'held' && sequence > inheritedJournalLength))
    if (!owner.marked && owner.operation.phase === 'held') requireEvidence(event.type === 'reconciliation-started')
    if (event.type === 'approval-requested') {
      requireEvidence(owner.request && event.occurredAt === owner.request.createdAt)
    } else if (event.type === 'approval-recorded') {
      const { decision } = owner
      requireEvidence(decision && event.actorId === decision.approverId && event.occurredAt === decision.decidedAt
        && event.observationCode === (decision.decision === 'APPROVED' ? 'exact-action-approved' : 'exact-action-denied'))
    }
    owner.observations.push(entry)
  }
}

function verifyNativeObservation(owner: Owner, event: ExecutionAuditEvent) {
  validateAuditCapacityEvent(event)
  requireEvidence(event.runId === owner.run.id && (event.type !== 'approval-recorded' || event.actorId === owner.decision?.approverId))
}

function attachDecisions(rows: readonly LocalRecord[], owners: ReadonlyMap<string, Owner>, storeGeneration: string) {
  const byKey = new Map([...owners.values()].map((owner) => [owner.operation.key, owner]))
  const qualifications = new Map<string, Owner>()
  const requests = new Set<string>()
  for (const row of rows) {
    if (!isReconciliationRecordId(row.id)) continue
    const payload = parseReconciliationDecision(row)
    const q = payload.qualification
    const owner = byKey.get(q.operationKey)
    requireEvidence(owner?.operation.phase === 'held' && !owner.reconciliation && owner.binding && owner.attempt
      && q.projectId === row.projectId && q.taskId === owner.run.taskId && q.storeGeneration === storeGeneration
      && q.attemptId === owner.binding.executionId && q.executionIdentity === owner.binding.executionIdentity && !requests.has(q.requestId))
    owner.reconciliation = { ...row, payload }
    requests.add(q.requestId)
    qualifications.set(reconciliationEventId(row.id), owner)
  }
  return qualifications
}

function matchesObservation(entry: ExecutionAuditEnvelope | undefined, type: string, code: string, occurredAt?: string) {
  return entry?.event.type === type && entry.event.observationCode === code
    && (occurredAt === undefined || entry.event.occurredAt === occurredAt)
}

function verifyPreparation(owner: Owner, beforeCompletion: readonly ExecutionAuditEnvelope[], hash: SnapshotChecksum) {
  const { attempt, binding, decision, execution, operation, proposal, request, run } = owner
  const authorization = [
    ['approval-requested', 'exact-action-requested', request?.createdAt],
    ['approval-recorded', 'exact-action-approved', decision?.decidedAt],
    ['action-proposed', 'registered-proposal', proposal?.createdAt],
    ['policy-evaluated', 'exact-approval-policy-allow', attempt?.value.createdAt],
    ['execution-started', 'reserved-before-adapter', attempt?.value.createdAt],
    ['execution-authority-granted', 'ephemeral-permit-created', undefined],
  ] as const
  requireEvidence(binding && proposal && request && decision?.decision === 'APPROVED' && operation.amount <= run.maxSteps
    && beforeCompletion.length >= 2 && beforeCompletion.length <= authorization.length)
  beforeCompletion.forEach((entry, index) => {
    const [type, code, occurredAt] = authorization[index]
    requireEvidence(matchesObservation(entry, type, code, occurredAt))
  })

  const awaiting = run.appliedEvents[operation.runRevision - 1]
  const resolved = run.appliedEvents[operation.runRevision]
  requireEvidence(awaiting?.type === 'await-approval' && awaiting.id === `await-${digest(request.id)}`
    && same(awaiting.actionRef, binding.proposalRef) && awaiting.occurredAt >= request.createdAt
    && resolved?.type === 'resolve-approval' && resolved.id === `resolve-${digest(decision.id)}`
    && resolved.outcome === 'approved' && same(resolved.actionRef, binding.proposalRef)
    && same(resolved.approvalRef, { id: decision.id, revision: 1 }) && resolved.occurredAt >= decision.decidedAt)

  if (!attempt) {
    requireEvidence(beforeCompletion.length === 2 && (!execution || execution.status === 'proposed'))
    return
  }
  requireEvidence(execution && attempt.value.createdAt >= resolved.occurredAt)
  const { phase, result, pendingEvents } = attempt.value
  const revision = attempt.record.revision
  const authority = beforeCompletion[5]?.event
  if (authority) requireEvidence(authority.occurredAt >= attempt.value.createdAt && authority.occurredAt < request.expiresAt)
  if (beforeCompletion.length > 2) requireEvidence(execution.status !== 'proposed')
  if (execution.status === 'execution_started' && execution.updatedAt !== attempt.value.createdAt) {
    // The guarded catch can move a still-proposed execution to started before
    // it writes unknown. The original reserved attempt is still unchanged.
    requireEvidence(revision === 1 && phase === 'reserved' && pendingEvents.length > 0
      && beforeCompletion.length === 2 && execution.updatedAt >= attempt.value.createdAt)
  }

  if (result && result.status !== 'unknown' && owner.marked) {
    requireEvidence(result.evidenceRef.revision === 1 && (result.status !== 'confirmed-failure' || result.effect === 'not-performed'))
  }
  if (phase === 'reconciliation-required') verifyAmbiguousState(owner, hash)
  if (pendingEvents.length > 0) {
    requireEvidence(!result && !authority && ((revision === 1 && phase === 'reserved')
      || (revision === 2 && phase === 'reconciliation-required')))
    requireEvidence(execution.status === 'proposed' || execution.status === 'execution_started' || execution.status === 'execution_unknown')
    // The current attempt list includes exact repeats of the approval pair.
    const planned = [authorization[2], authorization[3], authorization[0], authorization[1], authorization[4]] as const
    requireEvidence(pendingEvents.length === planned.length)
    for (const [index, pending] of pendingEvents.entries()) {
      const [type, code, occurredAt] = planned[index]
      requireEvidence(same(validateAuditCapacityEvent(pending), pending) && pending.type === type && pending.observationCode === code
        && pending.occurredAt === occurredAt && pending.projectId === binding.projectId && pending.taskId === binding.taskId
        && pending.runId === binding.runId && same(pending.subjectRef, { kind: 'proposal', ...binding.proposalRef })
        && (type !== 'approval-recorded' || pending.actorId === decision.approverId))
    }
    return
  }

  requireEvidence(beforeCompletion.length >= 5 && execution.status !== 'proposed')
  if (phase === 'reserved') {
    if (revision === 2) {
      requireEvidence(result === null && (execution.status === 'execution_started' || execution.status === 'execution_unknown'))
    } else {
      requireEvidence(revision === 3 && result !== null && result.status !== 'unknown' && authority)
      const confirmedStatus = result.status === 'confirmed-success' ? 'executed' : 'failed'
      requireEvidence((execution.revision === 2 && execution.status === 'execution_started')
        || (execution.revision === 3 && execution.status === confirmedStatus))
    }
  } else if (phase === 'reconciliation-required') {
    requireEvidence(revision === 3 && result === null && execution.status === 'execution_unknown')
  } else {
    requireEvidence(revision === 4 && result !== null && result.status !== 'unknown' && authority)
  }
}

function historicalEvent(owner: Owner, id: string) {
  const { run, operation } = owner
  const event = run.appliedEvents[operation.runRevision + 1]
  requireEvidence(event?.id === id && event.expectedRevision === operation.runRevision + 2)
  return event
}

function verifyAmbiguousState(owner: Owner, hash: SnapshotChecksum) {
  const { attempt, binding, execution } = owner
  requireEvidence(binding && attempt && attempt.value.phase === 'reconciliation-required' && attempt.value.result === null
    && execution?.revision === 3 && execution.status === 'execution_unknown' && execution.updatedAt >= attempt.value.createdAt)
  const blocked = historicalEvent(owner, `block-${hash(binding)}`)
  requireEvidence(blocked.type === 'block' && same(blocked.actionRef, binding.proposalRef)
    && blocked.occurredAt >= execution.updatedAt)
  return { attempt, blocked, execution }
}

function verifyAmbiguous(owner: Owner, at: string, authority: ExecutionAuditEvent, hash: SnapshotChecksum) {
  const { attempt, blocked, execution } = verifyAmbiguousState(owner, hash)
  requireEvidence(attempt.record.revision === 3 && attempt.value.pendingEvents.length === 0
    && execution.updatedAt >= authority.occurredAt && at >= blocked.occurredAt)
}

function verifyConfirmed(owner: Owner, event: ExecutionAuditEvent, authority: ExecutionAuditEvent, hash: SnapshotChecksum) {
  const { attempt, binding, execution, run, operation } = owner
  const result = attempt?.value.result
  requireEvidence(binding && attempt && result && result.status !== 'unknown' && result.status === event.observationCode
    && ((attempt.record.revision === 3 && attempt.value.phase === 'reserved')
      || (attempt.record.revision === 4 && attempt.value.phase === 'closed'))
    && attempt.value.pendingEvents.length === 0 && execution?.revision === 3
    && execution.status === (result.status === 'confirmed-success' ? 'executed' : 'failed')
    && execution.updatedAt >= authority.occurredAt)
  const recorded = historicalEvent(owner, `result-${hash(binding)}`)
  if (result.status === 'confirmed-success') {
    const previous = run.appliedEvents.slice(0, operation.runRevision + 1).reverse()
      .find((item): item is Extract<RunEvent, { type: 'checkpoint' }> => item.type === 'checkpoint')
    const checkpoint = previous?.checkpoint ?? { step: 0, artifactIds: [] }
    requireEvidence(recorded.type === 'checkpoint' && recorded.checkpoint.step === checkpoint.step + 1
      && same(recorded.checkpoint.artifactIds, checkpoint.artifactIds))
  } else {
    requireEvidence(recorded.type === 'fail')
  }
  if (attempt.value.phase === 'closed') {
    const blockId = `block-${hash(binding)}`
    requireEvidence(!run.appliedEvents.some((item) => item.type === 'block'
      && (item.id === blockId || same(item.actionRef, binding.proposalRef))))
  }
  requireEvidence(recorded.occurredAt >= execution.updatedAt && event.occurredAt >= recorded.occurredAt)
}

function nativeSpending(owner: Owner, hash: SnapshotChecksum) {
  const { observations, attempt, reconciliation } = owner
  const result = observations.filter(({ event }) => event.type === 'execution-result-recorded')
  const interruption = observations.filter(({ event }) => event.type === 'reconciliation-started')
  requireEvidence(result.length <= 1 && interruption.length <= 1)
  const preparation = observations.slice(0, observations.length - result.length - interruption.length)
  verifyPreparation(owner, preparation, hash)

  const resultEntry = result[0]
  const interruptionEntry = interruption[0]
  const authority = preparation[5]?.event
  if (resultEntry) {
    const event = resultEntry.event
    requireEvidence(authority && observations[preparation.length] === resultEntry)
    if (event.observationCode === 'execution-unknown') {
      verifyAmbiguous(owner, event.occurredAt, authority, hash)
    } else {
      requireEvidence(!interruptionEntry && !reconciliation)
      verifyConfirmed(owner, event, authority, hash)
    }
  }
  if (interruptionEntry) {
    const event = interruptionEntry.event
    requireEvidence(authority && observations.at(-1) === interruptionEntry && !reconciliation
      && (!resultEntry || event.occurredAt >= resultEntry.event.occurredAt))
    verifyAmbiguous(owner, event.occurredAt, authority, hash)
  }
  if (attempt?.value.phase === 'closed') requireEvidence(resultEntry)
  return { resultEntry, interruptionEntry }
}

async function verifyReconciliation(owner: Owner, view: ReturnType<typeof snapshot>, history: string,
  parse: ReturnType<typeof operationReader>, result?: ExecutionAuditEnvelope) {
  const decision = owner.reconciliation
  if (!decision) return
  const { payload } = decision
  const { qualification: q } = payload
  const proof = await reconstructReconciliationSubject(view, { read: async () => history }, decision.projectId,
    owner.operation.key, payload.runRevisionAtQualification, (row) => parse(row).operation)
  requireEvidence(proof.status === 'eligible' && proof.result.observedPrefix === 'reconciliation-required'
    && proof.result.subjectDigest === q.subjectDigest && proof.result.expectedState === q.expectedState
    && proof.historicalFloor <= q.qualifiedAt && (payload.phase !== 'applied' || owner.qualification))
  if (owner.marked && owner.qualification) requireEvidence(result && owner.qualification.sequence > result.sequence)
}

function slot(line: ExecutionAuditEnvelope | undefined, terminal: Terminal): SlotState {
  if (line) return 'spent'
  return terminal ? 'retired' : 'outstanding'
}

/**
 * The caller supplies a stable, checksum-verified state view and establishes filesystem durability.
 * Keep that view and the resulting operations map private throughout verified pricing.
 * TypeScript's ReadonlyMap provides no runtime immutability guarantee.
 */
export async function classifyAuditSlots({ inheritedHeld = new Set<string>(), ...input }: ClassifierInput):
  Promise<Readonly<{ operations: ReadonlyMap<string, OperationSlots>; outstandingBytes: number; nativeExecutions: ReadonlySet<string> }>> {
  return (await inspectAuditSlots(input, inheritedHeld)).slots
}

/** Discover the physical inherited set for commitment verification, with the real cut between historical and protected events. */
export async function readCutoverAuditHistory(input: Omit<ClassifierInput, 'inheritedHeld'>) {
  const { unmarkedHeld, envelopes } = await inspectAuditSlots(input)
  return { members: unmarkedHeld, journal: envelopes }
}

async function inspectAuditSlots({ state, journal, projectId, storeGeneration, inheritedJournalLength = 0 }:
  Omit<ClassifierInput, 'inheritedHeld'>, verifiedMembership?: ReadonlySet<string>) {
  if (journal.byteLength > auditJournalByteLimit) throw new ExecutionAuditError('corrupt-audit')
  const journalSnapshot = Buffer.from(journal)
  const envelopes = readExecutionAuditBytes(journalSnapshot, projectId)
  const history = journalSnapshot.toString('utf8')
  const records = await Promise.all(collections.map((kind) => state.list(kind)))
  try {
    requireEvidence(Number.isSafeInteger(inheritedJournalLength) && inheritedJournalLength >= 0 && inheritedJournalLength <= envelopes.length
      && typeof storeGeneration === 'string' && /^[a-f0-9]{64}$/.test(storeGeneration))
    const rawLines = history.split('\n')
    for (const entry of envelopes.slice(inheritedJournalLength)) {
      requireEvidence(rawLines[entry.sequence - 1] === JSON.stringify(entry))
    }
    const view = snapshot(state, projectId, records)
    const manifest = view.find(actionAllowanceKind, taskManifestId)
    requireEvidence(manifest)
    const { configuration, storeGeneration: manifestGeneration } = projectManifest(manifest, projectId, view.checksumFor)
    requireEvidence(manifestGeneration === storeGeneration)
    const { owners, parse, unmarkedHeld } = readOwners(view, configuration, projectId)
    const verifyingCutover = verifiedMembership === undefined
    if (verifiedMembership) {
      requireEvidence(unmarkedHeld.size === verifiedMembership.size && [...unmarkedHeld].every((id) => verifiedMembership.has(id)))
    }
    const qualifications = attachDecisions(view.entries(actionAllowanceKind), owners, storeGeneration)
    attachJournal(owners, envelopes, inheritedJournalLength, qualifications, taskStoreIdentity(configuration.task.id).taskId)

    const operations = new Map<string, OperationSlots>()
    const nativeExecutions = new Set<string>()
    let outstandingBytes = 0
    for (const [id, owner] of owners) {
      if (unmarkedHeld.has(id)) {
        const execution = verifyInheritedWitness(owner, view)
        if (execution) nativeExecutions.add(execution)
      }
      if (verifyingCutover && owner.operation.phase !== 'held' && owner.proposal
        && owner.observations.some(({ sequence }) => sequence > inheritedJournalLength)) {
        verifyOrderedApprovalHistory(owner.proposal, owner.run, owner.request ?? null, owner.decision ?? null, envelopes,
          configuration.approverId, inheritedJournalLength)
      }
      const native = owner.marked ? nativeSpending(owner, view.checksumFor(owner.operation.digestVersion)) : undefined
      if (!owner.marked && owner.operation.phase === 'held' && owner.observations.some(({ sequence }) => sequence > inheritedJournalLength)) {
        for (const { event } of owner.observations) verifyNativeObservation(owner, event)
        nativeSpending(owner, view.checksumFor(owner.operation.digestVersion))
      }
      await verifyReconciliation(owner, view, history, parse, native?.resultEntry)
      if (!native) continue
      const terminal = owner.reconciliation?.payload.phase === 'applied' ? 'reconciliation'
        : owner.attempt?.value.phase === 'closed' ? 'native' : null
      if (terminal === 'native') nativeExecutions.add(owner.attempt!.record.id)
      const slots = Object.freeze({ result: slot(native.resultEntry, terminal), interruption: slot(native.interruptionEntry, terminal),
        qualification: slot(owner.qualification, terminal), terminal })
      for (const name of Object.keys(auditCapacitySlots) as (keyof typeof auditCapacitySlots)[]) {
        if (slots[name] === 'outstanding') outstandingBytes += auditCapacitySlots[name]
      }
      operations.set(id, slots)
    }
    verifyAuditCapacity(journalSnapshot.byteLength, outstandingBytes)
    return { slots: Object.freeze({ operations, outstandingBytes, nativeExecutions }), unmarkedHeld, envelopes }
  } catch (error) {
    if (error instanceof LocalStoreError && ['corrupt-record', 'legacy-digest-locale-required'].includes(error.code)) throw error
    throw new LocalStoreError('corrupt-record')
  }
}
