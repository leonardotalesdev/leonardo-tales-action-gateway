import { computeSnapshotChecksum as digest } from './digest.js'
import {
  auditJournalByteLimit, encodeExecutionAuditLine, validateExecutionAuditEvent,
  type ExecutionAuditEventType,
} from './execution-audit.js'
import { reconciliationEventId } from './reconciliation-record.js'

export const auditCapacityPolicy = 'audit-capacity/v1'
export const auditCapacitySlots = Object.freeze({ result: 974, interruption: 981, qualification: 1291 } as const)
export const completionReservationBytes = auditCapacitySlots.result + auditCapacitySlots.interruption + auditCapacitySlots.qualification
export const preDispatchMaximumBytes = 966 + 975 + 972 + 983

export class AuditCapacityError extends Error {
  constructor(readonly code: 'unsupported-producer' | 'invalid-capacity') { super(code) }
}

const nativeCodes: Partial<Record<ExecutionAuditEventType, readonly string[]>> = {
  'approval-requested': ['exact-action-requested'],
  'approval-recorded': ['exact-action-approved', 'exact-action-denied'],
  'action-proposed': ['registered-proposal'],
  'policy-evaluated': ['exact-approval-policy-allow'],
  'execution-started': ['reserved-before-adapter'],
  'execution-authority-granted': ['ephemeral-permit-created'],
  'execution-result-recorded': ['confirmed-success', 'confirmed-failure', 'execution-unknown'],
  'reconciliation-started': ['interrupted-worker-no-retry'],
}

/** Validate the shipped producer shapes used for sizing. The owner join and producer preconditions are separate. */
export function validateAuditCapacityEvent(value: unknown) {
  const event = validateExecutionAuditEvent(value)
  const { type, observationCode, subjectRef } = event
  const project = /^project-action-([a-f0-9]{64})$/.exec(event.projectId)
  if (!project || event.taskId !== `task-action-${project[1]}` || !/^run-[a-f0-9]{64}$/.test(event.runId)
    || subjectRef.revision !== 1) throw new AuditCapacityError('unsupported-producer')

  if (type === 'reconciliation-decision-qualified') {
    if (subjectRef.kind !== 'artifact' || !/^reconciliation-[a-f0-9]{64}$/.test(subjectRef.id)
      || event.id !== reconciliationEventId(subjectRef.id)
      || !/^confirmed-(?:effect|no-effect):[a-f0-9]{64}$/.test(observationCode)) {
      throw new AuditCapacityError('unsupported-producer')
    }
  } else if (subjectRef.kind !== 'proposal' || !/^operation-[a-f0-9]{64}$/.test(subjectRef.id)
    || !nativeCodes[type]?.includes(observationCode) || (type !== 'approval-recorded' && event.actorId !== 'action-gateway-host')
    || event.id !== `event-${digest([subjectRef.id, subjectRef.revision, type, observationCode])}`) {
    throw new AuditCapacityError('unsupported-producer')
  }
  return event
}

/** Price the real canonical line. Any sequence that fits the verified hard ceiling has at most five digits. */
export function measureAuditCapacityEvent(value: unknown, sequence: number, previousHash: string | null) {
  if (sequence > 99_999) throw new AuditCapacityError('invalid-capacity')
  return encodeExecutionAuditLine(validateAuditCapacityEvent(value), sequence, previousHash).byteLength
}

function requireByteCounts(...values: number[]) {
  if (values.some((value) => !Number.isSafeInteger(value) || value < 0)) throw new AuditCapacityError('invalid-capacity')
}

export function verifyAuditCapacity(journalBytes: number, reservedBytes: number): void {
  requireByteCounts(journalBytes, reservedBytes)
  if (reservedBytes > auditJournalByteLimit - journalBytes) throw new AuditCapacityError('invalid-capacity')
}

export function canReserveAuditCapacity(journalBytes: number, reservedBytes: number, preDispatchBytes: number, completionBytes: number) {
  verifyAuditCapacity(journalBytes, reservedBytes)
  requireByteCounts(preDispatchBytes, completionBytes)
  return completionBytes <= auditJournalByteLimit - journalBytes - reservedBytes - preDispatchBytes
}

/** The caller supplies a slot maximum only after verifying its exact owner and outstanding status. */
export function canAppendAuditCapacity(journalBytes: number, reservedBytes: number, appendBytes: number, slotBytes = 0) {
  verifyAuditCapacity(journalBytes, reservedBytes)
  requireByteCounts(appendBytes, slotBytes)
  if (slotBytes > reservedBytes || (slotBytes > 0 && (appendBytes === 0 || appendBytes > slotBytes))) {
    throw new AuditCapacityError('invalid-capacity')
  }
  return appendBytes <= auditJournalByteLimit - journalBytes - (reservedBytes - slotBytes)
}
