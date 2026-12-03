import { createHash } from 'node:crypto'
import { auditCapacityPolicy } from './audit-capacity.js'
import { computeSnapshotChecksum as digest, currentDigestVersion, legacyDigestVersion } from './digest.js'
import { auditJournalByteLimit } from './execution-audit.js'
import { copyLocalJsonInOrder } from './local-record.js'
import {
  actionAllowanceKind, createExplicitStoreChecksum, LocalStoreError, localId, localObject, localRevision, localTimestamp,
  taskManifestId, verifyRecordEnvelope,
  type LocalRecord, type LocalRecordPort,
} from './local-store.js'

export type TaskSettings = Readonly<{ id: string; cap: number; unit: string; expiresAt: string }>
export type HistoricalManifest = Readonly<{
  schemaVersion: 'action-allowance/v0.1'
  task: TaskSettings
  action: string
  revision: number
  approverId: string
  timeoutMs: number
}>

export function taskStoreIdentity(id: string) {
  const hash = digest(id)
  return { projectId: `project-action-${hash}` as const, taskId: `task-action-${hash}` as const }
}

export function parseTaskConfiguration(value: unknown, projectId?: string): HistoricalManifest {
  const raw = localObject(value, ['schemaVersion', 'task', 'action', 'revision', 'approverId', 'timeoutMs'])
  const task = localObject(raw.task, ['id', 'cap', 'unit', 'expiresAt'])
  if (raw.schemaVersion !== 'action-allowance/v0.1' || !localId(task.id) || !localRevision(task.cap)
    || !localId(task.unit) || !localTimestamp(task.expiresAt)
    || (projectId !== undefined && taskStoreIdentity(task.id).projectId !== projectId)
    || !localId(raw.action) || !/^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$/.test(raw.action)
    || !localRevision(raw.revision) || !localId(raw.approverId)
    || !localRevision(raw.timeoutMs) || raw.timeoutMs > 30_000) throw new Error('invalid-store-manifest')
  return Object.freeze({ ...raw, task: Object.freeze(task) }) as HistoricalManifest
}

export function projectManifest(record: LocalRecord, projectId: string, checksumFor: LocalRecordPort['checksumFor']) {
  if (record.kind !== actionAllowanceKind || record.id !== taskManifestId || record.projectId !== projectId) {
    throw new Error('invalid-store-manifest')
  }
  if (record.revision === 1) {
    if (record.digestVersion !== legacyDigestVersion && record.digestVersion !== currentDigestVersion) {
      throw new Error('invalid-store-manifest')
    }
    return { configuration: parseTaskConfiguration(record.payload, projectId), storeGeneration: null }
  }
  if (record.revision !== 2 || record.digestVersion !== currentDigestVersion) throw new Error('invalid-store-manifest')
  const { schemaVersion, storeGeneration, sourceManifest } = localObject(record.payload,
    ['schemaVersion', 'storeGeneration', 'sourceManifest'])
  if (schemaVersion !== 'action-allowance/v0.2' || typeof storeGeneration !== 'string'
    || !/^[a-f0-9]{64}$/.test(storeGeneration) || /^0+$/.test(storeGeneration)) throw new Error('invalid-store-manifest')
  const source = verifyRecordEnvelope(sourceManifest, projectId, actionAllowanceKind, checksumFor, taskManifestId).record
  if (source.revision !== 1) throw new Error('invalid-store-manifest')
  if (source.digestVersion === legacyDigestVersion) checksumFor(legacyDigestVersion)
  return { configuration: parseTaskConfiguration(source.payload, projectId), storeGeneration }
}

export function requireEnabledManifest(record: LocalRecord) {
  if (record.revision !== 3 || record.digestVersion !== currentDigestVersion) throw new LocalStoreError('invalid-record')
}

const emptyJournalSha256 = createHash('sha256').digest('hex')

function isSha256(value: unknown): value is string {
  return typeof value === 'string' && value.length === 64 && /^[a-f0-9]{64}$/.test(value)
}

function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function parseInheritedHeld(value: unknown) {
  const { count, sha256 } = localObject(value, ['count', 'sha256'])
  if (!isCount(count) || !isSha256(sha256)) throw new LocalStoreError('corrupt-record')
  return Object.freeze({ count, sha256 })
}

function parseAuditPrefix(value: unknown) {
  const { byteLength, sha256, eventCount, lastChainHash } = localObject(value, ['byteLength', 'sha256', 'eventCount', 'lastChainHash'])
  if (!isCount(byteLength) || byteLength > auditJournalByteLimit || !isCount(eventCount) || eventCount > byteLength
    || !isSha256(sha256)) throw new LocalStoreError('corrupt-record')
  if (byteLength === 0) {
    if (sha256 !== emptyJournalSha256 || lastChainHash !== null) throw new LocalStoreError('corrupt-record')
  } else if (eventCount === 0 || !isSha256(lastChainHash)) throw new LocalStoreError('corrupt-record')
  return Object.freeze({ byteLength, sha256, eventCount, lastChainHash })
}

/** Parse the manifest alone. Comparing its commitments to physical history requires a store snapshot. */
export function parseRevision3Manifest(value: unknown, originalTaskId: string) {
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  const { projectId } = taskStoreIdentity(originalTaskId)
  const outer = verifyRecordEnvelope(value, projectId, actionAllowanceKind, createExplicitStoreChecksum(), taskManifestId)
  requireEnabledManifest(outer.record)

  // The decoded record canonicalizes payload keys. Read the embedded envelope in its original order.
  const payload = outer.envelope.record.payload
  const keys = ['schemaVersion', 'sourceManifest', 'policyVersion', 'inheritedHeld', 'auditPrefix']
  if (payload && typeof payload === 'object' && Object.hasOwn(payload, 'legacyDigestLocale')) keys.push('legacyDigestLocale')
  const raw = localObject(payload, keys)
  const { schemaVersion, policyVersion, legacyDigestLocale } = raw
  if (schemaVersion !== 'action-allowance/v0.3' || policyVersion !== auditCapacityPolicy
    || (legacyDigestLocale !== undefined && typeof legacyDigestLocale !== 'string')) throw new LocalStoreError('invalid-record')

  const checksumFor = createExplicitStoreChecksum(legacyDigestLocale)
  const source = verifyRecordEnvelope(copyLocalJsonInOrder(raw.sourceManifest), projectId, actionAllowanceKind, checksumFor, taskManifestId)
  const { configuration, storeGeneration } = projectManifest(source.record, projectId, checksumFor)
  if (source.envelope.schemaVersion !== 'local-record-envelope/v0.2' || storeGeneration === null
    || configuration.task.id !== originalTaskId) throw new LocalStoreError('corrupt-record')

  return Object.freeze({
    schemaVersion, sourceManifest: source.envelope, storeGeneration, policyVersion,
    ...(legacyDigestLocale === undefined ? {} : { legacyDigestLocale }),
    inheritedHeld: parseInheritedHeld(raw.inheritedHeld), auditPrefix: parseAuditPrefix(raw.auditPrefix),
  })
}
