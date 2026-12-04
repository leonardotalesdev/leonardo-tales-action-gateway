import { createHash, randomBytes } from 'node:crypto'
import { isUtf8 } from 'node:buffer'
import { join } from 'node:path'
import { isDeepStrictEqual, types } from 'node:util'
import { createTaskAllowance, nativeRunId } from './action-allowance.js'
import { auditCapacityPolicy } from './audit-capacity.js'
import { readCutoverAuditHistory, readInheritedHeldIds } from './audit-slot-classifier.js'
import { computeSnapshotChecksum as digest, currentDigestVersion, legacyDigestVersion } from './digest.js'
import { readExecutionAudit, readExecutionAuditBytes, type ExecutionAuditEnvelope } from './execution-audit.js'
import { loadAttempt, parseStoredProposal } from './execution-gateway.js'
import { executionStateIdentity, validateExecutionState } from './execution-state.js'
import { approvalDecisionId, parseApprovalDecision, parseApprovalRequest } from './gateway-approval.js'
import { policyInput } from './gateway-policy.js'
import {
  actionAllowanceKind, canonicalGatewayPath, copyLocalJson, createExplicitStoreChecksum, encodeRecordEnvelope,
  localId, localObject, LocalStoreError, openExistingPromotionStore, openLocalAuditPort, openLocalRecordStore,
  readVirginTaskImage, taskManifestId, verifyRecordEnvelope,
  type GatewayModeEvidence, type LocalRecord, type LocalRecordPort, type LocalStoreOptions, type VerifyTaskCutover,
} from './local-store.js'
import { gatewayAgent, historicalDefinition, historicalProfile } from './reconciliation.js'
import { readReconciliationDecisions } from './reconciliation-decision.js'
import { isReconciliationRecordId } from './reconciliation-record.js'
import { parseRevision3Manifest, parseTaskConfiguration, projectManifest, taskStoreIdentity, type HistoricalManifest } from './store-manifest.js'
import { restoreRun, restoreTask } from './task-run-store.js'

type PromotionStore = Awaited<ReturnType<typeof openExistingPromotionStore>>
type Snapshot = Awaited<ReturnType<PromotionStore['snapshot']>>
type CutoverWriter = Parameters<Parameters<PromotionStore['withCutoverWriters']>[0]>[0]
type CutoverSnapshot = Awaited<ReturnType<CutoverWriter['snapshot']>>

function requireHistory(condition: unknown): asserts condition {
  if (!condition) throw new Error('invalid-promotion-history')
}

function historyReader(snapshot: Snapshot, checksumFor: LocalRecordPort['checksumFor']) {
  const collections = new Map<string, Map<string, LocalRecord>>()
  for (const [kind, entries] of snapshot.records) {
    collections.set(kind, new Map(entries.map(({ record }) => [record.id, record])))
    if (entries.some(({ record }) => record.digestVersion === legacyDigestVersion)) checksumFor(legacyDigestVersion)
  }

  const snapshotPort = {
    checksumFor,
    async read(kind: string, id: string) { return collections.get(kind)?.get(id) ?? null },
    async list(kind: string) { return [...(collections.get(kind)?.values() ?? [])] },
  }
  return { collections, snapshotPort }
}

async function verifyHistory(snapshot: Snapshot, taskId: string, projectId: string, checksumFor: LocalRecordPort['checksumFor']) {
  const { collections, snapshotPort } = historyReader(snapshot, checksumFor)
  const source = snapshot.records.get(actionAllowanceKind)?.find(({ record }) => record.id === taskManifestId)
  requireHistory(source)
  const { configuration, storeGeneration } = projectManifest(source.record, projectId, checksumFor)

  const { task: taskSpec, action, revision, approverId } = configuration
  const taskRow = await snapshotPort.read('tasks', taskId)
  const task = taskRow && restoreTask(taskRow.payload)
  requireHistory((collections.get('tasks')?.size ?? 0) === (task ? 1 : 0)
    && (!task || (task.id === taskId && task.projectId === projectId)))
  const runs = new Map<string, ReturnType<typeof restoreRun>>()
  for (const row of collections.get('runs')!.values()) {
    requireHistory(task)
    const run = restoreRun(task, row.payload)
    requireHistory(run.id === row.id && run.revision === row.revision && run.maxSteps === taskSpec.cap
      && digest(run.agentDefinitionRef) === digest(gatewayAgent))
    runs.set(run.id, run)
  }

  const allowance = createTaskAllowance(projectId, taskId, taskSpec.cap, configuration)
  const accounted = new Set<LocalRecord>()
  const actionRef = { id: action, revision }
  const definition = historicalDefinition(actionRef)
  const profile = historicalProfile
  for (const row of collections.get(actionAllowanceKind)!.values()) {
    if (row.id === taskManifestId || isReconciliationRecordId(row.id)) continue
    const operation = allowance.parseOperation(row)
    const run = runs.get(nativeRunId(operation.runId))
    requireHistory(run && run.revision >= operation.runRevision && operation.createdAt >= run.createdAt)

    const proposalRow = await snapshotPort.read('proposals', row.id)
    // The first durable prefix contains only the recorded digests. The original
    // input is unavailable until the proposal is stored.
    if (!proposalRow) {
      requireHistory(operation.phase === 'pending')
      continue
    }
    const version = operation.digestVersion
    const hash = checksumFor(version)
    accounted.add(proposalRow)
    const { proposal, binding, taskRevision, requestId } = parseStoredProposal(proposalRow, version, hash)
    const input = localObject(proposal.input, ['payload', 'amount', 'unit', 'operationKey'])
    const scope = { id: `scope-${hash(configuration)}`, revision: 1, projectId, taskId,
      runId: run.id, agentRef: gatewayAgent, expiresAt: taskSpec.expiresAt }
    const executionBinding = { projectId, taskId, runId: run.id, proposalRef: { id: row.id, revision: 1 },
      proposalDigest: operation.proposalDigest }
    const identity = executionStateIdentity(executionBinding, hash)
    const exact = {
      ...executionBinding, taskRevision, baseRunRevision: operation.runRevision, agentRef: gatewayAgent, actionRef,
      definitionDigest: hash(copyLocalJson(definition)), policyProfileRef: { id: profile.id, revision: profile.revision },
      policyInputDigest: hash(policyInput(proposal, profile, false)),
      adapterRef: { id: 'action-gateway-local-handler', revision }, scopeDigest: hash({ scope, approvers: [approverId] }),
      executionId: identity.id, executionIdentity: identity.executionIdentity,
    }
    requireHistory(taskRevision === taskRow?.revision
      && proposal.schemaVersion === 'action-proposal/v0.1' && proposal.projectId === projectId && proposal.taskId === taskId
      && proposal.runId === run.id && proposal.revision === 1 && proposal.runRevision === operation.runRevision
      && proposal.createdAt === operation.createdAt && digest(proposal.actionRef) === digest(actionRef)
      && digest(proposal.agentRef) === digest(gatewayAgent)
      && digest(proposal.target) === digest({ kind: definition.targetKind, resource: operation.key })
      && input.operationKey === operation.key && input.amount === operation.amount && input.unit === taskSpec.unit
      && hash(input.payload) === operation.inputDigest && hash(proposal) === operation.proposalDigest
      && digest(exact) === digest(binding) && (!operation.binding || digest(operation.binding) === digest(binding)))

    const requestRow = await snapshotPort.read('approval-requests', requestId)
    if (requestRow) {
      accounted.add(requestRow)
      requireHistory(requestRow.revision === 1 && requestRow.digestVersion === version)
      const request = parseApprovalRequest(requestRow.payload, binding, proposal, hash)
      requireHistory(request.createdAt >= proposal.createdAt && request.expiresAt <= taskSpec.expiresAt)
      const decisionRow = await snapshotPort.read('approval-decisions', approvalDecisionId(request.id))
      if (decisionRow) {
        accounted.add(decisionRow)
        requireHistory(decisionRow.revision === 1 && decisionRow.digestVersion === version)
        const decision = parseApprovalDecision(decisionRow.payload, request, hash)
        requireHistory(decision.approverId === approverId && (operation.phase === 'pending' || decision.decision === 'APPROVED'))
      } else requireHistory(operation.phase === 'pending')
    } else requireHistory(operation.phase === 'pending')

    const attempt = await loadAttempt(snapshotPort, binding, version)
    const execution = await snapshotPort.read('execution', identity.id)
    if (execution) {
      accounted.add(execution)
      const value = validateExecutionState(execution.payload, hash)
      // The proposal timestamp has already been checked against Run creation.
      requireHistory(operation.phase === 'held'
        && execution.digestVersion === version && execution.revision === value.revision && value.id === execution.id
        && value.executionIdentity === identity.executionIdentity && value.createdAt >= proposal.createdAt
        && (!attempt || value.createdAt <= attempt.value.createdAt))
    }
    if (attempt) {
      accounted.add(attempt.record)
      requireHistory(operation.phase === 'held')
    }
  }
  for (const kind of ['proposals', 'approval-requests', 'approval-decisions', 'execution', 'gateway-attempts']) {
    for (const row of collections.get(kind)!.values()) requireHistory(accounted.has(row))
  }
  const bytes = snapshot.rawAudit
  const history = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength).toString('utf8')
  const decisions = await readReconciliationDecisions(snapshotPort, { read: async () => history }, projectId)
  const { totals } = await allowance.snapshot(snapshotPort, undefined, decisions)
  const journal = readExecutionAudit(history, projectId)
  for (const { event } of journal) {
    requireHistory(event.taskId === taskId)
  }
  return { source, storeGeneration, configuration, snapshotPort, journal, totals }
}

type InheritedHeldCommitment = Readonly<{ count: number; sha256: string }>

/** Verify lineage, the full chain and the original bytes from the same offline R2 snapshot. */
async function readVerifiedR2Snapshot(directory: string, originalTaskId: string, locale: string | undefined,
  mode: 'inherited-held' | 'audit-prefix' | 'inherited-terminal' | 'cutover-preflight') {
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  const { projectId, taskId } = taskStoreIdentity(originalTaskId)
  const checksumFor = createExplicitStoreChecksum(locale)
  const store = await openExistingPromotionStore(directory, projectId, checksumFor, {})
  await store.requireStateUnlocked()
  await store.requireAuditUnlocked()
  const snapshot = await store.snapshot(mode === 'cutover-preflight' ? 'inherited-held' : mode)
  await store.requireStateUnlocked()
  await store.requireAuditUnlocked()
  return verifyR2Snapshot(snapshot, taskId, projectId, checksumFor, mode === 'inherited-terminal' || mode === 'cutover-preflight')
}

async function verifyR2Snapshot(snapshot: Snapshot, taskId: string, projectId: string, checksumFor: LocalRecordPort['checksumFor'],
  verifyTerminals: boolean) {
  const { source, storeGeneration, configuration, snapshotPort, journal, totals } = await verifyHistory(snapshot, taskId, projectId, checksumFor)
  if (storeGeneration === null) throw new LocalStoreError('invalid-record')
  const members = await readInheritedHeldIds(snapshotPort, projectId, configuration,
    verifyTerminals ? { journal, storeGeneration } : undefined)
  return { snapshot, taskId, projectId, sourceManifest: source.envelope, storeGeneration, members, journal, totals: Object.freeze(totals) }
}

/** Expose the released R2 balance only after verifying the witnesses for its terminal outcomes. */
export async function readInheritedTerminalBalance(directory: string, originalTaskId: string,
  options: Readonly<{ legacyDigestLocale?: string }> = {}) {
  const { totals } = await readVerifiedR2Snapshot(directory, originalTaskId, options.legacyDigestLocale, 'inherited-terminal')
  return totals
}

export async function readInheritedHeldCommitment(directory: string, originalTaskId: string,
  options: Readonly<{ expected?: InheritedHeldCommitment; legacyDigestLocale?: string }> = {}): Promise<InheritedHeldCommitment> {
  const expected = options.expected === undefined ? undefined : { ...options.expected }
  const view = await readVerifiedR2Snapshot(directory, originalTaskId, options.legacyDigestLocale, 'inherited-held')
  return inheritedHeldCommitment(view, (id) => view.snapshot.rawAllowance.get(id), expected)
}

function inheritedHeldCommitment({ taskId, projectId, storeGeneration, members }: Readonly<{
  taskId: string; projectId: string; storeGeneration: string; members: ReadonlySet<string>
}>,
  recordBytes: (id: string) => Uint8Array | null | undefined, expected?: InheritedHeldCommitment): InheritedHeldCommitment {
  // Verified operation IDs are ASCII, so their code-unit order is their byte order.
  const pairs = [...members].sort().map((id) => {
    const bytes = recordBytes(id)
    if (!bytes) throw new LocalStoreError('corrupt-record')
    return [id, createHash('sha256').update(bytes).digest('hex')]
  })
  const count = pairs.length
  const frame = ['action-gateway/l1/inherited-held/v1', projectId, taskId, storeGeneration, auditCapacityPolicy, count, pairs]
  const sha256 = createHash('sha256').update(JSON.stringify(frame), 'utf8').digest('hex')
  if (expected && (expected.count !== count || expected.sha256 !== sha256)) throw new LocalStoreError('corrupt-record')
  return Object.freeze({ count, sha256 })
}

type AuditPrefixCommitment = Readonly<{ byteLength: number; sha256: string; eventCount: number; lastChainHash: string | null }>

/** Capture the full R2 journal, or verify the saved cut without including later events in it. */
export async function readAuditPrefixCommitment(directory: string, originalTaskId: string,
  options: Readonly<{ expected?: AuditPrefixCommitment; legacyDigestLocale?: string }> = {}): Promise<AuditPrefixCommitment> {
  const expected = options.expected === undefined ? undefined : { ...options.expected }
  const view = await readVerifiedR2Snapshot(directory, originalTaskId, options.legacyDigestLocale, 'audit-prefix')
  return auditPrefixCommitment(view.snapshot.rawAudit, view.projectId, view.journal, expected)
}

function auditPrefixCommitment(bytes: Uint8Array, projectId: string, journal: readonly ExecutionAuditEnvelope[],
  expected?: AuditPrefixCommitment): AuditPrefixCommitment {
  const byteLength = expected ? expected.byteLength : bytes.byteLength
  if (!Number.isSafeInteger(byteLength) || byteLength < 0 || byteLength > bytes.byteLength
    || (byteLength > 0 && bytes[byteLength - 1] !== 0x0a)) throw new LocalStoreError('corrupt-record')

  const prefix = bytes.subarray(0, byteLength)
  const records = byteLength === bytes.byteLength ? journal : readExecutionAuditBytes(prefix, projectId)
  const sha256 = createHash('sha256').update(prefix).digest('hex')
  const eventCount = records.length
  const lastChainHash = records.at(-1)?.chainHash ?? null
  if (expected && (expected.sha256 !== sha256 || expected.eventCount !== eventCount
    || expected.lastChainHash !== lastChainHash)) throw new LocalStoreError('corrupt-record')
  return Object.freeze({ byteLength, sha256, eventCount, lastChainHash })
}

// This parsed, verified envelope belongs to the snapshot. Keep even its original key order.
function freezeVerifiedJson<T>(value: T): T {
  if (value !== null && typeof value === 'object') {
    for (const child of Object.values(value)) freezeVerifiedJson(child)
    Object.freeze(value)
  }
  return value
}

/** Read an offline R2 cut. The caller must establish maintenance ownership and recheck the source at T0. */
export async function readR2CutoverPreflight(directory: string, originalTaskId: string, options: Readonly<{
  legacyDigestLocale?: string
  expected?: Readonly<{ inheritedHeld: InheritedHeldCommitment; auditPrefix: AuditPrefixCommitment }>
}> = {}) {
  const { legacyDigestLocale, expected } = options
  const savedHeld = expected === undefined ? undefined : { ...expected.inheritedHeld }
  const savedPrefix = expected === undefined ? undefined : { ...expected.auditPrefix }
  const view = await readVerifiedR2Snapshot(directory, originalTaskId, legacyDigestLocale, 'cutover-preflight')
  return cutoverPreflight(view, legacyDigestLocale, savedHeld, savedPrefix)
}

function cutoverPreflight(view: Awaited<ReturnType<typeof verifyR2Snapshot>>, legacyDigestLocale?: string,
  savedHeld?: InheritedHeldCommitment, savedPrefix?: AuditPrefixCommitment) {
  const inheritedHeld = inheritedHeldCommitment(view, (id) => view.snapshot.rawAllowance.get(id), savedHeld)
  // A new cut freezes the entire source journal, including any events after an older valid prefix.
  if (savedPrefix && savedPrefix.byteLength !== view.snapshot.rawAudit.byteLength) throw new LocalStoreError('corrupt-record')
  const auditPrefix = auditPrefixCommitment(view.snapshot.rawAudit, view.projectId, view.journal, savedPrefix)
  return Object.freeze({
    projectId: view.projectId, taskId: view.taskId, storeGeneration: view.storeGeneration,
    sourceManifest: freezeVerifiedJson(view.sourceManifest), policyVersion: auditCapacityPolicy,
    ...(legacyDigestLocale === undefined ? {} : { legacyDigestLocale }),
    inheritedHeld, auditPrefix, totals: view.totals, fingerprint: view.snapshot.fingerprint,
  })
}

type PhysicalTaskEvidence = Parameters<VerifyTaskCutover>[0]

function physicalEnvelope(evidence: PhysicalTaskEvidence, kind: string, id: string): unknown {
  return parsePhysicalEnvelope(evidence.recordBytes(kind, id))
}

function parsePhysicalEnvelope(bytes: Uint8Array | null): unknown {
  if (!bytes || !isUtf8(bytes)) throw new LocalStoreError('corrupt-record')
  try { return JSON.parse(Buffer.from(bytes).toString('utf8')) }
  catch { throw new LocalStoreError('corrupt-record') }
}

type VirginOptions = Readonly<{ expectedGeneration?: string; legacyDigestLocale?: string }>
type VirginSource = Readonly<{ revision: number | null; storeGeneration: string | null; configuration: HistoricalManifest }>

function projectVirginManifest(envelope: unknown, expected: HistoricalManifest,
  checksumFor: LocalRecordPort['checksumFor'], legacyDigestLocale?: string) {
  const { projectId, taskId } = taskStoreIdentity(expected.task.id)
  const { record } = verifyRecordEnvelope(envelope, projectId, actionAllowanceKind, checksumFor, taskManifestId)
  let historical = record
  if (record.revision === 3) {
    const cut = parseRevision3Manifest(envelope, expected.task.id)
    if (legacyDigestLocale !== undefined && legacyDigestLocale !== cut.legacyDigestLocale) throw new LocalStoreError('invalid-record')
    inheritedHeldCommitment({ projectId, taskId, storeGeneration: cut.storeGeneration, members: new Set() }, () => null, cut.inheritedHeld)
    auditPrefixCommitment(new Uint8Array(), projectId, [], cut.auditPrefix)
    checksumFor = createExplicitStoreChecksum(cut.legacyDigestLocale)
    historical = verifyRecordEnvelope(cut.sourceManifest, projectId, actionAllowanceKind, checksumFor, taskManifestId).record
  }
  checksumFor(historical.digestVersion)
  const projected = projectManifest(historical, projectId, checksumFor)
  if (!isDeepStrictEqual(projected.configuration, expected)) throw new Error('task-configuration-conflict')
  return { revision: record.revision, storeGeneration: projected.storeGeneration }
}

/** Observe only the permitted provisioning prefixes of a caller-stabilized private target. */
export async function readVirginTaskPreflight(directory: string, expectedConfiguration: HistoricalManifest,
  { expectedGeneration, legacyDigestLocale }: VirginOptions = {}) {
  const expected = parseTaskConfiguration(expectedConfiguration)
  const checksumFor = createExplicitStoreChecksum(legacyDigestLocale)
  const bytes = await readVirginTaskImage(directory, expected.task.id)
  const { revision, storeGeneration } = bytes === null ? { revision: null, storeGeneration: null }
    : projectVirginManifest(parsePhysicalEnvelope(bytes), expected, checksumFor, legacyDigestLocale)
  if (expectedGeneration !== undefined && (storeGeneration === null || expectedGeneration !== storeGeneration)) {
    throw new LocalStoreError('stale-revision')
  }
  const cap = expected.task.cap
  const totals = revision === null ? null : Object.freeze({ cap, held: 0, settled: 0, remaining: cap })
  return Object.freeze({ revision, storeGeneration, totals })
}

/** Bind the writer's own source snapshot to the prefix admitted under host maintenance. */
function requireVirginSource(snapshot: Snapshot, expected: VirginSource, locale?: string) {
  for (const [kind, rows] of snapshot.records) {
    if (rows.some(({ record }) => kind !== actionAllowanceKind || record.id !== taskManifestId)) throw new LocalStoreError('corrupt-record')
  }
  if (snapshot.rawAudit.byteLength) throw new LocalStoreError('corrupt-record')
  const manifest = snapshot.records.get(actionAllowanceKind)?.[0]
  if ((manifest?.record.revision ?? null) !== expected.revision) throw new LocalStoreError('stale-revision')
  if (manifest) {
    const source = projectVirginManifest(manifest.envelope, expected.configuration, createExplicitStoreChecksum(locale), locale)
    if (source.storeGeneration !== expected.storeGeneration) throw new LocalStoreError('stale-revision')
  }
}

async function verifyCutoverHistory(originalTaskId: string, evidence: PhysicalTaskEvidence,
  manifest: ReturnType<typeof parseRevision3Manifest>) {
  const { projectId, taskId } = taskStoreIdentity(originalTaskId)
  const { storeGeneration, auditPrefix } = manifest
  const checksumFor = createExplicitStoreChecksum(manifest.legacyDigestLocale)
  const historicalManifest = verifyRecordEnvelope(manifest.sourceManifest, projectId, actionAllowanceKind, checksumFor, taskManifestId).record
  const state = {
    checksumFor,
    async list(kind: string) {
      const rows = await evidence.state.list(kind)
      return rows.map((row) => {
        if (kind === actionAllowanceKind && row.id === taskManifestId) return historicalManifest
        if (row.digestVersion !== legacyDigestVersion) return row
        // A mixed store can require the saved locale even when its manifest uses current digests.
        checksumFor(legacyDigestVersion)
        return verifyRecordEnvelope(physicalEnvelope(evidence, kind, row.id), projectId, kind, checksumFor, row.id).record
      })
    },
  }
  const bytes = evidence.journal()
  const { members, journal } = await readCutoverAuditHistory({
    state, journal: bytes, projectId, storeGeneration, inheritedJournalLength: auditPrefix.eventCount,
  })
  auditPrefixCommitment(bytes, projectId, journal, auditPrefix)
  inheritedHeldCommitment({ taskId, projectId, storeGeneration, members },
    (id) => evidence.recordBytes(actionAllowanceKind, id), manifest.inheritedHeld)
  return Object.freeze({ historicalManifest, inheritedHeld: members, inheritedJournalLength: auditPrefix.eventCount })
}

/** Compare the installed R3 commitments and subsequent protected history on one scoped physical snapshot. */
export function createTaskCutoverVerifier(originalTaskId: string, opened?: TaskStoreMode): VerifyTaskCutover {
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  return async (evidence) => {
    const envelope = physicalEnvelope(evidence, actionAllowanceKind, taskManifestId)
    const manifest = parseRevision3Manifest(envelope, originalTaskId)
    const history = await verifyCutoverHistory(originalTaskId, evidence, manifest)
    if (opened) requireSameMode(opened, { mode: 'protected', storeGeneration: manifest.storeGeneration })
    return history
  }
}

type TaskStoreMode =
  | Readonly<{ mode: 'absent'; storeGeneration: null }>
  | Readonly<{ mode: 'legacy'; storeGeneration: string | null }>
  | Readonly<{ mode: 'protected'; storeGeneration: string }>

/** Bind a previously empty ordinary handle to a peer's first R1 using one writer-protected snapshot. */
export async function bindInitialR1(directory: string, expected: HistoricalManifest,
  checksumFor: LocalRecordPort['checksumFor'], underStateWriter: boolean) {
  const { projectId, taskId } = taskStoreIdentity(expected.task.id)
  const store = await openExistingPromotionStore(directory, projectId, checksumFor, {})
  const snapshot = underStateWriter ? await store.cutoverSnapshotUnderStateWriter()
    : await store.withCutoverWriters(writer => writer.snapshot())
  const manifest = snapshot.records.get(actionAllowanceKind)?.find(({ record }) => record.id === taskManifestId)
  if (manifest?.record.revision !== 1) throw new LocalStoreError('stale-revision')
  const { configuration } = await verifyHistory(snapshot, taskId, projectId, checksumFor)
  if (digest(configuration) !== digest(expected)) throw new Error('task-configuration-conflict')
  return Object.freeze({ mode: 'legacy', storeGeneration: null } as const)
}

/** Null denotes verified Task-store absence. A present snapshot must include its physical manifest. */
export async function readTaskStoreMode(originalTaskId: string, evidence: GatewayModeEvidence,
  { requireL1 = false }: Readonly<{ requireL1?: boolean }> = {}): Promise<TaskStoreMode> {
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  if (evidence === null) {
    if (requireL1) throw new LocalStoreError('l1-activation-required')
    return Object.freeze({ mode: 'absent', storeGeneration: null })
  }

  const { projectId } = taskStoreIdentity(originalTaskId)
  const envelope = 'manifestBytes' in evidence ? parsePhysicalEnvelope(evidence.manifestBytes)
    : physicalEnvelope(evidence, actionAllowanceKind, taskManifestId)
  const checksumFor = 'manifestBytes' in evidence ? evidence.checksumFor : evidence.state.checksumFor
  const { record } = verifyRecordEnvelope(envelope, projectId, actionAllowanceKind, checksumFor, taskManifestId)
  if (!isDeepStrictEqual(record, evidence.manifest)) throw new LocalStoreError('corrupt-record')
  if (record.revision === 3) {
    if ('manifestBytes' in evidence) throw new LocalStoreError('corrupt-record')
    const manifest = parseRevision3Manifest(envelope, originalTaskId)
    await verifyCutoverHistory(originalTaskId, evidence, manifest)
    return Object.freeze({ mode: 'protected', storeGeneration: manifest.storeGeneration })
  }

  const { storeGeneration } = projectManifest(record, projectId, checksumFor)
  if (requireL1) throw new LocalStoreError('l1-activation-required')
  return Object.freeze({ mode: 'legacy', storeGeneration })
}

/** The handle retains its opening decision and supplies a fresh scoped snapshot on every entry. */
export async function recheckTaskStoreMode(originalTaskId: string, opened: TaskStoreMode, evidence: GatewayModeEvidence) {
  requireSameMode(opened, await readTaskStoreMode(originalTaskId, evidence))
}

function requireSameMode(opened: TaskStoreMode, actual: TaskStoreMode) {
  if (actual.mode !== opened.mode || actual.storeGeneration !== opened.storeGeneration) throw new LocalStoreError('stale-revision')
}

type CutoverOptions = Readonly<{
  legacyDigestLocale?: string
  checkpoint?: (stage: Parameters<NonNullable<LocalStoreOptions['checkpoint']>>[0] | 'source-verified') => void | Promise<void>
}>

async function verifyCutoverImage(snapshot: CutoverSnapshot, originalTaskId: string, checksumFor: LocalRecordPort['checksumFor'],
  candidate?: ReturnType<typeof encodeRecordEnvelope>) {
  const { projectId } = taskStoreIdentity(originalTaskId)
  const { collections, snapshotPort } = historyReader(snapshot, checksumFor)
  let recordBytes = snapshot.recordBytes
  if (candidate) {
    // Validate the prospective R3 view before the sole replacement. The final readback uses disk bytes throughout.
    const { record } = verifyRecordEnvelope(candidate, projectId, actionAllowanceKind, checksumFor, taskManifestId)
    collections.get(actionAllowanceKind)!.set(taskManifestId, record)
    const bytes = Buffer.from(JSON.stringify(candidate) + '\n')
    recordBytes = (kind, id) => kind === actionAllowanceKind && id === taskManifestId ? bytes : snapshot.recordBytes(kind, id)
  }
  const manifest = await snapshotPort.read(actionAllowanceKind, taskManifestId)
  if (!manifest) throw new LocalStoreError('corrupt-record')
  const verified = await createTaskCutoverVerifier(originalTaskId)({
    state: snapshotPort, manifest, journal: () => snapshot.rawAudit, recordBytes,
  })
  const { storeGeneration } = projectManifest(verified.historicalManifest, projectId, checksumFor)
  if (storeGeneration === null) throw new LocalStoreError('invalid-record')
  return storeGeneration
}

async function activateUnderMaintenance(directory: string, originalTaskId: string, options: CutoverOptions, checkScope: () => void,
  virgin?: VirginSource) {
  const { projectId, taskId } = taskStoreIdentity(originalTaskId)
  const { legacyDigestLocale, checkpoint } = options
  let checksumFor = createExplicitStoreChecksum(legacyDigestLocale)
  const store = await openExistingPromotionStore(directory, projectId, (version) => checksumFor(version), {
    async checkpoint(stage) {
      checkScope()
      await checkpoint?.(stage)
      checkScope()
    },
  })
  checkScope()
  return store.withCutoverWriters(async (writer) => {
    const source = await writer.readManifest()
    const installedCut = source.record.revision === 3 ? parseRevision3Manifest(source.envelope, originalTaskId) : undefined
    if (installedCut) {
      if (legacyDigestLocale !== undefined && legacyDigestLocale !== installedCut.legacyDigestLocale) {
        throw new LocalStoreError('invalid-record')
      }
      checksumFor = createExplicitStoreChecksum(installedCut.legacyDigestLocale)
    } else if (source.record.revision !== 2) throw new LocalStoreError('invalid-record')

    const first = await writer.snapshot()
    if (virgin) requireVirginSource(first, virgin, legacyDigestLocale)
    const observed = first.records.get(actionAllowanceKind)?.find(({ record }) => record.id === taskManifestId)
    if (observed?.envelope.checksum !== source.envelope.checksum) throw new LocalStoreError('stale-revision')
    const preflight = async (snapshot: CutoverSnapshot) =>
      cutoverPreflight(await verifyR2Snapshot(snapshot, taskId, projectId, checksumFor, true), legacyDigestLocale)
    if (installedCut) await verifyCutoverImage(first, originalTaskId, checksumFor)
    else await preflight(first)

    await checkpoint?.('source-verified')
    await writer.syncSource()
    const current = await writer.snapshot()
    if (current.fingerprint !== first.fingerprint) throw new LocalStoreError('stale-revision')
    checkScope()
    if (installedCut) {
      const generation = await verifyCutoverImage(current, originalTaskId, checksumFor)
      if (generation !== installedCut.storeGeneration) throw new LocalStoreError('stale-revision')
      return generation
    }

    const cut = await preflight(current)
    const candidate = encodeRecordEnvelope({
      kind: actionAllowanceKind, id: taskManifestId, projectId, revision: 3,
      payload: {
        schemaVersion: 'action-allowance/v0.3', sourceManifest: cut.sourceManifest, policyVersion: cut.policyVersion,
        ...(legacyDigestLocale === undefined ? {} : { legacyDigestLocale }),
        inheritedHeld: cut.inheritedHeld, auditPrefix: cut.auditPrefix,
      },
    })
    if (await verifyCutoverImage(current, originalTaskId, checksumFor, candidate) !== cut.storeGeneration) {
      throw new LocalStoreError('corrupt-record')
    }
    checkScope()
    await writer.replaceManifest(candidate)
    try {
      await writer.syncSource()
      const installed = await writer.snapshot()
      const bytes = installed.rawAllowance.get(taskManifestId)
      if (!bytes || !Buffer.from(JSON.stringify(candidate) + '\n').equals(bytes)
        || installed.historyFingerprint !== current.historyFingerprint
        || await verifyCutoverImage(installed, originalTaskId, checksumFor) !== cut.storeGeneration) {
        throw new LocalStoreError('write-uncertain')
      }
    } catch { throw new LocalStoreError('write-uncertain') }
    return cut.storeGeneration
  })
}

type RunInMaintenance = (work: () => Promise<void>) => Promise<void>

/** Only the external owner can grant this scope and decide when to lift maintenance. */
async function withTaskMaintenance(runInMaintenance: RunInMaintenance, work: (checkScope: () => void) => Promise<string>) {
  if (typeof runInMaintenance !== 'function') throw new LocalStoreError('locked')
  let active = true
  let pending: Promise<string> | undefined
  let finished = false
  function checkScope() { if (!active) throw new LocalStoreError('locked') }
  try {
    await runInMaintenance(async () => {
      checkScope()
      if (pending) throw new LocalStoreError('locked')
      pending = work(checkScope)
      try { await pending } finally { finished = true }
    })
    if (!pending || !finished) throw new LocalStoreError('locked')
    return await pending
  } finally {
    active = false
    if (pending) await pending.catch(() => {})
  }
}

export async function activateExistingR2TaskStore(directory: string, originalTaskId: string,
  runInMaintenance: RunInMaintenance, options: CutoverOptions = {}): Promise<string> {
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  return withTaskMaintenance(runInMaintenance, (checkScope) => activateUnderMaintenance(directory, originalTaskId, options, checkScope))
}

export type TaskStoreActivationOptions = Readonly<{
  directory: string
  taskId: string
  legacyDigestLocale?: string
  /** The host establishes maintenance for this target and awaits work once within that scope. */
  runInMaintenance: (target: Readonly<{ directory: string; taskId: string }>, work: () => Promise<void>) => Promise<void>
}>

/** Activate an existing R2 Task or reverify its installed R3 cutover. Return the verified generation. */
export async function activateTaskStoreL1(options: TaskStoreActivationOptions): Promise<string> {
  const keys = ['directory', 'taskId', 'runInMaintenance']
  if (options && !types.isProxy(options) && Object.hasOwn(options, 'legacyDigestLocale')) keys.push('legacyDigestLocale')
  const { directory, taskId, legacyDigestLocale, runInMaintenance } = localObject(options, keys)
  if (typeof directory !== 'string' || directory.includes('\0') || !canonicalGatewayPath(directory)) {
    throw new LocalStoreError('unsafe-path')
  }
  if (!localId(taskId)) throw new LocalStoreError('invalid-id')
  if (typeof runInMaintenance !== 'function' || types.isProxy(runInMaintenance)) throw new LocalStoreError('locked')
  if (legacyDigestLocale !== undefined && typeof legacyDigestLocale !== 'string') throw new LocalStoreError('invalid-record')

  const target = Object.freeze({ directory, taskId })
  return activateExistingR2TaskStore(directory, taskId, (work) => runInMaintenance(target, work), { legacyDigestLocale })
}

export type TaskStoreProvisioningOptions = Omit<TaskStoreActivationOptions, 'taskId'> & Readonly<{
  configuration: Omit<HistoricalManifest, 'schemaVersion'>
  expectedGeneration?: string
}>

/** Prepare a virgin Task or resume its verified setup under one host maintenance scope. */
export async function provisionTaskStoreL1(options: TaskStoreProvisioningOptions): Promise<string> {
  const keys = ['directory', 'configuration', 'runInMaintenance']
  if (options && !types.isProxy(options)) {
    for (const key of ['expectedGeneration', 'legacyDigestLocale']) if (Object.hasOwn(options, key)) keys.push(key)
  }
  const { directory, configuration, runInMaintenance, expectedGeneration, legacyDigestLocale } = localObject(options, keys)
  if (typeof directory !== 'string' || directory.includes('\0') || !canonicalGatewayPath(directory)) {
    throw new LocalStoreError('unsafe-path')
  }
  if (typeof runInMaintenance !== 'function' || types.isProxy(runInMaintenance)) throw new LocalStoreError('locked')
  if ((expectedGeneration !== undefined && typeof expectedGeneration !== 'string')
    || (legacyDigestLocale !== undefined && typeof legacyDigestLocale !== 'string')) throw new LocalStoreError('invalid-record')
  const expected = parseTaskConfiguration({ schemaVersion: 'action-allowance/v0.1',
    ...localObject(configuration, ['task', 'action', 'revision', 'approverId', 'timeoutMs']) })
  const target = Object.freeze({ directory, taskId: expected.task.id })
  return provisionVirginTaskStore(directory, expected, (work) => runInMaintenance(target, work), { expectedGeneration, legacyDigestLocale })
}

/** Prepare one virgin Task under the caller's uninterrupted maintenance scope. */
export async function provisionVirginTaskStore(directory: string, expectedConfiguration: HistoricalManifest,
  runInMaintenance: RunInMaintenance, { expectedGeneration, legacyDigestLocale }: VirginOptions = {}): Promise<string> {
  const configuration = parseTaskConfiguration(expectedConfiguration)
  const id = configuration.task.id
  return withTaskMaintenance(runInMaintenance, async (checkScope) => {
    async function readPrefix(generation?: string) {
      checkScope()
      const prefix = await readVirginTaskPreflight(directory, configuration, { expectedGeneration: generation, legacyDigestLocale })
      checkScope()
      return prefix
    }
    // An installed filename alone cannot acknowledge a stage whose writer exit or readback failed.
    async function advanceTo(revision: 1 | 2 | 3,
      advance: (checkpoint: NonNullable<CutoverOptions['checkpoint']>) => Promise<string | void>) {
      let renamed = false
      try {
        const generation = await advance((stage) => {
          if (stage === 'renamed') renamed = true
          checkScope()
        })
        const installed = await readPrefix(generation ?? undefined)
        if (installed.revision !== revision) throw new LocalStoreError('stale-revision')
        return installed
      } catch (error) {
        if (renamed && !(error instanceof LocalStoreError && error.code === 'write-uncertain')) throw new LocalStoreError('write-uncertain')
        throw error
      }
    }
    let prefix = await readPrefix(expectedGeneration)
    if (prefix.revision === null) {
      prefix = await advanceTo(1, async (checkpoint) => {
        const { projectId, taskId } = taskStoreIdentity(id)
        const state = await openLocalRecordStore(join(directory, 'state'), projectId, { legacyDigestLocale, checkpoint })
        checkScope()
        await openLocalAuditPort(join(directory, 'audit'), projectId)
        checkScope()
        const store = await openExistingPromotionStore(directory, projectId, createExplicitStoreChecksum(legacyDigestLocale), {})
        const allowance = createTaskAllowance(projectId, taskId, configuration.task.cap, configuration)
        await state.exclusive(async (writer) => {
          await store.requireAuditUnlocked()
          requireVirginSource(await store.snapshot(), { ...prefix, configuration }, legacyDigestLocale)
          checkScope()
          await allowance.verifyManifest(writer, 'initialize')
        })
      })
    }
    if (prefix.revision === 1) {
      prefix = await advanceTo(2, (checkpoint) => promoteTaskStore(directory, id, legacyDigestLocale, {
        checkpoint, virgin: { ...prefix, configuration },
      }))
    }
    // Even an installed R3 must pass T0's paired directory sync, readback and writer exits.
    const installed = await advanceTo(3, (checkpoint) => activateUnderMaintenance(directory, id,
      { legacyDigestLocale, checkpoint }, checkScope, { ...prefix, configuration }))
    if (!installed.storeGeneration || installed.storeGeneration !== prefix.storeGeneration) throw new LocalStoreError('write-uncertain')
    return installed.storeGeneration
  })
}

/** Offline and format-only. Checkpoints are private fault-injection hooks. */
export async function promoteTaskStore(directory: string, originalTaskId: string, locale?: string,
  options: LocalStoreOptions & { virgin?: VirginSource } = {}) {
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  const checksumFor = createExplicitStoreChecksum(locale)
  const { projectId, taskId } = taskStoreIdentity(originalTaskId)
  const store = await openExistingPromotionStore(directory, projectId, checksumFor, options)
  await store.requireStateUnlocked()
  await store.requireAuditUnlocked()
  const preflight = await store.snapshot()
  await verifyHistory(preflight, taskId, projectId, checksumFor)
  await store.requireAuditUnlocked()

  return store.exclusive(async (manifest) => {
    await store.requireAuditUnlocked()
    const authoritative = await store.snapshot()
    if (authoritative.fingerprint !== preflight.fingerprint) throw new LocalStoreError('stale-revision')
    if (options.virgin) requireVirginSource(authoritative, options.virgin, locale)
    const { source, storeGeneration } = await verifyHistory(authoritative, taskId, projectId, checksumFor)
    await store.requireAuditUnlocked()
    let expected = source.envelope
    if (storeGeneration === null) {
      const generation = randomBytes(32).toString('hex')
      expected = encodeRecordEnvelope({
        kind: actionAllowanceKind, id: taskManifestId, projectId, revision: 2,
        payload: { schemaVersion: 'action-allowance/v0.2', storeGeneration: generation, sourceManifest: source.envelope },
      })
      const candidate = verifyRecordEnvelope(expected, projectId, actionAllowanceKind, checksumFor, taskManifestId)
      projectManifest(candidate.record, projectId, checksumFor)
      await manifest.replace(expected)
    } else {
      // Establish directory durability even if an earlier process lost its acknowledgement.
      await manifest.sync()
    }
    const installed = await manifest.read()
    const result = projectManifest(installed.record, projectId, checksumFor)
    if (installed.envelope.checksum !== expected.checksum || result.storeGeneration === null) {
      throw new LocalStoreError('write-uncertain')
    }
    return result.storeGeneration
  })
}
