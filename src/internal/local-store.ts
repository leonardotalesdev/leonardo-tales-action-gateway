import { constants } from 'node:fs'
import { lstat, mkdir, open, readdir, rename, unlink } from 'node:fs/promises'
import { dirname, isAbsolute, join, parse, resolve } from 'node:path'
import { createHash, randomUUID } from 'node:crypto'
import { AsyncLocalStorage } from 'node:async_hooks'
import { isUtf8 } from 'node:buffer'

import { computeRecordEnvelopeChecksum, computeSnapshotChecksum, createLegacySnapshotChecksum, currentDigestVersion, legacyDigestVersion,
  validateExplicitLegacyLocale, type DigestVersion, type SnapshotChecksum } from './digest.js'
import { copyLocalJson, LocalStoreError, maxBytes, rejectLocalProxy, type RecordBody } from './local-record.js'
import { readExecutionAuditBytes } from './execution-audit.js'
import { isReconciliationRecordId, parseReconciliationDecision, reconciliationEventId, sameQualification } from './reconciliation-record.js'
import { parseRevision3Manifest, projectManifest, requireEnabledManifest, taskStoreIdentity } from './store-manifest.js'

export { copyLocalJson, LocalStoreError, type LocalStoreErrorCode } from './local-record.js'
export type LocalRecord = RecordBody & Readonly<{ digestVersion: DigestVersion }>
type RecordWrite = RecordBody & Readonly<{ digestVersion?: DigestVersion }>
export type LocalRecordPort = Readonly<{
  checksumFor(version: DigestVersion): SnapshotChecksum
  read(kind: string, id: string): Promise<LocalRecord | null>
  list(kind: string): Promise<readonly LocalRecord[]>
  create(record: RecordWrite): Promise<void>
  save(record: RecordWrite, expectedRevision: number): Promise<void>
}>
type HistoryReadPort = Pick<LocalRecordPort, 'read' | 'list' | 'checksumFor'>
export type LocalLockedRecordPort = LocalRecordPort & Readonly<{
  strictHistory: HistoryReadPort
  syncDecisionDirectory(): Promise<void>
}>
/** Trusted host critical section. Its scoped port expires when the callback settles. */
export type LocalTransactionalRecordPort = LocalRecordPort & Readonly<{
  exclusive<T>(work: (port: LocalLockedRecordPort) => Promise<T>): Promise<T>
}>
export type LocalAuditPort = Readonly<{
  read(): Promise<string>
  appendLine(build: (history: string) => string | null): Promise<string | null>
}>
/** Fault-injection checkpoints for offline tests, never supplied by an agent. */
export type LocalStoreOptions = Readonly<{
  checkpoint?: (stage: 'temporary-synced' | 'renamed' | 'directory-synced') => void | Promise<void>
}>
type ReconciliationWritePort = HistoryReadPort & Readonly<{
  createDecision(record: LocalRecord): Promise<void>
  applyDecision(record: LocalRecord): Promise<void>
  syncDecisionDirectory(): Promise<void>
}>
export type PairedReconciliationStore = Readonly<{
  projectId: string
  state: Readonly<{
    exclusive<T>(work: (port: ReconciliationWritePort) => Promise<T>): Promise<T>
  }>
  audit: LocalAuditPort
}>
type ReconciliationStoreOptions = Readonly<{
  legacyDigestLocale?: string
  stateCheckpoint?: LocalStoreOptions['checkpoint']
  auditCheckpoint?: LocalStoreOptions['checkpoint']
}>
const pairedStores = new WeakSet<PairedReconciliationStore>()
const writerContext = new AsyncLocalStorage<{ pair?: object; ownsWriter(path: string): boolean }>()

type ScopedOperation = <T>(operation: () => Promise<T>) => Promise<T>

async function withScopedOperations<T>(isOwner: () => boolean, work: (run: ScopedOperation) => Promise<T>): Promise<T> {
  let active = true
  let pending: Promise<unknown> | undefined
  let failure: { error: unknown } | undefined
  function run<U>(operation: () => Promise<U>) {
    if (!active || !isOwner() || pending || failure) return Promise.reject(new LocalStoreError('locked'))
    const result = Promise.resolve().then(operation)
    pending = result
    void result.then(() => { pending = undefined }, (error) => { pending = undefined; failure = { error } })
    return result
  }
  try {
    const result = await work(run)
    if (pending) throw new LocalStoreError('locked')
    if (failure) throw failure.error
    return result
  } finally {
    active = false
    // A started operation always finishes under both writers.
    if (pending) await pending.catch(() => {})
  }
}

export class ProtectedWriterExitError extends LocalStoreError {
  constructor(readonly phase: 'before-unlink' | 'after-unlink', readonly cause: unknown) {
    super('write-uncertain')
  }
}

export function isPairedReconciliationStore(value: unknown): value is PairedReconciliationStore {
  return !!value && typeof value === 'object' && pairedStores.has(value as PairedReconciliationStore)
}

/** Share the explicit R2 locale policy with private R3 storage composition. */
export function createExplicitStoreChecksum(locale?: string, deferLocaleValidation = false): LocalRecordPort['checksumFor'] {
  if (locale !== undefined && !deferLocaleValidation) validateExplicitLegacyLocale(locale)
  let legacy: SnapshotChecksum | undefined
  return (version) => {
    if (version === currentDigestVersion) return computeSnapshotChecksum
    if (version !== legacyDigestVersion) throw new LocalStoreError('invalid-record')
    if (locale === undefined) throw new LocalStoreError('legacy-digest-locale-required')
    if (!legacy) {
      if (deferLocaleValidation) validateExplicitLegacyLocale(locale)
      legacy = createLegacySnapshotChecksum(locale)
    }
    return legacy
  }
}

export const actionAllowanceKind = 'action-allowance'
export const taskManifestId = 'task-allowance'
const kinds = ['tasks', 'runs', 'execution', 'proposals', 'approval-requests', 'approval-decisions', 'gateway-attempts', actionAllowanceKind]
const immutableKinds = ['proposals', 'approval-requests', 'approval-decisions']
const recordKeys = ['kind', 'id', 'projectId', 'revision', 'payload']
function isHistoryRecordFile(name: string, strict: boolean) {
  if (/^[a-f0-9]{64}\.json$/.test(name)) return true
  if (strict && name.endsWith('.json')) throw new LocalStoreError('corrupt-record')
  return false
}
function decisionRecord(record: RecordBody) {
  return record.kind === actionAllowanceKind && isReconciliationRecordId(record.id)
}
export function localId(value: unknown): value is string {
  return typeof value === 'string' && /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,255}$/.test(value)
}
export function localRevision(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
}
export function localTimestamp(value: unknown): value is string {
  if (typeof value !== 'string' || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/.test(value)) return false
  const date = new Date(value)
  return Number.isFinite(date.getTime()) && date.toISOString() === value
}
export function localObject(value: unknown, keys: readonly string[]): Record<string, unknown> {
  rejectLocalProxy(value)
  if (!value || typeof value !== 'object' || Array.isArray(value)
    || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) throw new LocalStoreError('invalid-record')
  const own = Reflect.ownKeys(value)
  if (own.length !== keys.length || own.some((key) => typeof key !== 'string' || !keys.includes(key))) {
    throw new LocalStoreError('invalid-record')
  }
  const result: Record<string, unknown> = Object.create(null)
  for (const key of keys) {
    const descriptor = Object.getOwnPropertyDescriptor(value, key)
    if (!descriptor || !('value' in descriptor)) throw new LocalStoreError('invalid-record')
    result[key] = descriptor.value
  }
  return result
}
function localRecord(value: unknown): RecordBody {
  const raw = localObject(value, recordKeys)
  if (!localId(raw.id) || !localId(raw.projectId) || !String(raw.projectId).startsWith('project-')) throw new LocalStoreError('invalid-id')
  if (typeof raw.kind !== 'string' || !kinds.includes(raw.kind) || !localRevision(raw.revision)) throw new LocalStoreError('invalid-record')
  return Object.freeze({ kind: raw.kind, id: raw.id, projectId: raw.projectId,
    revision: raw.revision, payload: copyLocalJson(raw.payload) })
}
function errno(error: unknown, code: string): boolean { return (error as NodeJS.ErrnoException)?.code === code }
async function syncDirectory(path: string) {
  const handle = await open(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW)
  try { await handle.sync() } finally { await handle.close() }
}
async function safeDirectory(path: string, create: boolean): Promise<void> {
  const root = parse(path).root
  let current = root
  for (const part of path.slice(root.length).split('/').filter(Boolean)) {
    current = join(current, part)
    let entry
    try { entry = await lstat(current) }
    catch (error) {
      if (!create || !errno(error, 'ENOENT')) throw error
      try { await mkdir(current, { mode: 0o700 }) } catch (error) { if (!errno(error, 'EEXIST')) throw error }
      await syncDirectory(dirname(current))
      entry = await lstat(current)
    }
    if (!entry.isDirectory() || entry.isSymbolicLink()) throw new LocalStoreError('unsafe-path')
  }
}
async function readBytes(path: string): Promise<Buffer | null> {
  let handle
  try { handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW) }
  catch (error) {
    if (errno(error, 'ENOENT')) return null
    if (errno(error, 'ELOOP')) throw new LocalStoreError('unsafe-path')
    throw error
  }
  try {
    const stat = await handle.stat()
    if (!stat.isFile() || stat.nlink !== 1 || stat.size > maxBytes) throw new LocalStoreError('unsafe-path')
    return await handle.readFile()
  } finally { await handle.close() }
}

async function readText(path: string): Promise<string | null> {
  return (await readBytes(path))?.toString('utf8') ?? null
}

export function canonicalGatewayPath(path: string): boolean {
  return isAbsolute(path) && resolve(path) === path && path !== '/'
}
async function verifyGatewayDirectory(path: string) {
  await safeDirectory(path, false)
  const stat = await lstat(path)
  if (stat.uid !== process.getuid?.() || (stat.mode & 0o077) !== 0) throw new LocalStoreError('unsafe-path')
}

/** Bind directory synchronization and later reads to the same existing Task paths. */
async function taskDirectoryFence(directory: string, stateBase: string, auditBase: string) {
  const auditDirectory = dirname(auditBase)
  const collections = kinds.map((kind) => join(stateBase, kind))
  const paths = [...collections, auditBase, stateBase, dirname(stateBase), auditDirectory, directory, dirname(directory)]
  const identities = await Promise.all(paths.map(async (path) => {
    await safeDirectory(path, false)
    const { dev, ino } = await lstat(path, { bigint: true })
    return { path, dev, ino }
  }))
  return {
    physicalIdentity: identities.map(({ dev, ino }) => [String(dev), String(ino)]),
    async verifyPaths() {
      await verifyGatewayDirectory(directory)
      for (const { path, dev, ino } of identities) {
        const entry = await lstat(path, { bigint: true })
        if (!entry.isDirectory() || entry.dev !== dev || entry.ino !== ino) throw new LocalStoreError('unsafe-path')
      }
    },
    async syncDirectories(fence: 'paired' | 'qualification' = 'paired') {
      // Synchronize children before the directories that contain their entries.
      for (const { path } of identities) {
        if (fence === 'qualification' && (path === auditBase || path === auditDirectory)) continue
        await syncDirectory(path)
      }
    },
  }
}

async function area(directory: string, projectId: string, options: LocalStoreOptions, create = true) {
  if (!isAbsolute(directory) || resolve(directory) !== directory || process.platform !== 'linux') throw new LocalStoreError('unsafe-path')
  if (!localId(projectId) || !projectId.startsWith('project-')) throw new LocalStoreError('invalid-id')
  const base = join(directory, computeSnapshotChecksum(projectId))
  await safeDirectory(base, create)
  const lockPath = join(base, '.writer.lock')
  async function writer<T>(work: (replace: (path: string, contents: string | Uint8Array) => Promise<void>) => Promise<T>,
    pair?: object): Promise<T> {
    const enclosing = writerContext.getStore()?.pair
    if (enclosing && enclosing !== pair) throw new LocalStoreError('locked')
    await safeDirectory(base, false)
    let lock
    try { lock = await open(lockPath, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600) }
    catch (error) { if (errno(error, 'EEXIST')) throw new LocalStoreError('locked'); throw error }
    let uncertain = false
    let active = true
    const owner = await lock.stat()
    try {
      await lock.writeFile(JSON.stringify({ schemaVersion: 'local-writer-lock/v0.1', projectId }))
      await lock.sync()
      await syncDirectory(base)
      const replace = async (path: string, contents: string | Uint8Array) => {
        if (!active) throw new LocalStoreError('locked')
        if (Buffer.byteLength(contents) > maxBytes) throw new LocalStoreError('invalid-record')
        await safeDirectory(dirname(path), false)
        const temporary = `${path}.tmp-${randomUUID()}`
        let renamed = false
        try {
          const handle = await open(temporary, constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW, 0o600)
          try { await handle.writeFile(contents); await handle.sync() } finally { await handle.close() }
          await options.checkpoint?.('temporary-synced')
          if (!active) throw new LocalStoreError('locked')
          await rename(temporary, path)
          renamed = true
          await options.checkpoint?.('renamed')
          await syncDirectory(dirname(path))
          await options.checkpoint?.('directory-synced')
        } catch (error) {
          if (renamed) { uncertain = true; throw new LocalStoreError('write-uncertain') }
          throw error
        } finally {
          if (!renamed) await unlink(temporary).catch((error) => { if (!errno(error, 'ENOENT')) throw error })
        }
      }
      return await writerContext.run({ pair, ownsWriter: (path) => active && path === lockPath }, () => work(replace))
    } finally {
      active = false
      let unlinked = false
      try {
        await lock.close()
        if (!uncertain) {
          const named = await lstat(lockPath)
          if (named.ino !== owner.ino || named.dev !== owner.dev || named.isSymbolicLink()) throw new LocalStoreError('write-uncertain')
          await unlink(lockPath)
          unlinked = true
          await syncDirectory(base)
        }
      } catch (error) {
        if (pair) throw new ProtectedWriterExitError(unlinked ? 'after-unlink' : 'before-unlink', error)
        throw error
      }
    }
  }
  async function requireUnlocked() {
    await safeDirectory(base, false)
    try { await lstat(lockPath) } catch (error) { if (errno(error, 'ENOENT')) return; throw error }
    throw new LocalStoreError('locked')
  }
  return { base, writer, requireUnlocked }
}

type RecordEnvelope = Readonly<{ schemaVersion: 'local-record-envelope/v0.1'; record: RecordBody; checksum: string }>
  | Readonly<{ schemaVersion: 'local-record-envelope/v0.2'; digestVersion: DigestVersion; record: RecordBody; checksum: string }>
type VerifiedRecord = Readonly<{ envelope: RecordEnvelope; record: LocalRecord }>

export function verifyRecordEnvelope(value: unknown, projectId: string, kind: string,
  checksumFor: LocalRecordPort['checksumFor'], id?: string): VerifiedRecord {
  rejectLocalProxy(value)
  const schemaVersion = value && typeof value === 'object'
    ? Object.getOwnPropertyDescriptor(value, 'schemaVersion')?.value : undefined
  const legacy = schemaVersion === 'local-record-envelope/v0.1'
  if (!legacy && schemaVersion !== 'local-record-envelope/v0.2') throw new LocalStoreError('corrupt-record')
  const raw = localObject(value, legacy ? ['schemaVersion', 'record', 'checksum']
    : ['schemaVersion', 'digestVersion', 'record', 'checksum'])
  const record = localRecord(raw.record)
  const digestVersion = legacy ? legacyDigestVersion : raw.digestVersion
  if (digestVersion !== legacyDigestVersion && digestVersion !== currentDigestVersion) throw new LocalStoreError('corrupt-record')
  const checksum = legacy ? checksumFor(legacyDigestVersion)(record) : computeRecordEnvelopeChecksum({ schemaVersion, digestVersion, record })
  if (raw.checksum !== checksum || record.projectId !== projectId || record.kind !== kind
    || (id !== undefined && record.id !== id)) throw new LocalStoreError('corrupt-record')
  const decoded: LocalRecord = Object.freeze({ ...record, digestVersion })
  if (decisionRecord(record)) parseReconciliationDecision(decoded)
  return { envelope: value as RecordEnvelope, record: decoded }
}

function decodeRecord(text: string, projectId: string, kind: string, checksumFor: LocalRecordPort['checksumFor'], id?: string) {
  try { return verifyRecordEnvelope(JSON.parse(text), projectId, kind, checksumFor, id) }
  catch (error) {
    if (error instanceof LocalStoreError && error.code === 'legacy-digest-locale-required') throw error
    throw new LocalStoreError('corrupt-record')
  }
}

export function encodeRecordEnvelope(record: RecordBody, digestVersion: DigestVersion = currentDigestVersion) {
  const body = { schemaVersion: 'local-record-envelope/v0.2', digestVersion, record } as const
  return { ...body, checksum: computeRecordEnvelopeChecksum(body) }
}

function releasedStoreChecksum(locale?: string): HistoryReadPort['checksumFor'] {
  const legacyChecksum = createLegacySnapshotChecksum(locale)
  return (version) => {
    if (version === legacyDigestVersion) return legacyChecksum
    if (version === currentDigestVersion) return computeSnapshotChecksum
    throw new LocalStoreError('invalid-record')
  }
}

/** Explicit trusted-host storage adapter. No default path, agent tool or auto-recovery. */
export async function openLocalRecordStore(directory: string, projectId: string,
  options: LocalStoreOptions & { legacyDigestLocale?: string } = {}): Promise<LocalTransactionalRecordPort> {
  const checksumFor = releasedStoreChecksum(options.legacyDigestLocale)
  const strictChecksumFor = createExplicitStoreChecksum(options.legacyDigestLocale, true)
  return openRecordStore(directory, projectId, options, checksumFor, strictChecksumFor, true)
}

async function openRecordStore(directory: string, projectId: string, options: LocalStoreOptions,
  checksumFor: HistoryReadPort['checksumFor'], strictChecksumFor: HistoryReadPort['checksumFor'], create: boolean) {
  const { base, writer } = await area(directory, projectId, options, create)
  if (create) for (const kind of kinds) await safeDirectory(join(base, kind), true)

  function pathFor(kind: string, id: string) {
    if (!kinds.includes(kind)) throw new LocalStoreError('invalid-record')
    if (!localId(id)) throw new LocalStoreError('invalid-id')
    return join(base, kind, `${computeSnapshotChecksum(id)}.json`)
  }
  function readRecord(text: string, kind: string, id: string | undefined, strict: boolean): LocalRecord {
    const { record } = decodeRecord(text, projectId, kind, strict ? strictChecksumFor : checksumFor, id)
    if (strict && record.digestVersion === legacyDigestVersion) strictChecksumFor(legacyDigestVersion)
    return record
  }
  async function read(kind: string, id: string, strict = false): Promise<LocalRecord | null> {
    const path = pathFor(kind, id)
    await safeDirectory(dirname(path), false)
    const text = await readText(path)
    if (text === null) return null
    return readRecord(text, kind, id, strict)
  }
  async function write(value: RecordWrite, expected: number | null, replace: (path: string, text: string) => Promise<void>) {
    // Checking for the optional version probes the write envelope before localObject.
    rejectLocalProxy(value)
    const keys = value && Object.hasOwn(value, 'digestVersion') ? [...recordKeys, 'digestVersion'] : recordKeys
    const { digestVersion, ...body } = localObject(value, keys)
    const record = localRecord(body)
    if (record.projectId !== projectId) throw new LocalStoreError('invalid-record')
    const previous = await read(record.kind, record.id)
    if (expected === null) {
      if (previous) throw new LocalStoreError('already-exists')
      if (record.revision !== 1) throw new LocalStoreError('invalid-record')
    } else {
      if (immutableKinds.includes(record.kind) || (record.kind === actionAllowanceKind && record.id === taskManifestId)) throw new LocalStoreError('already-exists')
      if (!localRevision(expected) || !previous || previous.revision !== expected
        || !localRevision(expected + 1) || record.revision !== expected + 1) throw new LocalStoreError('stale-revision')
    }
    const version = digestVersion ?? previous?.digestVersion ?? currentDigestVersion
    if ((version !== legacyDigestVersion && version !== currentDigestVersion)
      || (previous && version !== previous.digestVersion)) throw new LocalStoreError('invalid-record')
    if (decisionRecord(record)) {
      const nextDecision = parseReconciliationDecision({ ...record, digestVersion: version })
      if (previous) {
        const priorDecision = parseReconciliationDecision(previous)
        if (previous.revision !== 1 || record.revision !== 2
          || priorDecision.qualificationDigest !== nextDecision.qualificationDigest
          || priorDecision.runRevisionAtQualification !== nextDecision.runRevisionAtQualification
          || !sameQualification(priorDecision.qualification, nextDecision.qualification)) {
          throw new LocalStoreError('invalid-record')
        }
      }
    }
    await replace(pathFor(record.kind, record.id), `${JSON.stringify(encodeRecordEnvelope(record, version))}\n`)
  }
  async function list(kind: string, strict = false) {
    pathFor(kind, 'validate-id')
    await safeDirectory(join(base, kind), false)
    const results: LocalRecord[] = []
    for (const name of (await readdir(join(base, kind))).sort()) {
      if (!/^[a-f0-9]{64}\.json$/.test(name)) continue
      const text = await readText(join(base, kind, name))
      try {
        const record = readRecord(text!, kind, undefined, strict)
        if (`${computeSnapshotChecksum(record.id)}.json` !== name) throw new Error()
        results.push(record)
      } catch (error) {
        if (strict && error instanceof LocalStoreError && error.code === 'legacy-digest-locale-required') throw error
        throw new LocalStoreError('corrupt-record')
      }
    }
    return Object.freeze(results)
  }
  return Object.freeze({ checksumFor, read, list,
    create: (record: RecordWrite) => writer((replace) => write(record, null, replace)),
    save: (record: RecordWrite, expectedRevision: number) => writer((replace) => write(record, expectedRevision, replace)),
    exclusive: <T>(work: (port: LocalLockedRecordPort) => Promise<T>, pair?: object) => writer(async (replace) => {
      let active = true
      function check() { if (!active) throw new LocalStoreError('locked') }
      function history(strict: boolean): HistoryReadPort {
        return Object.freeze({
          checksumFor: (version) => { check(); return (strict ? strictChecksumFor : checksumFor)(version) },
          read: async (kind, id) => { check(); const result = await read(kind, id, strict); check(); return result },
          list: async (kind) => { check(); const result = await list(kind, strict); check(); return result },
        })
      }
      const scoped: LocalLockedRecordPort = Object.freeze({
        ...history(false),
        strictHistory: history(true),
        async syncDecisionDirectory() {
          check()
          const directory = join(base, actionAllowanceKind)
          await safeDirectory(directory, false)
          await syncDirectory(directory)
          check()
        },
        create: async (record: RecordWrite) => { check(); await write(record, null, replace) },
        save: async (record: RecordWrite, expected: number) => { check(); await write(record, expected, replace) },
      })
      try { return await work(scoped) } finally { active = false }
    }, pair),
  })
}

/** Append-only API; full-file atomic replacement keeps partial JSONL tails out of history. */
export async function openLocalAuditPort(directory: string, projectId: string, options: LocalStoreOptions = {}): Promise<LocalAuditPort> {
  return openAuditPort(directory, projectId, options, true)
}

async function openAuditPort(directory: string, projectId: string, options: LocalStoreOptions,
  create: boolean): Promise<LocalAuditPort> {
  const { base, writer } = await area(directory, projectId, options, create)
  const path = join(base, 'events.jsonl')
  async function read() { await safeDirectory(base, false); return (await readText(path)) ?? '' }
  return Object.freeze({ read, async appendLine(build: (history: string) => string | null) {
    return writer(async (replace) => {
      const history = await read()
      const line = build(history)
      if (line === null) return null
      if (typeof line !== 'string' || !line || /[\r\n]/.test(line)) throw new LocalStoreError('invalid-record')
      await replace(path, `${history}${line}\n`)
      return line
    })
  } })
}

/** Pair existing state and audit beneath one verified Task directory. */
export async function openReconciliationStore(
  directory: string, projectId: string, options: ReconciliationStoreOptions = {},
): Promise<PairedReconciliationStore> {
  if (!canonicalGatewayPath(directory)) throw new LocalStoreError('unsafe-path')
  await verifyGatewayDirectory(directory)
  const checksumFor = createExplicitStoreChecksum(options.legacyDigestLocale, true)
  const state = await openRecordStore(join(directory, 'state'), projectId, { checkpoint: options.stateCheckpoint },
    checksumFor, checksumFor, false)
  const audit = await openAuditPort(join(directory, 'audit'), projectId, { checkpoint: options.auditCheckpoint }, false)
  const store: PairedReconciliationStore = Object.freeze({
    projectId,
    state: Object.freeze({
      exclusive: <T>(work: (port: ReconciliationWritePort) => Promise<T>) => state.exclusive((port) => work(Object.freeze({
        ...port.strictHistory,
        syncDecisionDirectory: port.syncDecisionDirectory,
        async createDecision(record: LocalRecord) {
          if (!decisionRecord(record) || record.revision !== 1) throw new LocalStoreError('invalid-record')
          await port.create(record)
        },
        async applyDecision(record: LocalRecord) {
          if (!decisionRecord(record) || record.revision !== 2) throw new LocalStoreError('invalid-record')
          await port.save(record, 1)
        },
      }))),
    }),
    audit,
  })
  pairedStores.add(store)
  return store
}

type TaskEvidence = Readonly<{
  state: HistoryReadPort
  journal(): Uint8Array
}>
type PhysicalTaskEvidence = TaskEvidence & Readonly<{
  manifest: LocalRecord
  recordBytes(kind: string, id: string): Uint8Array | null
}>
export type GatewayModeEvidence = PhysicalTaskEvidence | Readonly<{
  manifest: LocalRecord
  manifestBytes: Uint8Array
  checksumFor: HistoryReadPort['checksumFor']
}> | null

type VerifiedTaskCutover = Readonly<{
  historicalManifest: LocalRecord
  inheritedHeld: ReadonlySet<string>
  inheritedJournalLength: number
}>
export type VerifyTaskCutover = (evidence: PhysicalTaskEvidence) => VerifiedTaskCutover | Promise<VerifiedTaskCutover>
export type ProtectedTaskEvidence = TaskEvidence & Omit<VerifiedTaskCutover, 'historicalManifest'> & Readonly<{
  cutoverDigest: string
}>
export type ProtectedTaskScope = Pick<LocalRecordPort, 'create' | 'save'> & Pick<LocalAuditPort, 'appendLine'> & Readonly<{
  observe<T>(read: (evidence: ProtectedTaskEvidence) => Promise<T>): Promise<T>
}>
export type ProtectedTaskStore = Readonly<{
  projectId: string
  exclusive<T>(verifyCutover: VerifyTaskCutover, work: (scope: ProtectedTaskScope) => Promise<T>): Promise<T>
  /** A null plan refuses capacity. A verified duplicate returns a plan with no append bytes. */
  qualifyBeforeAudit(verifyCutover: VerifyTaskCutover, expectedCutoverDigest: string,
    revalidate: (state: HistoryReadPort, visibleJournal: Uint8Array) => Promise<LocalRecord>,
    planAppend: (view: ProtectedTaskEvidence, record: LocalRecord) => Promise<Readonly<{ appendBytes: Uint8Array | null }> | null>,
    finalize?: (view: ProtectedTaskEvidence, qualified: LocalRecord) => Promise<LocalRecord>
  ): Promise<'qualified' | 'audit-capacity-exhausted' | LocalRecord>
}>
const protectedStores = new WeakSet<ProtectedTaskStore>()

export function isProtectedTaskStore(value: unknown): value is ProtectedTaskStore {
  return !!value && typeof value === 'object' && protectedStores.has(value as ProtectedTaskStore)
}

/** Each protected writer scope verifies the installed Task cutover. */
export async function openProtectedTaskStore(directory: string, projectId: string,
  { legacyDigestLocale, checkMode }: Readonly<{ legacyDigestLocale?: string; checkMode?: () => Promise<void> }> = {}): Promise<ProtectedTaskStore> {
  if (!canonicalGatewayPath(directory)) throw new LocalStoreError('unsafe-path')
  await verifyGatewayDirectory(directory)
  const checksumFor = createExplicitStoreChecksum(legacyDigestLocale, true)
  const stateDirectory = join(directory, 'state')
  const auditDirectory = join(directory, 'audit')
  const stateArea = await area(stateDirectory, projectId, {}, false)
  const audit = await area(auditDirectory, projectId, {}, false)
  const state = await openRecordStore(stateDirectory, projectId, {}, checksumFor, checksumFor, false)
  const auditPath = join(audit.base, 'events.jsonl')
  const manifestPath = join(stateArea.base, actionAllowanceKind, `${computeSnapshotChecksum(taskManifestId)}.json`)
  const { physicalIdentity, verifyPaths, syncDirectories } = await taskDirectoryFence(directory, stateArea.base, audit.base)

  function decode(bytes: Buffer | null, kind: string, id?: string) {
    if (!bytes || !isUtf8(bytes)) throw new LocalStoreError('corrupt-record')
    const { record } = decodeRecord(bytes.toString('utf8'), projectId, kind, checksumFor, id)
    if (record.digestVersion === legacyDigestVersion) checksumFor(legacyDigestVersion)
    return record
  }

  async function snapshot(verifyCutover: VerifyTaskCutover, isOwner: () => boolean, fence: 'paired' | 'qualification' = 'paired') {
    await verifyPaths()
    const priorManifest = await readBytes(manifestPath)
    const physicalManifest = decode(priorManifest, actionAllowanceKind, taskManifestId)
    // A bound handle distinguishes a verified mode change from malformed storage.
    // The normal R3 path rechecks its generation through the scoped cutover verifier.
    if (physicalManifest.revision !== 3) await checkMode?.()
    requireEnabledManifest(physicalManifest)
    await syncDirectories(fence)
    await verifyPaths()

    const collections = new Map<string, Map<string, { record: LocalRecord; bytes: Buffer }>>()
    for (const kind of kinds) {
      const path = join(stateArea.base, kind)
      const records = new Map<string, { record: LocalRecord; bytes: Buffer }>()
      collections.set(kind, records)
      for (const name of (await readdir(path)).sort()) {
        if (!isHistoryRecordFile(name, true)) continue
        const bytes = await readBytes(join(path, name))
        if (!bytes) throw new LocalStoreError('stale-revision')
        const record = decode(bytes, kind)
        if (name !== `${computeSnapshotChecksum(record.id)}.json` || records.has(record.id)) throw new LocalStoreError('corrupt-record')
        records.set(record.id, { record, bytes })
      }
    }
    const installed = collections.get(actionAllowanceKind)?.get(taskManifestId)
    if (!installed || !installed.bytes.equals(priorManifest!)) throw new LocalStoreError('stale-revision')
    const bytes = (await readBytes(auditPath)) ?? Buffer.alloc(0)
    const events = readExecutionAuditBytes(bytes, projectId)
    await verifyPaths()

    function reader(check: () => void, historicalManifest?: LocalRecord): HistoryReadPort {
      const select = (record: LocalRecord) =>
        historicalManifest && record.kind === actionAllowanceKind && record.id === taskManifestId ? historicalManifest : record
      return Object.freeze({
        checksumFor(version) {
          check()
          const hash = checksumFor(version)
          return (value) => { check(); return hash(value) }
        },
        async read(kind, id) {
          check()
          const row = collections.get(kind)?.get(id)
          return row ? select(row.record) : null
        },
        async list(kind) {
          check()
          const records = collections.get(kind)
          if (!records) throw new LocalStoreError('invalid-record')
          return Object.freeze(Array.from(records.values(), ({ record }) => select(record)))
        },
      })
    }

    let verifying = true
    const verifyScope = () => { if (!verifying || !isOwner()) throw new LocalStoreError('locked') }
    let historicalManifest: LocalRecord
    let inheritedHeld: Set<string>
    let inheritedJournalLength: number
    try {
      const verified = await verifyCutover(Object.freeze({
        get manifest() { verifyScope(); return installed.record },
        state: reader(verifyScope),
        journal() { verifyScope(); return Uint8Array.from(bytes) },
        recordBytes(kind: string, id: string) {
          verifyScope()
          const row = collections.get(kind)?.get(id)
          return row ? Uint8Array.from(row.bytes) : null
        },
      }))
      const { digestVersion, ...body } = localObject(verified.historicalManifest, [...recordKeys, 'digestVersion'])
      if (digestVersion !== currentDigestVersion) throw new LocalStoreError('corrupt-record')
      historicalManifest = Object.freeze({ ...localRecord(body), digestVersion })
      try {
        if (!projectManifest(historicalManifest, projectId, checksumFor).storeGeneration) throw new Error()
      } catch (error) {
        if (error instanceof LocalStoreError && error.code === 'legacy-digest-locale-required') throw error
        throw new LocalStoreError('corrupt-record')
      }
      inheritedHeld = new Set(verified.inheritedHeld)
      inheritedJournalLength = verified.inheritedJournalLength
      if (!Number.isSafeInteger(inheritedJournalLength) || inheritedJournalLength < 0 || inheritedJournalLength > events.length) {
        throw new LocalStoreError('corrupt-record')
      }
    } finally { verifying = false }

    return async <T>(read: (evidence: ProtectedTaskEvidence) => Promise<T>): Promise<T> => {
      let observing = true
      const check = () => { if (!observing || !isOwner()) throw new LocalStoreError('locked') }
      try {
        return await read(Object.freeze({
          state: reader(check, historicalManifest),
          journal() { check(); return Uint8Array.from(bytes) },
          get cutoverDigest() {
            check()
            return createHash('sha256').update(installed.bytes).update('\0')
              .update(JSON.stringify([physicalIdentity, historicalManifest, [...inheritedHeld].sort(), inheritedJournalLength])).digest('hex')
          },
          get inheritedHeld() { check(); return new Set(inheritedHeld) },
          get inheritedJournalLength() { check(); return inheritedJournalLength },
        }))
      } finally { observing = false }
    }
  }

  function currentDecisionRecord(candidate: LocalRecord): LocalRecord {
    const { digestVersion, ...body } = localObject(candidate, [...recordKeys, 'digestVersion'])
    if (digestVersion !== currentDigestVersion) throw new LocalStoreError('invalid-record')
    return Object.freeze({ ...localRecord(body), digestVersion })
  }

  const store: ProtectedTaskStore = Object.freeze({
    projectId,
    async qualifyBeforeAudit(verifyCutover, expectedCutoverDigest, revalidate, planAppend, finalize) {
      if (writerContext.getStore()) throw new LocalStoreError('locked')
      if (typeof planAppend !== 'function' || (finalize !== undefined && typeof finalize !== 'function')) {
        throw new LocalStoreError('invalid-record')
      }
      await verifyPaths()
      const pair = {}
      const isOwner = () => writerContext.getStore()?.pair === pair
      return state.exclusive(async (stateWriter) => {
        const observe = await snapshot(verifyCutover, isOwner, 'qualification')
        const qualified = await observe(async (view) => {
          if (view.cutoverDigest !== expectedCutoverDigest) throw new LocalStoreError('stale-revision')
          // Journal bytes seen with S alone can only be compared to the earlier paired witness.
          const record = currentDecisionRecord(await revalidate(view.state, view.journal()))
          const decision = parseReconciliationDecision(record)
          const manifest = await view.state.read(actionAllowanceKind, taskManifestId)
          if (!manifest) throw new LocalStoreError('corrupt-record')
          const { configuration, storeGeneration } = projectManifest(manifest, projectId, view.state.checksumFor)
          if (record.projectId !== projectId || decision.phase !== 'qualified' || decision.qualification.storeGeneration !== storeGeneration
            || decision.qualification.taskId !== taskStoreIdentity(configuration.task.id).taskId) {
            throw new LocalStoreError('invalid-record')
          }
          return record
        })
        await verifyPaths()
        const prior = await stateWriter.strictHistory.read(actionAllowanceKind, qualified.id)
        if (prior) {
          if (computeSnapshotChecksum(prior) !== computeSnapshotChecksum(qualified)) throw new LocalStoreError('stale-revision')
        } else {
          await stateWriter.create(qualified)
        }
        // Keep S through the real acquisition of A. A contended audit writer leaves revision 1 intact.
        return audit.writer(async (replaceAudit) => {
          async function withDurableDecision<T>(expected: LocalRecord,
            work: (view: ProtectedTaskEvidence, durable: LocalRecord) => Promise<T>): Promise<T> {
            const observePaired = await snapshot(verifyCutover, isOwner)
            return observePaired(async (view) => {
              if (view.cutoverDigest !== expectedCutoverDigest) throw new LocalStoreError('stale-revision')
              const durable = await view.state.read(actionAllowanceKind, expected.id)
              if (!durable || computeSnapshotChecksum(durable) !== computeSnapshotChecksum(expected)) {
                throw new LocalStoreError('stale-revision')
              }
              return work(view, durable)
            })
          }
          const next = await withDurableDecision(qualified, async (view, durable) => {
            const plan = await planAppend(view, durable)
            if (plan === null) return 'audit-capacity-exhausted' as const
            const append = plan.appendBytes
            if (append === null) return 'qualified' as const
            const journal = view.journal()
            if (!(append instanceof Uint8Array) || !append.byteLength || append.byteLength > maxBytes - journal.byteLength) {
              throw new LocalStoreError('invalid-record')
            }
            const bytes = Buffer.from(append)
            const updated = Buffer.concat([journal, bytes])
            const line = readExecutionAuditBytes(updated, projectId).at(-1)
            if (!line || line.event.type !== 'reconciliation-decision-qualified' || line.event.id !== reconciliationEventId(durable.id)
              || line.event.subjectRef.kind !== 'artifact' || line.event.subjectRef.id !== durable.id || line.event.subjectRef.revision !== 1
              || !bytes.equals(Buffer.from(JSON.stringify(line) + '\n'))) throw new LocalStoreError('invalid-record')
            return updated
          })
          if (next === 'audit-capacity-exhausted') return next
          if (next !== 'qualified') {
            await verifyPaths()
            await replaceAudit(auditPath, next)
          }
          if (!finalize) return 'qualified' as const

          const applied = await withDurableDecision(qualified, async (view, durable) => {
            const record = currentDecisionRecord(await finalize(view, durable))
            if (record.id !== durable.id || record.projectId !== durable.projectId || record.kind !== durable.kind
              || record.revision !== 2 || parseReconciliationDecision(record).phase !== 'applied') {
              throw new LocalStoreError('invalid-record')
            }
            return record
          })
          await verifyPaths()
          await stateWriter.save(applied, 1)
          return withDurableDecision(applied, async (_view, durable) => durable)
        }, pair)
      }, pair)
    },
    async exclusive<T>(verifyCutover: VerifyTaskCutover, work: (scope: ProtectedTaskScope) => Promise<T>): Promise<T> {
      if (writerContext.getStore()) throw new LocalStoreError('locked')
      await verifyPaths()
      const pair = {}
      const isOwner = () => writerContext.getStore()?.pair === pair
      return state.exclusive((stateWriter) => audit.writer(async (replaceAudit) => {
        let observe = await snapshot(verifyCutover, isOwner)
        let dirty = false
        return withScopedOperations(isOwner, (run) => work(Object.freeze<ProtectedTaskScope>({
          observe: (read) => run(async () => {
            if (dirty) {
              observe = await snapshot(verifyCutover, isOwner)
              dirty = false
            }
            return observe(read)
          }),
          create: (record) => run(async () => { dirty = true; await stateWriter.create(record) }),
          save: (record, revision) => run(async () => { dirty = true; await stateWriter.save(record, revision) }),
          appendLine: (build) => run(async () => {
            await verifyPaths()
            const history = (await readBytes(auditPath)) ?? Buffer.alloc(0)
            readExecutionAuditBytes(history, projectId)
            const text = history.toString('utf8')
            const line = build(text)
            if (line === null) return null
            if (typeof line !== 'string' || !line || /[\r\n]/.test(line)) throw new LocalStoreError('invalid-record')
            const next = `${text}${line}\n`
            // Physical replacement limits stay distinct from logical pricing.
            if (Buffer.byteLength(next) > maxBytes) throw new LocalStoreError('invalid-record')
            readExecutionAuditBytes(Buffer.from(next), projectId)
            dirty = true
            await replaceAudit(auditPath, next)
            return line
          }),
        })))
      }, pair), pair)
    },
  })
  protectedStores.add(store)
  return store
}

type PromotionSnapshotMode = 'promotion' | 'inherited-held' | 'audit-prefix' | 'inherited-terminal'

/** Existing Task paths only. The writer can replace just the canonical manifest. */
export async function openExistingPromotionStore(
  directory: string, projectId: string, checksumFor: LocalRecordPort['checksumFor'], options: LocalStoreOptions,
) {
  if (!canonicalGatewayPath(directory)) throw new LocalStoreError('unsafe-path')
  await verifyGatewayDirectory(directory)
  const state = await area(join(directory, 'state'), projectId, options, false)
  const audit = await area(join(directory, 'audit'), projectId, {}, false)
  const manifestDirectory = join(state.base, actionAllowanceKind)
  const manifestPath = join(manifestDirectory, `${computeSnapshotChecksum(taskManifestId)}.json`)

  async function scanSnapshot(mode: PromotionSnapshotMode, cutover?: {
    rawRecords: Map<string, Uint8Array>
    history: ReturnType<typeof createHash>
  }) {
    const fingerprint = createHash('sha256')
    const records = new Map<string, VerifiedRecord[]>()
    const rawAllowance = new Map<string, Uint8Array>()
    for (const kind of kinds) {
      const collection = join(state.base, kind)
      let names: string[]
      try {
        await safeDirectory(collection, false)
        names = (await readdir(collection)).sort()
      } catch (error) {
        if (!errno(error, 'ENOENT')) throw error
        names = []
      }
      const rows: VerifiedRecord[] = []
      records.set(kind, rows)
      for (const name of names) {
        if (!isHistoryRecordFile(name, mode !== 'promotion')) continue
        const bytes = await readBytes(join(collection, name))
        if (!bytes) throw new LocalStoreError('stale-revision')
        if (mode !== 'promotion' && !isUtf8(bytes)) throw new LocalStoreError('corrupt-record')
        const row = decodeRecord(bytes.toString('utf8'), projectId, kind, checksumFor)
        if (`${computeSnapshotChecksum(row.record.id)}.json` !== name) throw new LocalStoreError('corrupt-record')
        const frame = JSON.stringify([kind, name, bytes.length])
        fingerprint.update(frame).update(bytes)
        if (cutover) {
          cutover.rawRecords.set(`${kind}/${row.record.id}`, bytes)
          if (kind !== actionAllowanceKind || row.record.id !== taskManifestId) cutover.history.update(frame).update(bytes)
        }
        if (mode === 'inherited-held' && kind === actionAllowanceKind) rawAllowance.set(row.record.id, bytes)
        rows.push(row)
      }
    }
    await safeDirectory(audit.base, false)
    const history = await readBytes(join(audit.base, 'events.jsonl'))
    if (mode !== 'promotion' && history && !isUtf8(history)) throw new LocalStoreError('corrupt-record')
    const auditFrame = JSON.stringify(history?.length ?? null)
    fingerprint.update(auditFrame)
    cutover?.history.update(auditFrame)
    if (history) {
      fingerprint.update(history)
      cutover?.history.update(history)
    }
    const rawAudit: Uint8Array = history ?? new Uint8Array()
    return { records, rawAllowance, rawAudit, fingerprint: fingerprint.digest('hex') }
  }

  async function cutoverSnapshot() {
    const rawRecords = new Map<string, Uint8Array>()
    const history = createHash('sha256')
    const source = await scanSnapshot('inherited-held', { rawRecords, history })
    return {
      ...source, historyFingerprint: history.digest('hex'),
      recordBytes(kind: string, id: string) {
        const bytes = rawRecords.get(`${kind}/${id}`)
        return bytes ? Uint8Array.from(bytes) : null
      },
    }
  }

  async function readManifest() {
    await safeDirectory(manifestDirectory, false)
    const text = await readText(manifestPath)
    if (text === null) throw new LocalStoreError('stale-revision')
    return decodeRecord(text, projectId, actionAllowanceKind, checksumFor, taskManifestId)
  }

  return {
    snapshot: (mode: PromotionSnapshotMode = 'promotion') => scanSnapshot(mode),
    async cutoverSnapshotUnderStateWriter() {
      // A released writer can encounter R3 after an activation. Complete S→A on the same Task.
      const stateOwner = writerContext.getStore()
      const check = () => {
        if (!stateOwner?.ownsWriter(join(state.base, '.writer.lock'))) throw new LocalStoreError('locked')
      }
      check()
      const { verifyPaths } = await taskDirectoryFence(directory, state.base, audit.base)
      const snapshot = await audit.writer(async () => {
        check()
        await verifyPaths()
        const cut = await cutoverSnapshot()
        await verifyPaths()
        check()
        return cut
      }, {})
      check()
      return snapshot
    },
    requireStateUnlocked: state.requireUnlocked,
    requireAuditUnlocked: audit.requireUnlocked,
    async withCutoverWriters<T>(work: (scope: Readonly<{
      readManifest: typeof readManifest
      snapshot: typeof cutoverSnapshot
      syncSource(): Promise<void>
      replaceManifest(candidate: RecordEnvelope): Promise<void>
    }>) => Promise<T>) {
      if (writerContext.getStore()) throw new LocalStoreError('locked')
      const { verifyPaths, syncDirectories } = await taskDirectoryFence(directory, state.base, audit.base)
      const pair = {}
      const isOwner = () => writerContext.getStore()?.pair === pair
      return state.writer((replace) => audit.writer(() => withScopedOperations(isOwner, (run) => {
        function checked<U>(operation: () => Promise<U>) {
          return run(async () => {
            await verifyPaths()
            const result = await operation()
            await verifyPaths()
            return result
          })
        }
        return work(Object.freeze({
          readManifest: () => checked(readManifest),
          snapshot: () => checked(cutoverSnapshot),
          syncSource: () => checked(syncDirectories),
          replaceManifest: (candidate: RecordEnvelope) => run(async () => {
            await verifyPaths()
            const verified = verifyRecordEnvelope(candidate, projectId, actionAllowanceKind, checksumFor, taskManifestId)
            requireEnabledManifest(verified.record)
            await replace(manifestPath, `${JSON.stringify(candidate)}\n`)
            try { await verifyPaths() } catch { throw new LocalStoreError('write-uncertain') }
          }),
        }))
      }), pair), pair)
    },
    exclusive<T>(work: (manifest: {
      read: typeof readManifest
      replace(candidate: RecordEnvelope): Promise<void>
      sync(): Promise<void>
    }) => Promise<T>) {
      return state.writer((replace) => work({
        read: readManifest,
        replace: (candidate) => replace(manifestPath, `${JSON.stringify(candidate)}\n`),
        sync: () => syncDirectory(manifestDirectory),
      }))
    },
  }
}

async function directoryExists(path: string) {
  try { await safeDirectory(path, false); return true }
  catch (error) { if (errno(error, 'ENOENT')) return false; throw error }
}

/** Read a fixed provisioning image. The caller supplies stability; this scan never takes a writer. */
export async function readVirginTaskImage(directory: string, originalTaskId: string): Promise<Uint8Array | null> {
  if (!canonicalGatewayPath(directory) || process.platform !== 'linux') throw new LocalStoreError('unsafe-path')
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  await verifyGatewayDirectory(directory)

  const key = computeSnapshotChecksum(taskStoreIdentity(originalTaskId).projectId)
  const state = join(directory, 'state', key)
  const audit = join(directory, 'audit', key)
  const manifestPath = join(state, actionAllowanceKind, computeSnapshotChecksum(taskManifestId) + '.json')
  const journalPath = join(audit, 'events.jsonl')
  const directories = new Set([dirname(state), state, dirname(audit), audit, ...kinds.map((kind) => join(state, kind))])
  const pending = [directory]
  let manifest: Buffer | null = null
  let hasJournal = false
  while (pending.length) {
    const current = pending.pop()!
    await safeDirectory(current, false)
    for (const entry of await readdir(current, { withFileTypes: true })) {
      const path = join(current, entry.name)
      if (entry.isDirectory() && directories.delete(path)) {
        pending.push(path)
        continue
      }
      if ((current === state || current === audit) && entry.name === '.writer.lock') throw new LocalStoreError('locked')
      if (entry.isSymbolicLink()) throw new LocalStoreError('unsafe-path')
      if (!entry.isFile() || (path !== manifestPath && path !== journalPath)) throw new LocalStoreError('corrupt-record')
      const bytes = await readBytes(path)
      if (!bytes) throw new LocalStoreError('stale-revision')
      if (path === journalPath) {
        if (bytes.byteLength) throw new LocalStoreError('corrupt-record')
        hasJournal = true
      } else manifest = bytes
    }
  }
  // Ordinary setup opens both areas and all collections before creating the R1 manifest.
  if ((manifest !== null && directories.size !== 0) || (manifest === null && hasJournal)) throw new LocalStoreError('corrupt-record')
  return manifest
}

async function verifyAbsentTaskStore(stateBase: string, auditBase: string) {
  for (const base of [stateBase, auditBase]) {
    if (!await directoryExists(base)) continue
    for (const name of await readdir(base)) {
      if (name === '.writer.lock') {
        if (writerContext.getStore()?.ownsWriter(join(base, name))) continue
        throw new LocalStoreError('locked')
      }
      if (base !== stateBase || !kinds.includes(name)) throw new LocalStoreError('corrupt-record')
      const collection = join(stateBase, name)
      await safeDirectory(collection, false)
      if ((await readdir(collection)).length !== 0) throw new LocalStoreError('corrupt-record')
    }
  }
}

/** Read only the installed legacy manifest. R3 also requires its physical history from a single writer scope. */
export async function readGatewayModeEvidence(directory: string, originalTaskId: string, legacyDigestLocale?: string,
  strictChecksumFor?: HistoryReadPort['checksumFor']):
  Promise<Readonly<{ evidence: GatewayModeEvidence; legacyDigestLocale?: string }>> {
  if (!canonicalGatewayPath(directory) || process.platform !== 'linux') throw new LocalStoreError('unsafe-path')
  if (!localId(originalTaskId)) throw new LocalStoreError('invalid-id')
  if (!await directoryExists(directory)) return { evidence: null }
  await verifyGatewayDirectory(directory)

  const { projectId } = taskStoreIdentity(originalTaskId)
  const key = computeSnapshotChecksum(projectId)
  const stateBase = join(directory, 'state', key)
  const auditBase = join(directory, 'audit', key)
  const collection = join(stateBase, actionAllowanceKind)
  const manifestPath = join(collection, computeSnapshotChecksum(taskManifestId) + '.json')
  const manifestBytes = await directoryExists(collection) ? await readBytes(manifestPath) : null
  if (!manifestBytes) {
    await verifyAbsentTaskStore(stateBase, auditBase)
    return { evidence: null }
  }

  if (!isUtf8(manifestBytes)) throw new LocalStoreError('corrupt-record')
  const checksumFor = strictChecksumFor ?? releasedStoreChecksum(legacyDigestLocale)
  const { envelope, record } = decodeRecord(manifestBytes.toString('utf8'), projectId, actionAllowanceKind, checksumFor, taskManifestId)
  if (record.revision !== 3) return { evidence: { manifest: record, manifestBytes, checksumFor }, legacyDigestLocale }

  const installed = parseRevision3Manifest(envelope, originalTaskId)
  const protectedChecksumFor = createExplicitStoreChecksum(installed.legacyDigestLocale)
  const store = await openExistingPromotionStore(directory, projectId, protectedChecksumFor, {})
  const cut = writerContext.getStore()?.ownsWriter(join(stateBase, '.writer.lock'))
    ? await store.cutoverSnapshotUnderStateWriter()
    : await store.withCutoverWriters((writer) => writer.snapshot())
  const captured = cut.recordBytes(actionAllowanceKind, taskManifestId)
  if (!captured || !manifestBytes.equals(captured)) throw new LocalStoreError('stale-revision')
  const state: HistoryReadPort = {
    checksumFor: protectedChecksumFor,
    async read(kind, id) { return cut.records.get(kind)?.find(({ record }) => record.id === id)?.record ?? null },
    async list(kind) {
      const rows = cut.records.get(kind)
      if (!rows) throw new LocalStoreError('invalid-record')
      return rows.map(({ record }) => record)
    },
  }
  return { evidence: { manifest: record, recordBytes: cut.recordBytes, state, journal: () => Uint8Array.from(cut.rawAudit) },
    legacyDigestLocale: installed.legacyDigestLocale }
}
