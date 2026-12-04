import assert from 'node:assert/strict'
import { lstat, readFile, unlink, writeFile } from 'node:fs/promises'
import { relative } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { createProtectedActionGateway } from '../dist/internal/action-gateway.js'
import { openProtectedTaskStore } from '../dist/internal/local-store.js'
import { readProtectedAccounting } from '../dist/internal/protected-accounting.js'
import { qualificationEvent } from '../dist/internal/reconciliation-decision.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { promoteTaskStore } from '../dist/internal/store-promotion.js'
import { first, persistedFiles } from './fixture.mjs'
import { installFixtureCutover, verifyFixtureCutover } from './i2-fixture.mjs'
import { auditPath, decisionRows, journal } from './reconciliation-decision-fixture.mjs'
import { assertEntries, assertOnlyDecisionAndEventChanged, proofConfig, proofRequest, proofScope,
  proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const bounds = { timeout: proofTimeout }
const held = { cap: 10, held: 4, settled: 0, remaining: 6 }
const workerUrl = new URL('./i4-application-worker.mjs', import.meta.url)

async function lockIdentity(path) {
  const stat = await lstat(path, { bigint: true })
  assert.ok(stat.isFile())
  return [stat.dev, stat.ino]
}

async function markedApplication(t) {
  const scope = await proofScope(t)
  const { root } = scope
  const options = proofConfig(scope)
  const released = await createActionGateway({ ...options, review: async () => 'PENDING' })
  assert.equal((await released.execute(first)).decision, 'APPROVAL_REQUIRED')
  await promoteTaskStore(root, options.task.id)
  await installFixtureCutover(root, { inheritedJournalLength: (await journal(root)).length })
  const gateway = await createProtectedActionGateway(options, verifyFixtureCutover)
  const original = await gateway.execute(first)
  assert.partialDeepStrictEqual(original, { decision: 'UNKNOWN', reason: 'reconciliation-required', ...held })
  const { projectId } = taskStoreIdentity(options.task.id)
  const store = await openProtectedTaskStore(root, projectId)
  const accounting = () => readProtectedAccounting(store, verifyFixtureCutover, first.operationKey)
  assert.partialDeepStrictEqual(await accounting(), { totals: held, outstandingBytes: 2272,
    slots: { result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null } })
  await assertEntries(scope, [first])
  return { scope, root, gateway, accounting, original, start: (options) => scope.spawn(workerUrl, [root, JSON.stringify(options)]) }
}

async function assertRecorded(root, revision, outcome) {
  const rows = await decisionRows(root)
  assert.equal(rows.length, 1)
  const [row] = rows
  const record = row.envelope.record
  assert.equal(record.revision, revision)
  assert.equal(record.payload.phase, revision === 1 ? 'qualified' : 'applied')
  if (revision === 1) assert.equal(record.payload.appliedAt, null)
  else assert.ok(record.payload.appliedAt >= record.payload.qualification.qualifiedAt)
  assert.partialDeepStrictEqual(record.payload.qualification, { ...proofRequest, outcome })
  const history = await journal(root)
  const native = history.find(({ event }) => event.observationCode === 'execution-unknown')
  assert.ok(native)
  const events = history.filter(({ event }) => event.type === 'reconciliation-decision-qualified')
  assert.deepEqual(events.map(({ event }) => event), [qualificationEvent(record, native.event.runId)])
  assert.ok(events[0].sequence > native.sequence)
  return row
}

function receipt(status, outcome) {
  return { status, ...proofRequest, outcome: outcome === 'confirmed-effect' ? 'reconciled-effect' : 'reconciled-no-effect' }
}

async function assertTerminal(f, outcome) {
  const row = await assertRecorded(f.root, 2, outcome)
  const effect = outcome === 'confirmed-effect'
  const totals = { cap: 10, held: 0, settled: effect ? 4 : 0, remaining: effect ? 6 : 10 }
  assert.partialDeepStrictEqual(await f.accounting(), { totals, outstandingBytes: 0,
    slots: { result: 'spent', interruption: 'retired', qualification: 'spent', terminal: 'reconciliation' } })
  const inspected = await f.gateway.inspect(first.operationKey)
  assert.partialDeepStrictEqual(inspected, { ...totals, decision: effect ? 'EXECUTED' : 'BLOCKED',
    reason: receipt('applied', outcome).outcome, evidenceId: proofRequest.evidenceRef.id })
  assert.deepEqual(await f.gateway.execute(first), { ...inspected, replayed: true })
  await assertEntries(f.scope, [first])
  return row
}

test('protected application leaves UNKNOWN held when evidence is unresolved, incomplete, or mismatched', bounds, async (t) => {
  const f = await markedApplication(t)
  const before = await persistedFiles(f.root)
  const accounting = await f.accounting()
  for (const [options, expected] of [
    [{ outcome: 'unresolved' }, { status: 'unresolved', ...proofRequest }],
    [{ outcome: 'confirmed-no-effect', invalid: 'absence-only' }, { status: 'refused', code: 'invalid-assessment' }],
    [{ outcome: 'confirmed-no-effect', invalid: 'finality-only' }, { status: 'refused', code: 'invalid-assessment' }],
    [{ outcome: 'confirmed-effect', invalid: 'wrong-subject' }, { status: 'refused', code: 'evidence-mismatch' }],
  ]) {
    assert.deepEqual(await f.start(options).result(), { receipt: expected, resolverCalls: 1, clockCalls: 0 })
    assert.deepEqual(await decisionRows(f.root), [])
    assert.deepEqual(await f.accounting(), accounting)
    assert.deepEqual(await f.gateway.execute(first), { ...f.original, replayed: true })
    assert.deepEqual(await persistedFiles(f.root), before)
    await assertEntries(f.scope, [first])
  }
})

test('a final clock rollback leaves the funded event and the original hold', bounds, async (t) => {
  const f = await markedApplication(t)
  const result = await f.start({ mode: 'clock-rollback' }).result()
  assert.deepEqual(result, { receipt: { status: 'refused', code: 'invalid-clock' }, resolverCalls: 1, clockCalls: 2 })
  await assertRecorded(f.root, 1, 'confirmed-effect')
  assert.partialDeepStrictEqual(await f.accounting(), { totals: held, slots: { qualification: 'spent', terminal: null } })
  assert.deepEqual(await f.gateway.execute(first), { ...f.original, replayed: true })
  await assertEntries(f.scope, [first])
})

test('a fresh process withholds an applied replay when its required T9 event is missing', bounds, async (t) => {
  const f = await markedApplication(t)
  const path = await auditPath(f.root)
  const nativeHistory = await readFile(path)
  const outcome = 'confirmed-effect'
  assert.deepEqual((await f.start({ outcome }).result()).receipt, receipt('applied', outcome))
  await assertRecorded(f.root, 2, outcome)
  await writeFile(path, nativeHistory)
  const damaged = await persistedFiles(f.root)
  assert.deepEqual(await f.start({ outcome, failCallbacks: true }).result(), {
    receipt: { status: 'refused', code: 'corrupt-storage' }, resolverCalls: 0, clockCalls: 0,
  })
  assert.deepEqual(await persistedFiles(f.root), damaged)
  await assertEntries(f.scope, [first])
})

test('a killed protected writer leaves a qualified no-effect decision and exact re-attestation releases one hold', bounds, async (t) => {
  const f = await markedApplication(t)
  const before = await persistedFiles(f.root)
  const outcome = 'confirmed-no-effect'
  const stopped = f.start({ outcome, mode: 'before-revision-two' })
  assert.equal((await stopped.next('before-revision-two', 'result')).type, 'before-revision-two')
  const pendingRow = await assertRecorded(f.root, 1, outcome)
  const paths = await Promise.all(['audit', 'state'].map((area) => writerPath(f.root, area)))
  const identities = await Promise.all(paths.map(lockIdentity))
  // Reap the only writer before clearing its known test locks. Retained locks fence normal reads.
  await stopped.kill()
  await assert.rejects(f.gateway.inspect(first.operationKey), { code: 'locked' })
  assert.deepEqual(await Promise.all(paths.map(lockIdentity)), identities)
  for (const path of paths) await unlink(path)
  const pending = await persistedFiles(f.root)
  await assertOnlyDecisionAndEventChanged(f.root, before, pending)
  assert.partialDeepStrictEqual(await f.accounting(), { totals: held, outstandingBytes: 981,
    slots: { result: 'spent', interruption: 'outstanding', qualification: 'spent', terminal: null } })
  assert.deepEqual(await f.gateway.execute(first), { ...f.original, replayed: true })
  await assertEntries(f.scope, [first])

  const changed = await f.start({ outcome, invalid: 'changed-dossier' }).result()
  assert.deepEqual(changed.receipt, { status: 'refused', code: 'request-conflict' })
  assert.deepEqual(await persistedFiles(f.root), pending)
  const resumed = f.start({ outcome })
  assert.notEqual(stopped.pid, resumed.pid)
  const result = await resumed.result()
  assert.equal(result.resolverCalls, 1)
  assert.deepEqual(result.receipt, receipt('applied', outcome))
  const row = await assertTerminal(f, outcome)
  assert.equal(row.path, pendingRow.path)
  assert.deepEqual(row.envelope.record.payload.qualification, pendingRow.envelope.record.payload.qualification)
  const applied = await persistedFiles(f.root)
  const decisionPath = relative(f.root, row.path)
  assert.deepEqual(applied, { ...pending, [decisionPath]: applied[decisionPath] })
  assert.deepEqual(await f.start({ outcome, failCallbacks: true }).result(), {
    receipt: receipt('replayed', outcome), resolverCalls: 0, clockCalls: 0,
  })
  await assertTerminal(f, outcome)
  assert.deepEqual(await persistedFiles(f.root), applied)
})

test('protected confirmed effect survives a lost acknowledgement and a fresh process replays without callbacks', bounds, async (t) => {
  const f = await markedApplication(t)
  const before = await persistedFiles(f.root)
  const outcome = 'confirmed-effect'
  const writer = f.start({ outcome, mode: 'lose-ack' })
  const withheld = await writer.next('durable-without-acknowledgement', 'result')
  assert.equal(withheld.type, 'durable-without-acknowledgement')
  assert.equal(withheld.resolverCalls, 1)
  await assertTerminal(f, outcome)
  const applied = await persistedFiles(f.root)
  await assertOnlyDecisionAndEventChanged(f.root, before, applied)
  await writer.kill()
  assert.ok(writer.trace().phases.every(({ type }) => type !== 'result'))
  const replay = f.start({ outcome, failCallbacks: true })
  assert.notEqual(writer.pid, replay.pid)
  assert.deepEqual(await replay.result(), { receipt: receipt('replayed', outcome), resolverCalls: 0, clockCalls: 0 })
  await assertTerminal(f, outcome)
  assert.deepEqual(await persistedFiles(f.root), applied)
})

for (const mode of ['application-directory-sync', 'post-unlink-sync']) {
  test(`protected revision two withholds success on ${mode} failure`, bounds, async (t) => {
    const f = await markedApplication(t)
    const before = await persistedFiles(f.root)
    const outcome = 'confirmed-effect'
    const writer = f.start({ outcome, mode })
    const failed = await writer.result()
    assert.equal(failed.faults, 1)
    assert.equal(failed.resolverCalls, 1)
    assert.deepEqual(failed.receipt, { status: 'refused', code: 'write-uncertain' })
    await assertRecorded(f.root, 2, outcome)
    const auditLock = await writerPath(f.root, 'audit')
    const stateLock = await writerPath(f.root, 'state')
    await assert.rejects(lstat(auditLock), { code: 'ENOENT' })
    if (mode === 'post-unlink-sync') await assert.rejects(lstat(stateLock), { code: 'ENOENT' })
    const visible = await persistedFiles(f.root)
    const replay = f.start({ outcome, failCallbacks: true })
    assert.notEqual(writer.pid, replay.pid)
    if (mode === 'application-directory-sync') {
      const retained = await lockIdentity(stateLock)
      assert.deepEqual(await replay.result(), {
        receipt: { status: 'refused', code: 'store-busy' }, resolverCalls: 0, clockCalls: 0,
      })
      await assert.rejects(f.gateway.inspect(first.operationKey), { code: 'locked' })
      assert.deepEqual(await lockIdentity(stateLock), retained)
      const withoutLock = { ...visible }
      delete withoutLock[relative(f.root, stateLock)]
      await assertOnlyDecisionAndEventChanged(f.root, before, withoutLock)
    } else {
      assert.deepEqual(await replay.result(), { receipt: receipt('replayed', outcome), resolverCalls: 0, clockCalls: 0 })
      await assert.rejects(lstat(stateLock), { code: 'ENOENT' })
      await assertTerminal(f, outcome)
      await assertOnlyDecisionAndEventChanged(f.root, before, visible)
    }
    assert.deepEqual(await persistedFiles(f.root), visible)
    await assertEntries(f.scope, [first])
  })
}

test('a protected caller whose resolver was overtaken verifies the winner under a fresh writer pair', bounds, async (t) => {
  const f = await markedApplication(t)
  const outcome = 'confirmed-effect'
  const slower = f.start({ outcome, mode: 'pause-resolver' })
  assert.equal((await slower.next('resolving', 'result')).type, 'resolving')
  const winner = f.start({ outcome })
  assert.notEqual(slower.pid, winner.pid)
  assert.deepEqual((await winner.result()).receipt, receipt('applied', outcome))
  await assertTerminal(f, outcome)
  const applied = await persistedFiles(f.root)
  const accounting = await f.accounting()

  slower.send({ type: 'resume' })
  assert.deepEqual(await slower.result(), { receipt: receipt('replayed', outcome), resolverCalls: 1, clockCalls: 0,
    acquired: ['state', 'state', 'audit'] })
  assert.deepEqual(await f.accounting(), accounting)
  await assertTerminal(f, outcome)
  assert.deepEqual(await persistedFiles(f.root), applied)
})
