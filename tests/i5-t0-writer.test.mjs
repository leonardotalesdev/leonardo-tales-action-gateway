import assert from 'node:assert/strict'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { basename, dirname, join, relative } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { operationId } from '../dist/internal/action-allowance.js'
import { createProtectedActionGateway } from '../dist/internal/action-gateway.js'
import { actionAllowanceKind, openProtectedTaskStore, taskManifestId } from '../dist/internal/local-store.js'
import { readProtectedAccounting } from '../dist/internal/protected-accounting.js'
import { parseRevision3Manifest, taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { activateExistingR2TaskStore, createTaskCutoverVerifier, promoteTaskStore,
  readR2CutoverPreflight } from '../dist/internal/store-promotion.js'
import { config, first, persistedFiles, projectDirectory, records, second, third, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { decisionRows, openKernel, promotedAmbiguous, startNative } from './reconciliation-decision-fixture.mjs'

const noEffect = { ...third, input: { ...third.input, rows: 2 } }

// The fixture owns the only admission route. Submitted operations cannot restart themselves.
function syntheticHost() {
  let admitting = true
  let active = 0
  return {
    async submit(work) {
      if (!admitting) throw new Error('fixture-admission-stopped')
      active++
      try { return await work() } finally { active-- }
    },
    stopAdmission() { admitting = false },
    async runInMaintenance(work) {
      if (admitting || active) throw new Error('fixture-maintenance-unavailable')
      return await work()
    },
  }
}

async function existingTask(t, { mixed = false, pendingReview, firstUnknown = false } = {}) {
  const root = await workspace(t)
  const settings = config(root)
  const taskId = settings.task.id
  const host = syntheticHost()
  let calls = 0
  settings.tool.execute = async ({ batch }) => {
    calls++
    if (mixed && batch === noEffect.input.batch) return { outcome: 'no-effect', evidenceId: 'synthetic-no-effect' }
    return batch === first.input.batch && !firstUnknown ? { outcome: 'executed', evidenceId: 'synthetic-result' } : { outcome: 'unknown' }
  }
  if (pendingReview) settings.review = ({ operationKey }) =>
    operationKey === second.operationKey ? pendingReview() : Promise.resolve('APPROVED')
  let gateway = await createActionGateway(settings)
  const execute = (input) => host.submit(() => gateway.execute(input))
  assert.equal((await execute(first)).decision, firstUnknown ? 'UNKNOWN' : 'EXECUTED')
  if (mixed) {
    assert.equal((await execute(noEffect)).reason, 'confirmed-no-effect')
    assert.equal((await execute(second)).decision, 'UNKNOWN')
  }
  const generation = await promoteTaskStore(root, taskId)
  gateway = await createActionGateway(settings)
  const manifest = (await records(root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === taskManifestId)
  assert.equal(manifest.envelope.record.revision, 2)
  const stateLock = join(await projectDirectory(root, 'state'), '.writer.lock')
  const auditLock = join(await projectDirectory(root, 'audit'), '.writer.lock')
  return { root, taskId, host, execute, settings, manifest, generation, stateLock, auditLock, handlerCalls: () => calls,
    inspect: (key) => host.submit(() => gateway.inspect(key)),
    activate: (options) => activateExistingR2TaskStore(root, taskId, host.runInMaintenance, options) }
}

// The store takes writer locks and opens a temporary file for each durable replacement.
async function observeWrites(work) {
  const locks = []
  const data = []
  const replacements = []
  const { open, rename } = fs
  fs.open = async (path, flags, ...rest) => {
    const writing = typeof flags === 'string' ? /[aw+]/.test(flags)
      : flags & (constants.O_WRONLY | constants.O_RDWR | constants.O_CREAT | constants.O_TRUNC)
    if (writing) (basename(path) === '.writer.lock' ? locks : data).push(path)
    return open(path, flags, ...rest)
  }
  fs.rename = async (from, to) => {
    replacements.push(to)
    return rename(from, to)
  }
  syncBuiltinESMExports()
  try { await work() } finally {
    Object.assign(fs, { open, rename })
    syncBuiltinESMExports()
  }
  return { locks, data, replacements }
}

function assertNoDataWrites(writes) {
  assert.deepEqual(writes.data, [])
  assert.deepEqual(writes.replacements, [])
}

async function assertAccountingReadOnly(f, exercise) {
  const locks = []
  for (const area of ['state', 'audit']) locks.push(join(await projectDirectory(f.root, area), '.writer.lock'))
  await assertReadOnly(f, exercise, locks)
}

async function assertInheritedHold(f, receipt) {
  assert.partialDeepStrictEqual(receipt, { decision: 'UNKNOWN', held: 4, settled: 0, remaining: 6 })
  const store = await openProtectedTaskStore(f.root, taskStoreIdentity(f.taskId).projectId)
  await assertAccountingReadOnly(f, async () => {
    const accounting = await readProtectedAccounting(store, createTaskCutoverVerifier(f.taskId), receipt.operationKey)
    const { cap, held, settled, remaining } = receipt
    assert.deepEqual(accounting.totals, { cap, held, settled, remaining })
    assert.equal(accounting.selected.result, null)
    assert.equal(accounting.slots, null)
    assert.equal(accounting.outstandingBytes, 0)
  })
}

test('T0 replaces only the manifest, preserves the mixed R2 balance and verifies the same generation on repeat', async (t) => {
  const f = await existingTask(t, { mixed: true })
  const success = await f.inspect(first.operationKey)
  const released = await f.inspect(noEffect.operationKey)
  const unknown = await f.inspect(second.operationKey)
  f.host.stopAdmission()
  const original = Object.fromEntries(Object.entries(f.manifest.envelope).reverse())
  await fs.writeFile(f.manifest.path, JSON.stringify(original) + '\n')
  const cut = await readR2CutoverPreflight(f.root, f.taskId)
  const balance = { cap: 10, held: 3, settled: 4, remaining: 3 }
  assert.deepEqual(cut.totals, balance)
  const before = await persistedFiles(f.root)
  const writes = await observeWrites(async () => assert.equal(await f.activate(), f.generation))
  assert.deepEqual(writes.locks, [f.stateLock, f.auditLock])
  assert.equal(writes.data.length, 1)
  assert.ok(writes.data[0].startsWith(f.manifest.path + '.tmp-'))
  assert.deepEqual(writes.replacements, [f.manifest.path])

  const after = await persistedFiles(f.root)
  const name = relative(f.root, f.manifest.path)
  assert.notDeepEqual(after[name], before[name])
  assert.deepEqual(after, { ...before, [name]: after[name] })
  const installed = parseRevision3Manifest(JSON.parse(after[name]), f.taskId)
  assert.equal(JSON.stringify(installed.sourceManifest), JSON.stringify(original))
  assert.equal(installed.storeGeneration, f.generation)
  assert.equal(installed.policyVersion, cut.policyVersion)
  assert.deepEqual(installed.inheritedHeld, cut.inheritedHeld)
  assert.deepEqual(installed.auditPrefix, cut.auditPrefix)

  const store = await openProtectedTaskStore(f.root, cut.projectId)
  const verify = createTaskCutoverVerifier(f.taskId)
  for (const [receipt, decision, reason, result] of [
    [success, 'EXECUTED', 'confirmed-success', { status: 'confirmed-success', evidenceRef: { id: 'synthetic-result', revision: 1 } }],
    [released, 'BLOCKED', 'confirmed-no-effect', { status: 'confirmed-failure', effect: 'not-performed',
      evidenceRef: { id: 'synthetic-no-effect', revision: 1 } }],
    [unknown, 'UNKNOWN', 'reconciliation-required', null],
  ]) {
    await t.test(reason, async () => {
      assert.partialDeepStrictEqual(receipt, { ...balance, decision, reason, evidenceId: result?.evidenceRef.id ?? null })
      await assertAccountingReadOnly(f, async () => {
        const { totals, selected, slots, outstandingBytes } = await readProtectedAccounting(store, verify, receipt.operationKey)
        const { cap, settled, held, remaining } = receipt
        assert.deepEqual(totals, { cap, settled, held, remaining })
        assert.partialDeepStrictEqual(selected.value, { phase: 'held', key: receipt.operationKey,
          runId: receipt.runId, proposalDigest: receipt.proposalDigest, amount: receipt.requested })
        assert.deepEqual(structuredClone(selected.result), result)
        assert.equal(slots, null)
        assert.equal(outstandingBytes, 0)
      })
    })
  }

  const repeat = await observeWrites(async () => assert.equal(await f.activate(), f.generation))
  assertNoDataWrites(repeat)
  assert.deepEqual(await persistedFiles(f.root), after)
  assert.equal(f.handlerCalls(), 3)
})

test('protected inherited accounting requires the original attempt and the original Run result witness', async (t) => {
  const f = await existingTask(t, { mixed: true })
  f.host.stopAdmission()
  await f.activate()
  const store = await openProtectedTaskStore(f.root, taskStoreIdentity(f.taskId).projectId)
  const verify = createTaskCutoverVerifier(f.taskId)
  const attempts = await records(f.root, 'gateway-attempts')
  const success = attempts.find(({ envelope }) => envelope.record.payload.result?.status === 'confirmed-success')
  const failure = attempts.find(({ envelope }) => envelope.record.payload.result?.effect === 'not-performed')
  assert.equal(success.envelope.record.payload.phase, 'closed')
  const saved = await fs.readFile(success.path)
  await fs.unlink(success.path)
  await assertAccountingReadOnly(f, () =>
    assert.rejects(readProtectedAccounting(store, verify, first.operationKey), { code: 'corrupt-record' }))
  // An earlier reserved attempt without a result cannot explain the surviving confirmed execution and journal line.
  await replaceFixtureRecord(success, { revision: 2, payload: { ...success.envelope.record.payload, phase: 'reserved', result: null } })
  await assertAccountingReadOnly(f, () =>
    assert.rejects(readProtectedAccounting(store, verify, first.operationKey), { code: 'corrupt-record' }))
  await fs.writeFile(success.path, saved)

  // Both the closed no-effect attempt and its exact committed audit line remain present.
  const run = (await records(f.root, 'runs')).find(({ envelope }) => envelope.record.id === failure.envelope.record.payload.binding.runId)
  const { payload } = run.envelope.record
  const last = payload.appliedEvents.at(-1)
  assert.equal(last.type, 'fail')
  assert.match(last.id, /^result-/)
  const appliedEvents = [...payload.appliedEvents.slice(0, -1), { ...last, id: 'another-result-witness' }]
  await replaceFixtureRecord(run, { payload: { ...payload, appliedEvents } })
  await assertAccountingReadOnly(f, () =>
    assert.rejects(readProtectedAccounting(store, verify, noEffect.operationKey), { code: 'corrupt-record' }))
})

test('a confirmed result still reserved at revision 3 keeps its inherited hold after T0', async (t) => {
  const f = await existingTask(t)
  const [attempt] = await records(f.root, 'gateway-attempts')
  assert.equal(attempt.envelope.record.payload.phase, 'closed')
  await replaceFixtureRecord(attempt, { revision: 3, payload: { ...attempt.envelope.record.payload, phase: 'reserved' } })
  const receipt = await f.inspect(first.operationKey)
  f.host.stopAdmission()
  await f.activate()
  await assertInheritedHold(f, receipt)
})

test('protected reads keep a private inherited terminal-no-retry held without projecting a native result', async (t) => {
  const root = await workspace(t)
  const taskId = config(root).task.id
  const host = syntheticHost()
  const continuation = Promise.withResolvers()
  const f = await host.submit(() => startNative(root, Promise.withResolvers(), continuation))
  continuation.resolve({ status: 'confirmed-failure', effect: 'terminal-no-retry', evidenceRef: { id: 'private-result', revision: 2 } })
  assert.equal((await host.submit(() => f.native.execute(f.proposalId))).status, 'failed')
  const receipt = await f.gateway.inspect(first.operationKey)
  host.stopAdmission()
  assert.equal(await activateExistingR2TaskStore(root, taskId, host.runInMaintenance), f.generation)
  await assertInheritedHold({ root, taskId, handlerCalls: f.invocations }, receipt)
})

test('a qualified-only inherited decision retains its hold after T0', async (t) => {
  const host = syntheticHost()
  const f = await host.submit(() => promotedAmbiguous(t))
  let samples = 0
  const kernel = await openKernel(f.root, { now: () => {
    if (++samples === 2) throw new Error('fixture stops before application')
    return f.qualification.qualifiedAt
  } })
  await assert.rejects(host.submit(() => kernel.adjudicator.apply(kernel.issuer.issue(f.qualification))), { code: 'invalid-clock' })
  const [decision] = await decisionRows(f.root)
  assert.equal(decision.envelope.record.revision, 1)
  assert.equal(decision.envelope.record.payload.phase, 'qualified')
  const receipt = await f.gateway.inspect(first.operationKey)
  const taskId = f.options.task.id
  host.stopAdmission()
  assert.equal(await activateExistingR2TaskStore(f.root, taskId, host.runInMaintenance), f.generation)
  await assertInheritedHold({ root: f.root, taskId, handlerCalls: () => f.calls.handler }, receipt)
})

test('T0 requires external maintenance even when both writers are free during a live old review', async (t) => {
  const waiting = Promise.withResolvers()
  const finish = Promise.withResolvers()
  const f = await existingTask(t, { pendingReview: async () => { waiting.resolve(); await finish.promise; return 'PENDING' } })
  const active = f.execute(second)
  try {
    await Promise.race([waiting.promise, active.then(() => assert.fail('expected a live review callback'))])
    for (const lock of [f.stateLock, f.auditLock]) await assert.rejects(fs.access(lock), { code: 'ENOENT' })
    const before = await persistedFiles(f.root)
    const writes = await observeWrites(async () => {
      await assert.rejects(async () => activateExistingR2TaskStore(f.root, f.taskId, undefined))
      await assert.rejects(f.activate(), /fixture-maintenance-unavailable/)
      f.host.stopAdmission()
      await assert.rejects(f.activate(), /fixture-maintenance-unavailable/)
    })
    assert.deepEqual(writes, { locks: [], data: [], replacements: [] })
    assert.deepEqual(await persistedFiles(f.root), before)
  } finally { finish.resolve(); await active }
  assert.equal(await f.activate(), f.generation)
  assert.equal(f.handlerCalls(), 1)
})

for (const area of ['state', 'audit']) {
  test('a busy ' + area + ' writer prevents T0 business writes', async (t) => {
    const f = await existingTask(t)
    f.host.stopAdmission()
    const lock = area === 'state' ? f.stateLock : f.auditLock
    await fs.writeFile(lock, 'fixture owns this writer', { flag: 'wx', mode: 0o600 })
    const before = await persistedFiles(f.root)
    const writes = await observeWrites(async () => assert.rejects(f.activate(), { code: 'locked' }))
    assertNoDataWrites(writes)
    assert.deepEqual(await persistedFiles(f.root), before)
    assert.equal(f.handlerCalls(), 1)
  })
}

test('T0 refuses an R2 store missing an unused collection without recreating it', async (t) => {
  const root = await workspace(t)
  const settings = config(root)
  const host = syntheticHost()
  let calls = 0
  settings.review = async () => 'PENDING'
  settings.tool.execute = async () => { calls++; return { outcome: 'unknown' } }
  const gateway = await createActionGateway(settings)
  assert.equal((await host.submit(() => gateway.execute(first))).decision, 'APPROVAL_REQUIRED')
  host.stopAdmission()
  const taskId = settings.task.id
  const generation = await promoteTaskStore(root, taskId)
  const unused = join(await projectDirectory(root, 'state'), 'gateway-attempts')
  assert.deepEqual(await fs.readdir(unused), [])
  await fs.rmdir(unused)
  // The former R2 reader can still verify this pending history.
  assert.equal((await readR2CutoverPreflight(root, taskId)).storeGeneration, generation)
  const before = await persistedFiles(root)
  const writes = await observeWrites(async () => {
    await assert.rejects(activateExistingR2TaskStore(root, taskId, host.runInMaintenance))
  })
  assertNoDataWrites(writes)
  assert.deepEqual(await persistedFiles(root), before)
  await assert.rejects(fs.access(unused), { code: 'ENOENT' })
  assert.equal(calls, 0)
})

for (const damage of ['raw source drift', 'unreadable source']) {
  test('T0 refuses ' + damage + ' on the locked reread', async (t) => {
    const f = await existingTask(t)
    f.host.stopAdmission()
    const [run] = await records(f.root, 'runs')
    const before = await persistedFiles(f.root)
    const name = relative(f.root, run.path)
    const changed = damage === 'raw source drift' ? Buffer.concat([Buffer.from(' '), before[name]]) : Buffer.from('{')
    let changedByFixture = 0
    const checkpoint = async (stage) => {
      if (stage !== 'source-verified') return
      await Promise.all([fs.access(f.stateLock), fs.access(f.auditLock)])
      changedByFixture++
      await fs.writeFile(run.path, changed)
    }
    const writes = await observeWrites(async () => assert.rejects(f.activate({ checkpoint })))
    assert.equal(changedByFixture, 1)
    assertNoDataWrites(writes)
    assert.deepEqual(await persistedFiles(f.root), { ...before, [name]: changed })
    assert.equal(f.handlerCalls(), 1)
  })
}

test('an uncertain T0 rename withholds success and the synthetic host keeps admission stopped', async (t) => {
  const f = await existingTask(t)
  f.host.stopAdmission()
  const before = await persistedFiles(f.root)
  let reported
  const logFailure = (work) => f.host.runInMaintenance(() => work().catch((error) => { reported = error }))
  const writes = await observeWrites(async () => assert.rejects(activateExistingR2TaskStore(f.root, f.taskId, logFailure, {
    checkpoint(stage) { if (stage === 'renamed') throw new Error('fixture interrupted directory sync') },
  }), (error) => error === reported && error.code === 'write-uncertain'))
  assert.deepEqual(writes.replacements, [f.manifest.path])
  await fs.access(f.stateLock)
  const after = await persistedFiles(f.root)
  const manifest = relative(f.root, f.manifest.path)
  assert.equal(JSON.parse(after[manifest]).record.revision, 3)
  const expected = { ...before, [manifest]: after[manifest] }
  for (const path of [f.stateLock, f.auditLock]) {
    const lock = relative(f.root, path)
    if (Object.hasOwn(after, lock)) expected[lock] = after[lock]
  }
  assert.deepEqual(after, expected)
  await assert.rejects(f.execute(second), /fixture-admission-stopped/)
  const retry = await observeWrites(async () => assert.rejects(f.activate(), { code: 'locked' }))
  assertNoDataWrites(retry)
  assert.deepEqual(await persistedFiles(f.root), after)
  assert.equal(f.handlerCalls(), 1)
})

test('T0 withholds success when durable readback cannot verify the inherited commitment', async (t) => {
  const f = await existingTask(t)
  f.host.stopAdmission()
  const held = (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.payload.phase === 'held')
  const original = await fs.readFile(held.path)
  let injected = false
  const checkpoint = async (stage) => {
    if (stage !== 'directory-synced') return
    await Promise.all([fs.access(f.stateLock), fs.access(f.auditLock)])
    // The fixture changes only the encoding. The new manifest and the held record still parse.
    await fs.writeFile(held.path, Buffer.concat([Buffer.from(' '), original]))
    injected = true
  }
  const writes = await observeWrites(async () => assert.rejects(f.activate({ checkpoint })))
  assert.equal(injected, true)
  assert.deepEqual(writes.replacements, [f.manifest.path])
  assert.equal(parseRevision3Manifest(JSON.parse(await fs.readFile(f.manifest.path)), f.taskId).storeGeneration, f.generation)
  await assert.rejects(f.execute(second), /fixture-admission-stopped/)
  assert.equal(f.handlerCalls(), 1)
})

test('repeat T0 verifies the original cut after newer protected events and a marked hold', async (t) => {
  const f = await existingTask(t, { firstUnknown: true })
  f.host.stopAdmission()
  const cut = await readR2CutoverPreflight(f.root, f.taskId)
  assert.equal(await f.activate(), f.generation)
  const manifestBytes = await fs.readFile(f.manifest.path)
  const store = await openProtectedTaskStore(f.root, cut.projectId)
  const accounting = await readProtectedAccounting(store, createTaskCutoverVerifier(f.taskId))
  assert.deepEqual(accounting.totals, cut.totals)
  assert.deepEqual(accounting.totals, { cap: 10, held: 4, settled: 0, remaining: 6 })

  // A separate fixture owns the new-runtime writer and all its continuations.
  const successor = syntheticHost()
  const writer = await createProtectedActionGateway(f.settings, () => ({
    historicalManifest: { ...cut.sourceManifest.record, digestVersion: cut.sourceManifest.digestVersion },
    inheritedHeld: new Set([operationId(first.operationKey)]), inheritedJournalLength: cut.auditPrefix.eventCount,
  }))
  assert.equal((await successor.submit(() => writer.execute(second))).decision, 'UNKNOWN')
  successor.stopAdmission()
  const marked = (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === operationId(second.operationKey))
  assert.partialDeepStrictEqual(marked.envelope.record.payload, { phase: 'held', auditCapacityPlan: { policy: cut.policyVersion } })
  const journal = join(await projectDirectory(f.root, 'audit'), 'events.jsonl')
  assert.ok((await fs.stat(journal)).size > cut.auditPrefix.byteLength)
  const before = await persistedFiles(f.root)
  const repeat = await observeWrites(async () => {
    assert.equal(await activateExistingR2TaskStore(f.root, f.taskId, successor.runInMaintenance), f.generation)
  })
  assertNoDataWrites(repeat)
  assert.deepEqual(await fs.readFile(f.manifest.path), manifestBytes)
  assert.deepEqual(await persistedFiles(f.root), before)
  assert.equal(f.handlerCalls(), 2)
})

test('T0 records the R2 legacy locale and repeats using the installed locale', async (t) => {
  const root = await workspace(t)
  const taskId = config(root).task.id
  const { files, locale } = JSON.parse(await fs.readFile(new URL('fixtures/v0.1.0-sv-SE.json', import.meta.url), 'utf8'))
  for (const [name, data] of Object.entries(files)) {
    const path = join(root, name)
    await fs.mkdir(dirname(path), { recursive: true, mode: 0o700 })
    await fs.writeFile(path, data, { mode: 0o600 })
  }
  const host = syntheticHost()
  host.stopAdmission()
  const generation = await promoteTaskStore(root, taskId, locale)
  const manifest = (await records(root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === taskManifestId)
  const activate = (options) => activateExistingR2TaskStore(root, taskId, host.runInMaintenance, options)
  const before = await persistedFiles(root)
  assertNoDataWrites(await observeWrites(async () => assert.rejects(activate(), { code: 'legacy-digest-locale-required' })))
  assert.deepEqual(await persistedFiles(root), before)
  assert.equal(await activate({ legacyDigestLocale: locale }), generation)
  const installed = parseRevision3Manifest(JSON.parse(await fs.readFile(manifest.path)), taskId)
  assert.equal(installed.legacyDigestLocale, locale)
  assert.equal(JSON.stringify(installed.sourceManifest), JSON.stringify(manifest.envelope))
  const store = await openProtectedTaskStore(root, manifest.envelope.record.projectId, { legacyDigestLocale: locale })
  const accounting = await readProtectedAccounting(store, createTaskCutoverVerifier(taskId), first.operationKey)
  assert.deepEqual(accounting.totals, { cap: 10, held: 0, settled: 4, remaining: 6 })
  assert.equal(accounting.selected.result.status, 'confirmed-success')
  assert.equal(accounting.outstandingBytes, 0)
  const after = await persistedFiles(root)
  assertNoDataWrites(await observeWrites(async () => assert.equal(await activate(), generation)))
  assert.deepEqual(await persistedFiles(root), after)
})
