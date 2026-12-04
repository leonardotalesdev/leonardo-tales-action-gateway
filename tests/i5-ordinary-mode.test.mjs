import assert from 'node:assert/strict'
import { constants } from 'node:fs'
import fs, { mkdir, readFile, readdir, writeFile } from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { operationId } from '../dist/internal/action-allowance.js'
import { actionAllowanceKind, taskManifestId } from '../dist/internal/local-store.js'
import { activateExistingR2TaskStore, promoteTaskStore } from '../dist/internal/store-promotion.js'
import { config, first, persistedFiles, projectDirectory, records, second, third, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { journal } from './reconciliation-decision-fixture.mjs'

async function host(t, review = async () => 'APPROVED') {
  const root = await workspace(t)
  const options = config(root)
  const calls = { measure: 0, review: 0, handler: 0 }
  const execute = options.tool.execute
  options.tool.amount = (input) => { calls.measure++; return input.rows }
  options.review = (request) => { calls.review++; return review(request) }
  options.tool.execute = (input, signal) => { calls.handler++; return execute(input, signal) }
  return { root, taskId: options.task.id, calls, open: (extra) => createActionGateway({ ...options, ...extra }),
    handlerCalls: () => calls.handler }
}

async function manifest(f) {
  return (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === taskManifestId)
}

async function writerLocks(f) {
  return Promise.all(['state', 'audit'].map(async (area) => join(await projectDirectory(f.root, area), '.writer.lock')))
}

async function withoutBusinessWork(f, exercise, locks = []) {
  const before = { ...f.calls }
  await assertReadOnly(f, exercise, locks)
  assert.deepEqual(f.calls, before)
}

// Only this fixture opens handles. They are idle while its maintenance callback runs.
function activate(f, options) {
  return activateExistingR2TaskStore(f.root, f.taskId, (work) => work(), options)
}

async function changeGeneration(f) {
  const row = await manifest(f)
  const { storeGeneration } = row.envelope.record.payload
  const replacement = storeGeneration === '12'.repeat(32) ? '34'.repeat(32) : '12'.repeat(32)
  await replaceFixtureRecord(row, { payload: { ...row.envelope.record.payload, storeGeneration: replacement } })
}

test('public requireL1 refuses an absent Task store and R1/R2 before initialization or business work', async (t) => {
  const f = await host(t)
  const refused = () => assert.rejects(f.open({ requireL1: true }), { code: 'l1-activation-required' })

  await withoutBusinessWork(f, refused)
  assert.deepEqual(await readdir(f.root), [])
  const r1 = await f.open()
  assert.equal((await r1.execute(first)).decision, 'EXECUTED')
  assert.equal((await manifest(f)).envelope.record.revision, 1)
  await withoutBusinessWork(f, refused)
  await promoteTaskStore(f.root, f.taskId)
  assert.equal((await manifest(f)).envelope.record.revision, 2)
  await withoutBusinessWork(f, refused)

  const r2 = await f.open()
  assert.partialDeepStrictEqual(await r2.inspect(first.operationKey), { decision: 'EXECUTED', settled: 4, held: 0, remaining: 6 })
  assert.partialDeepStrictEqual(await r2.execute(second), { decision: 'EXECUTED', settled: 7, held: 0, remaining: 3 })
  const operations = (await records(f.root, actionAllowanceKind)).map(({ envelope }) => envelope.record)
    .filter(({ id }) => [operationId(first.operationKey), operationId(second.operationKey)].includes(id))
  assert.equal(operations.length, 2)
  assert.ok(operations.every(({ payload }) => payload.phase === 'held' && !Object.hasOwn(payload, 'auditCapacityPlan')))
  assert.deepEqual(f.calls, { measure: 2, review: 2, handler: 2 })
})

test('a Gateway opened before initialization refuses R2 and R3 even after binding to R1', async (t) => {
  const f = await host(t)
  const bound = await f.open()
  const firstUseOnR2 = await f.open()
  const firstUseOnR3 = await f.open()
  const initializer = await f.open()
  const receipt = await initializer.execute(first)
  assert.deepEqual(await bound.inspect(first.operationKey), receipt)
  const locks = await writerLocks(f)

  async function assertStale(gateways) {
    await withoutBusinessWork(f, async () => {
      for (const gateway of gateways) {
        await assert.rejects(gateway.inspect(first.operationKey), { code: 'stale-revision' })
        await assert.rejects(gateway.execute(second), { code: 'stale-revision' })
      }
    }, locks)
  }

  const generation = await promoteTaskStore(f.root, f.taskId)
  await assertStale([bound, firstUseOnR2])
  assert.equal(await activate(f), generation)
  await assertStale([bound, firstUseOnR3])
})

test('a Gateway opened before initialization rejects a different R1 configuration or Task', async (t) => {
  const f = await host(t)
  const differentApprover = await f.open({ approverId: 'another-operator' })
  const sameTask = await f.open()
  const initializer = await f.open()
  assert.equal((await initializer.execute(first)).decision, 'EXECUTED')
  const locks = await writerLocks(f)
  await withoutBusinessWork(f, async () => {
    await assert.rejects(differentApprover.execute(second), /task-configuration-conflict/)
    await assert.rejects(differentApprover.inspect(first.operationKey), /task-configuration-conflict/)
  }, locks)

  const row = await manifest(f)
  const payload = row.envelope.record.payload
  await replaceFixtureRecord(row, { payload: { ...payload, task: { ...payload.task, id: 'another-task' } } })
  await withoutBusinessWork(f, async () => {
    await assert.rejects(sameTask.execute(second), /invalid-store-manifest/)
    await assert.rejects(sameTask.inspect(first.operationKey), /invalid-store-manifest/)
  }, locks)
})

test('a valid R1 manifest cannot bind a Gateway to inconsistent Run history', async (t) => {
  const f = await host(t)
  const peer = await f.open()
  const initializer = await f.open()
  assert.equal((await initializer.execute(first)).decision, 'EXECUTED')
  const [run] = await records(f.root, 'runs')
  // The envelope checksum remains valid, but its revision disagrees with the recorded Run.
  await replaceFixtureRecord(run, { revision: run.envelope.record.revision + 1 })
  await withoutBusinessWork(f, async () => {
    await assert.rejects(peer.execute(second), /invalid-promotion-history|corrupt-record/)
    await assert.rejects(peer.inspect(first.operationKey), /invalid-promotion-history|corrupt-record/)
  }, await writerLocks(f))
})

test('the public R3 gateway reads inherited balances and keeps an unapproved request pending', async (t) => {
  const f = await host(t, async ({ operationKey }) => operationKey === second.operationKey ? 'PENDING' : 'APPROVED')
  const legacy = await f.open()
  const inherited = await legacy.execute(first)
  assert.partialDeepStrictEqual(inherited, { decision: 'EXECUTED', settled: 4, held: 0, remaining: 6 })
  const generation = await promoteTaskStore(f.root, f.taskId)
  const idleR2 = await f.open()
  assert.equal(await activate(f), generation)
  const locks = await writerLocks(f)
  await withoutBusinessWork(f, async () => {
    await assert.rejects(idleR2.inspect(first.operationKey), { code: 'stale-revision' })
    await assert.rejects(idleR2.execute(second), { code: 'stale-revision' })
  }, locks)

  const gateway = await f.open()
  const required = await f.open({ requireL1: true })
  await withoutBusinessWork(f, async () => {
    for (const current of [gateway, required]) assert.deepEqual(await current.inspect(first.operationKey), inherited)
  }, locks)
  const handlers = f.calls.handler
  const reviews = f.calls.review
  const effectsBefore = (await persistedFiles(f.root)).effects
  assert.partialDeepStrictEqual(await gateway.execute(second), { decision: 'APPROVAL_REQUIRED', settled: 4, held: 0, remaining: 6 })
  assert.equal(f.calls.review, reviews + 1)
  assert.equal(f.calls.handler, handlers)
  assert.deepEqual((await persistedFiles(f.root)).effects, effectsBefore)
  assert.equal((await required.inspect(second.operationKey)).decision, 'APPROVAL_REQUIRED')
  const pending = (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === operationId(second.operationKey))
  assert.equal(pending.envelope.record.payload.phase, 'pending')

  assert.partialDeepStrictEqual(await gateway.execute(third), { decision: 'EXECUTED', settled: 8, held: 0, remaining: 2 })
  const held = (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === operationId(third.operationKey))
  assert.equal(held.envelope.record.payload.auditCapacityPlan.policy, 'audit-capacity/v1')
})

test('a readable R3 with a different inherited commitment refuses public open and existing handles', async (t) => {
  const f = await host(t)
  const legacy = await f.open()
  await legacy.execute(first)
  await promoteTaskStore(f.root, f.taskId)
  await activate(f)
  const live = await f.open()
  const row = await manifest(f)
  const payload = row.envelope.record.payload
  await replaceFixtureRecord(row, { payload: { ...payload, inheritedHeld: { ...payload.inheritedHeld, sha256: '00'.repeat(32) } } })
  await withoutBusinessWork(f, async () => {
    await assert.rejects(f.open(), { code: 'corrupt-record' })
    await assert.rejects(f.open({ requireL1: true }), { code: 'corrupt-record' })
    await assert.rejects(live.inspect(first.operationKey), { code: 'corrupt-record' })
    await assert.rejects(live.execute(second), { code: 'corrupt-record' })
  }, await writerLocks(f))
})

test('a generation change during host review stops the continuation before decision capture or dispatch', async (t) => {
  let afterChange
  const f = await host(t, async ({ operationKey }) => {
    if (operationKey === second.operationKey) {
      // Fault injection between public preparation and capture. No activation or maintenance claim.
      await changeGeneration(f)
      afterChange = await persistedFiles(f.root)
    }
    return 'APPROVED'
  })
  const r1 = await f.open()
  assert.equal((await r1.execute(first)).decision, 'EXECUTED')
  await promoteTaskStore(f.root, f.taskId)
  const r2 = await f.open()
  await assert.rejects(r2.execute(second), { code: 'stale-revision' })
  assert.ok(afterChange)
  assert.deepEqual(await persistedFiles(f.root), afterChange)
  assert.deepEqual(f.calls, { measure: 2, review: 2, handler: 1 })

  await withoutBusinessWork(f, async () => {
    await assert.rejects(r2.inspect(first.operationKey), { code: 'stale-revision' })
    await assert.rejects(r2.execute(third), { code: 'stale-revision' })
  }, await writerLocks(f))
})

test('an open protected gateway refuses a different verified generation with the same installed mode', async (t) => {
  async function installed() {
    const f = await host(t)
    const gateway = await f.open()
    const success = await gateway.execute(first)
    const generation = await promoteTaskStore(f.root, f.taskId)
    await activate(f)
    return { f, success, generation, manifest: await manifest(f) }
  }
  const original = await installed()
  const replacement = await installed()
  assert.notEqual(original.generation, replacement.generation)
  const { f } = original
  const idle = await f.open()
  // Both synthetic Tasks have identical native history. Install the other verified cut for that history.
  await replaceFixtureRecord(original.manifest, { payload: replacement.manifest.envelope.record.payload })
  const reopened = await f.open()
  await withoutBusinessWork(f, async () => {
    assert.deepEqual(await reopened.inspect(first.operationKey), original.success)
    await assert.rejects(idle.inspect(first.operationKey), { code: 'stale-revision' })
    await assert.rejects(idle.execute(second), { code: 'stale-revision' })
  }, await writerLocks(f))
})

test('an R2 generation change after authority is recorded stops adapter entry and preserves the existing hold', async (t) => {
  const f = await host(t)
  const legacy = await f.open()
  await legacy.execute(first)
  await promoteTaskStore(f.root, f.taskId)
  const idle = await f.open()
  const [stateLock] = await writerLocks(f)
  let afterChange
  const unlink = fs.unlink
  fs.unlink = async (path) => {
    await unlink(path)
    if (path !== stateLock || afterChange) return
    const last = (await journal(f.root)).at(-1)?.event
    if (last?.observationCode !== 'ephemeral-permit-created' || last.subjectRef.id !== operationId(second.operationKey)) return
    // The authority exists and its writer has released S. The adapter has not yet been entered.
    assert.equal(f.calls.handler, 1)
    await changeGeneration(f)
    afterChange = await persistedFiles(f.root)
  }
  syncBuiltinESMExports()
  try {
    await assert.rejects(idle.execute(second), { code: 'stale-revision' })
  } finally {
    fs.unlink = unlink
    syncBuiltinESMExports()
  }
  assert.ok(afterChange)
  assert.equal(f.calls.handler, 1)
  assert.deepEqual(await persistedFiles(f.root), afterChange)
  const reopened = await f.open()
  assert.partialDeepStrictEqual(await reopened.inspect(second.operationKey),
    { decision: 'UNKNOWN', settled: 4, held: 3, remaining: 3 })
})

test('public R3 inspect uses the legacy digest locale preserved in the installed manifest', async (t) => {
  const f = await host(t)
  const { files, locale } = JSON.parse(await readFile(new URL('fixtures/v0.1.0-sv-SE.json', import.meta.url), 'utf8'))
  for (const [name, content] of Object.entries(files)) {
    const path = join(f.root, name)
    await mkdir(dirname(path), { recursive: true, mode: 0o700 })
    await writeFile(path, content, { mode: 0o600 })
  }
  await promoteTaskStore(f.root, f.taskId, locale)
  await activate(f, { legacyDigestLocale: locale })
  assert.equal((await manifest(f)).envelope.record.payload.legacyDigestLocale, 'sv-SE')
  await withoutBusinessWork(f, async () => {
    const protectedGateway = await f.open()
    assert.partialDeepStrictEqual(await protectedGateway.inspect(first.operationKey),
      { decision: 'EXECUTED', reason: 'confirmed-success', settled: 4, held: 0, remaining: 6 })
  }, await writerLocks(f))
})

test('activation between the public entry check and its state writer refuses the stale R2 operation', async (t) => {
  const f = await host(t)
  const initial = await f.open()
  const success = await initial.execute(first)
  const generation = await promoteTaskStore(f.root, f.taskId)
  const row = await manifest(f)
  const r2Bytes = await readFile(row.path)
  assert.equal(await activate(f), generation)
  const r3Bytes = await readFile(row.path)
  const activated = await persistedFiles(f.root)

  // Replay only the manifest replacement at the writer boundary in this isolated fixture.
  await writeFile(row.path, r2Bytes)
  const idle = await f.open()
  const locks = await writerLocks(f)
  const before = { ...f.calls }
  let installed = false
  const writes = []
  const open = fs.open
  fs.open = async (path, flags, ...rest) => {
    const writing = typeof flags === 'string' ? /[aw+]/.test(flags)
      : flags & (constants.O_CREAT | constants.O_WRONLY | constants.O_RDWR | constants.O_TRUNC)
    if (writing) {
      writes.push(path)
      if (!installed && path === locks[0]) {
        installed = true
        await writeFile(row.path, r3Bytes)
      }
    }
    return open(path, flags, ...rest)
  }
  syncBuiltinESMExports()
  try {
    await assert.rejects(idle.execute(second), { code: 'stale-revision' })
  } finally {
    fs.open = open
    syncBuiltinESMExports()
  }
  assert.equal(installed, true)
  assert.deepEqual(writes, locks)
  assert.deepEqual(f.calls, before)
  assert.deepEqual(await persistedFiles(f.root), activated)
  const reopened = await f.open()
  assert.deepEqual(await reopened.inspect(first.operationKey), success)
})
