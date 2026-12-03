import assert from 'node:assert/strict'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { promoteTaskStore, readAuditPrefixCommitment, readInheritedHeldCommitment,
  readInheritedTerminalBalance, readR2CutoverPreflight } from '../dist/internal/store-promotion.js'
import { config, first, persistedFiles, records, second, third, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { auditPath } from './reconciliation-decision-fixture.mjs'

async function mixedHistory(t) {
  const root = await workspace(t)
  const options = config(root)
  let calls = 0
  options.review = async ({ operationKey }) => operationKey === third.operationKey ? 'PENDING' : 'APPROVED'
  options.tool.execute = async ({ batch }) => {
    calls++
    return batch === first.input.batch ? { outcome: 'executed', evidenceId: 'completed-batch' } : { outcome: 'unknown' }
  }
  const gateway = await createActionGateway(options)
  assert.equal((await gateway.execute(first)).decision, 'EXECUTED')
  assert.equal((await gateway.execute(second)).decision, 'UNKNOWN')
  const originalTaskId = options.task.id
  const storeGeneration = await promoteTaskStore(root, originalTaskId)
  const shorter = await readAuditPrefixCommitment(root, originalTaskId)
  const reopened = await createActionGateway(options)
  assert.equal((await reopened.execute(third)).decision, 'APPROVAL_REQUIRED')
  assert.equal(calls, 2)

  const expected = {
    inheritedHeld: await readInheritedHeldCommitment(root, originalTaskId),
    auditPrefix: await readAuditPrefixCommitment(root, originalTaskId),
  }
  const totals = await readInheritedTerminalBalance(root, originalTaskId)
  assert.equal(expected.inheritedHeld.count, 2)
  assert.equal(expected.auditPrefix.eventCount, shorter.eventCount + 1)
  assert.deepEqual(totals, { cap: 10, settled: 4, held: 3, remaining: 3 })
  assert.partialDeepStrictEqual(await reopened.inspect(first.operationKey), totals)
  return { root, originalTaskId, storeGeneration, expected, shorter, totals, handlerCalls: () => calls,
    read: (expected) => readR2CutoverPreflight(root, originalTaskId, { expected }) }
}

test('one physical R2 scan binds the source, both commitments and the released terminal balance', async (t) => {
  const f = await mixedHistory(t)
  const allowance = await records(f.root, 'action-allowance')
  const manifest = allowance.find(({ envelope }) => envelope.record.id === 'task-allowance')
  assert.equal(manifest.envelope.record.revision, 2)
  // A valid source envelope can have a different key order from the encoder's default.
  const source = Object.fromEntries(Object.entries(manifest.envelope).reverse())
  await fs.writeFile(manifest.path, JSON.stringify(source) + '\n')
  const files = Object.keys(await persistedFiles(f.root)).map((name) => join(f.root, name)).sort()
  assert.ok(files.includes(manifest.path) && files.includes(await auditPath(f.root)))
  await assertReadOnly(f, async () => {
    const opens = []
    const original = fs.open
    fs.open = async (path, ...args) => {
      opens.push(path)
      return original(path, ...args)
    }
    syncBuiltinESMExports()
    let data
    try {
      data = await f.read()
    } finally {
      fs.open = original
      syncBuiltinESMExports()
    }
    assert.deepEqual(opens.sort(), files)
    assert.equal(JSON.stringify(data.sourceManifest), JSON.stringify(source))
    assert.ok(Object.isFrozen(data.sourceManifest.record.payload.sourceManifest.record.payload.task))
    assert.equal(Object.hasOwn(data, 'legacyDigestLocale'), false)
    assert.equal(data.auditPrefix.eventCount, 15)
    assert.partialDeepStrictEqual(data, {
      ...taskStoreIdentity(f.originalTaskId), storeGeneration: f.storeGeneration, policyVersion: 'audit-capacity/v1',
      ...f.expected, totals: f.totals,
    })
    assert.match(data.fingerprint, /^[a-f0-9]{64}$/)
    assert.deepEqual(await f.read(f.expected), data)
  })
})

test('a changed raw held envelope alone refuses the saved cutover commitments', async (t) => {
  const f = await mixedHistory(t)
  const held = (await records(f.root, 'action-allowance')).find(({ envelope }) => envelope.record.payload.key === second.operationKey)
  assert.equal(held.envelope.record.payload.phase, 'held')
  const bytes = await fs.readFile(held.path)
  await fs.writeFile(held.path, Buffer.concat([Buffer.from(' '), bytes]))
  await assertReadOnly(f, async () => {
    const changed = await readInheritedHeldCommitment(f.root, f.originalTaskId)
    assert.equal(changed.count, f.expected.inheritedHeld.count)
    assert.notEqual(changed.sha256, f.expected.inheritedHeld.sha256)
    assert.deepEqual(await readAuditPrefixCommitment(f.root, f.originalTaskId), f.expected.auditPrefix)
    assert.deepEqual(await readInheritedTerminalBalance(f.root, f.originalTaskId), f.totals)
    await assert.rejects(f.read(f.expected), { code: 'corrupt-record' })
  })
})

test('cutover requires the complete current journal even when a shorter saved prefix still verifies', async (t) => {
  const f = await mixedHistory(t)
  await assertReadOnly(f, async () => {
    assert.deepEqual(await readAuditPrefixCommitment(f.root, f.originalTaskId, { expected: f.shorter }), f.shorter)
    await assert.rejects(f.read({ ...f.expected, auditPrefix: f.shorter }), { code: 'corrupt-record' })
    await assert.rejects(f.read({ ...f.expected, auditPrefix: { ...f.expected.auditPrefix, sha256: '0'.repeat(64) } }),
      { code: 'corrupt-record' })
  })
})

test('valid held and journal commitments cannot mask a missing original Run result witness', async (t) => {
  const f = await mixedHistory(t)
  const rows = await records(f.root, 'runs')
  const terminal = rows.find(({ envelope }) => envelope.record.payload.appliedEvents.at(-1).type === 'checkpoint')
  const run = terminal.envelope.record.payload
  const last = run.appliedEvents.at(-1)
  assert.match(last.id, /^result-/)
  // Run replay still succeeds; its last checkpoint no longer identifies the closed attempt.
  const appliedEvents = [...run.appliedEvents.slice(0, -1), { ...last, id: 'another-checkpoint' }]
  await replaceFixtureRecord(terminal, { payload: { ...run, appliedEvents } })
  await assertReadOnly(f, async () => {
    assert.deepEqual(await readInheritedHeldCommitment(f.root, f.originalTaskId), f.expected.inheritedHeld)
    assert.deepEqual(await readAuditPrefixCommitment(f.root, f.originalTaskId), f.expected.auditPrefix)
    await assert.rejects(readInheritedTerminalBalance(f.root, f.originalTaskId), { code: 'corrupt-record' })
    await assert.rejects(f.read(f.expected), { code: 'corrupt-record' })
  })
})

test('the preflight retains the original digest domain and explicit locale of a promoted legacy fixture', async (t) => {
  const root = await workspace(t)
  const { files, locale } = JSON.parse(await fs.readFile(new URL('fixtures/v0.1.0-sv-SE.json', import.meta.url), 'utf8'))
  for (const [name, content] of Object.entries(files)) {
    const path = join(root, name)
    await fs.mkdir(dirname(path), { recursive: true, mode: 0o700 })
    await fs.writeFile(path, content, { mode: 0o600 })
  }
  const options = config(root)
  let calls = 0
  options.tool.execute = async () => { calls++; throw new Error('unexpected legacy execution') }
  const generation = await promoteTaskStore(root, options.task.id, locale)
  const gateway = await createActionGateway({ ...options, legacyDigestLocale: locale })
  const { cap, settled, held, remaining } = await gateway.inspect(first.operationKey)
  const source = (await records(root, 'action-allowance')).find(({ envelope }) => envelope.record.id === 'task-allowance')
  await assertReadOnly({ root, handlerCalls: () => calls }, async () => {
    const data = await readR2CutoverPreflight(root, options.task.id, { legacyDigestLocale: locale })
    assert.equal(data.legacyDigestLocale, 'sv-SE')
    assert.equal(data.storeGeneration, generation)
    assert.equal(JSON.stringify(data.sourceManifest), JSON.stringify(source.envelope))
    assert.deepEqual(data.totals, { cap, settled, held, remaining })
    await assert.rejects(readR2CutoverPreflight(root, options.task.id), { code: 'legacy-digest-locale-required' })
  })
})
