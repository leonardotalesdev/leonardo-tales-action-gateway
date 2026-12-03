import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import fs from 'node:fs/promises'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { promoteTaskStore, readInheritedHeldCommitment } from '../dist/internal/store-promotion.js'
import { config, first, second, third, records, workspace } from './fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { decisionRows, makeQualification, openKernel, readSubject } from './reconciliation-decision-fixture.mjs'

const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex')

// The caller supplies the expected physical members in specification order.
// Hash the exact bytes read by the fixture, independent of the product's encoder and selector.
async function expectedCommitment(f, rows) {
  const taskHash = sha256(JSON.stringify(f.taskId))
  const pairs = await Promise.all(rows.map(async ({ path, envelope }) =>
    [envelope.record.id, sha256(await fs.readFile(path))]))
  const frame = ['action-gateway/l1/inherited-held/v1', 'project-action-' + taskHash, 'task-action-' + taskHash,
    f.generation, 'audit-capacity/v1', pairs.length, pairs]
  return { count: pairs.length, sha256: sha256(Buffer.from(JSON.stringify(frame), 'utf8')) }
}

async function setup(t, promote = true) {
  const root = await workspace(t)
  const options = config(root)
  const pending = new Set([first.operationKey, second.operationKey])
  let handlerCalls = 0
  options.review = async ({ operationKey }) => pending.has(operationKey) ? 'PENDING' : 'APPROVED'
  options.tool.execute = async (input) => {
    handlerCalls++
    if (input.batch === first.input.batch) return { outcome: 'executed', evidenceId: 'terminal-effect' }
    return { outcome: 'unknown' }
  }
  const gateway = await createActionGateway(options)
  assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
  assert.equal((await gateway.execute(second)).decision, 'APPROVAL_REQUIRED')
  const taskId = options.task.id
  const generation = promote ? await promoteTaskStore(root, taskId) : null
  return {
    root, taskId, generation, gateway: promote ? await createActionGateway(options) : gateway, pending, handlerCalls: () => handlerCalls,
    read: (expected) => readInheritedHeldCommitment(root, taskId, { expected }),
    async row(intent) {
      const rows = await records(root, 'action-allowance')
      const row = rows.find(({ envelope }) => envelope.record.payload.key === intent.operationKey)
      assert.ok(row)
      return row
    },
  }
}

test('R2 commitment covers terminal and unresolved physical holds in ASCII ID order', async (t) => {
  const f = await setup(t)
  const empty = await expectedCommitment(f, [])
  await assertReadOnly(f, async () => assert.deepEqual(await f.read(), empty))

  f.pending.delete(first.operationKey)
  assert.partialDeepStrictEqual(await f.gateway.execute(first), { decision: 'EXECUTED', settled: 4, held: 0 })
  const terminal = await f.row(first)
  assert.equal(terminal.envelope.record.payload.phase, 'held')
  const pending = await f.row(second)
  assert.equal(pending.envelope.record.payload.phase, 'pending')
  const one = await expectedCommitment(f, [terminal])
  const wrongMember = await expectedCommitment(f, [pending])
  await assertReadOnly(f, async () => {
    assert.deepEqual(await f.read(), one)
    assert.deepEqual(await f.read(one), one)
    await assert.rejects(f.read(wrongMember), { code: 'corrupt-record' })
    await assert.rejects(f.read({ ...one, count: 0 }), { code: 'corrupt-record' })
  })

  f.pending.delete(second.operationKey)
  assert.partialDeepStrictEqual(await f.gateway.execute(second), { decision: 'UNKNOWN', held: 3, settled: 4 })
  assert.equal((await f.gateway.execute(third)).reason, 'task_limit')
  assert.equal((await f.row(third)).envelope.record.payload.phase, 'blocked')
  const unresolved = await f.row(second)
  assert.equal(unresolved.envelope.record.payload.phase, 'held')
  // These persisted filenames and the creation order both run counter to the required ID order.
  assert.ok(terminal.path < unresolved.path)
  assert.ok(unresolved.envelope.record.id < terminal.envelope.record.id)
  const two = await expectedCommitment(f, [unresolved, terminal])
  await assertReadOnly(f, async () => {
    await assert.rejects(f.read(one), { code: 'corrupt-record' })
    assert.deepEqual(await f.read(two), two)
  })

  const subject = await readSubject(f.root, second.operationKey)
  const qualification = makeQualification(subject, f.generation, 'confirmed-no-effect')
  const kernel = await openKernel(f.root)
  await kernel.adjudicator.apply(kernel.issuer.issue(qualification))
  const decisions = await decisionRows(f.root)
  assert.equal(decisions.length, 1)
  assert.equal(decisions[0].envelope.record.payload.phase, 'applied')
  assert.partialDeepStrictEqual(await f.gateway.inspect(second.operationKey), { reason: 'reconciled-no-effect', held: 0, settled: 4 })
  await assertReadOnly(f, async () => assert.deepEqual(await f.read(two), two))
})

test('a held envelope with identical JSON and checksum but different bytes refuses the saved commitment', async (t) => {
  const f = await setup(t)
  f.pending.delete(first.operationKey)
  assert.equal((await f.gateway.execute(first)).decision, 'EXECUTED')
  const row = await f.row(first)
  const saved = Object.freeze(await expectedCommitment(f, [row]))
  await assertReadOnly(f, async () => assert.deepEqual(await f.read(saved), saved))

  const raw = await fs.readFile(row.path)
  const padded = Buffer.concat([Buffer.from(' '), raw])
  assert.deepEqual(JSON.parse(padded.toString('utf8')), JSON.parse(raw.toString('utf8')))
  await fs.writeFile(row.path, padded)
  const changed = await expectedCommitment(f, [row])
  assert.equal(changed.count, saved.count)
  assert.notEqual(changed.sha256, saved.sha256)
  await assertReadOnly(f, async () => {
    await assert.rejects(f.read(saved), { code: 'corrupt-record' })
    assert.deepEqual(await f.read(), changed)
  })
})

test('a checksummed held row with the wrong execution binding cannot produce an R2 commitment', async (t) => {
  const f = await setup(t)
  f.pending.delete(second.operationKey)
  assert.equal((await f.gateway.execute(second)).decision, 'UNKNOWN')
  const row = await f.row(second)
  const { payload } = row.envelope.record
  await replaceFixtureRecord(row, { payload: { ...payload,
    binding: { ...payload.binding, executionIdentity: '0'.repeat(64) } } })
  await assertReadOnly(f, async () => assert.rejects(f.read(), /invalid-promotion-history/))
})

test('an UNKNOWN hold with a persisted attempt and missing execution cannot produce a commitment', async (t) => {
  const f = await setup(t)
  f.pending.delete(second.operationKey)
  assert.equal((await f.gateway.execute(second)).decision, 'UNKNOWN')
  const saved = await expectedCommitment(f, [await f.row(second)])
  await assertReadOnly(f, async () => assert.deepEqual(await f.read(saved), saved))
  const [execution] = await records(f.root, 'execution')
  const [attempt] = await records(f.root, 'gateway-attempts')
  assert.equal(attempt.envelope.record.id, execution.envelope.record.id)
  await fs.unlink(execution.path)
  await assertReadOnly(f, async () => assert.rejects(f.read(), { code: 'corrupt-record' }))
})

test('an unpromoted R1 store refuses the commitment without business writes or execution', async (t) => {
  const f = await setup(t, false)
  const manifest = (await records(f.root, 'action-allowance')).find(({ envelope }) => envelope.record.id === 'task-allowance')
  assert.equal(manifest.envelope.record.revision, 1)
  await assertReadOnly(f, async () => assert.rejects(f.read(), { code: 'invalid-record' }))
})
