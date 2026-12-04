import assert from 'node:assert/strict'
import { mkdir, readFile, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { classifyAuditSlots } from '../dist/internal/audit-slot-classifier.js'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import { encodeExecutionAuditLine } from '../dist/internal/execution-audit.js'
import { promoteTaskStore, readInheritedTerminalBalance } from '../dist/internal/store-promotion.js'
import { transitionRun } from '../dist/internal/task-run.js'
import { config, first, records, second, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { auditPath, decisionRows, journal, openHistory, openKernel, promotedAmbiguous, startNative } from './reconciliation-decision-fixture.mjs'

const settledFour = { cap: 10, settled: 4, held: 0, remaining: 6 }
const releasedFour = { cap: 10, settled: 0, held: 0, remaining: 10 }
const heldFour = { cap: 10, settled: 0, held: 4, remaining: 6 }

async function checkBalance(f, expected) {
  // Released inspect may take a writer when it verifies a decision. Sample that reference separately.
  const { cap, settled, held, remaining } = await f.gateway.inspect(first.operationKey)
  const r2 = { cap, settled, held, remaining }
  assert.deepEqual(r2, expected)
  await assertReadOnly(f, async () => {
    assert.deepEqual(await readInheritedTerminalBalance(f.root, config(f.root).task.id), r2)
  })
}

async function checkRefusal(f) {
  await assertReadOnly(f, async () => {
    await assert.rejects(readInheritedTerminalBalance(f.root, config(f.root).task.id))
  })
}

test('the released v0.1.0 terminal history retains its R2 balance with the original explicit locale', async (t) => {
  const fixture = JSON.parse(await readFile(new URL('fixtures/v0.1.0-sv-SE.json', import.meta.url), 'utf8'))
  const root = await workspace(t)
  for (const [name, content] of Object.entries(fixture.files)) {
    const path = join(root, name)
    await mkdir(dirname(path), { recursive: true, mode: 0o700 })
    await writeFile(path, content, { mode: 0o600 })
  }
  const options = config(root)
  const legacyDigestLocale = fixture.locale
  assert.equal(legacyDigestLocale, 'sv-SE')
  await promoteTaskStore(root, options.task.id, legacyDigestLocale)
  let calls = 0
  options.tool.execute = async () => { calls++; throw new Error('unexpected historical execution') }
  const gateway = await createActionGateway({ ...options, legacyDigestLocale })
  const { cap, settled, held, remaining, reason } = await gateway.inspect(first.operationKey)
  assert.equal(reason, 'confirmed-success')
  const r2 = { cap, settled, held, remaining }
  assert.deepEqual(r2, settledFour)
  await assertReadOnly({ root, handlerCalls: () => calls }, async () => {
    assert.deepEqual(await readInheritedTerminalBalance(root, options.task.id, { legacyDigestLocale }), r2)
    await assert.rejects(readInheritedTerminalBalance(root, options.task.id), { code: 'legacy-digest-locale-required' })
    await assert.rejects(readInheritedTerminalBalance(root, options.task.id, { legacyDigestLocale: 'en-US' }))
  })
})

async function nativeHistory(t, firstResult = 'executed') {
  const root = await workspace(t)
  const options = config(root)
  let calls = 0
  options.tool.execute = async ({ batch }) => {
    calls++
    return batch === first.input.batch ? { outcome: firstResult, evidenceId: 'original-evidence' } : { outcome: 'unknown' }
  }
  const gateway = await createActionGateway(options)
  await gateway.execute(first)
  const storeGeneration = await promoteTaskStore(root, options.task.id)
  return { root, gateway: await createActionGateway(options), storeGeneration, handlerCalls: () => calls }
}

// Recompute every chain link after changing the fixture so rejection must examine the historical evidence.
async function writeEvents(root, events) {
  let previous = null
  const lines = events.map((event, index) => {
    const { line, envelope } = encodeExecutionAuditLine(event, index + 1, previous)
    previous = envelope.chainHash
    return line
  })
  await writeFile(await auditPath(root), lines.join(''))
}

test('inherited native settlement survives a later UNKNOWN on the same Run and neither hold gains a reservation', async (t) => {
  const f = await nativeHistory(t)
  await checkBalance(f, settledFour)
  assert.equal((await f.gateway.execute({ ...second, runId: first.runId })).decision, 'UNKNOWN')
  await checkBalance(f, { cap: 10, settled: 4, held: 3, remaining: 3 })
  const { state, projectId } = await openHistory(f.root)
  const holds = (await records(f.root, 'action-allowance')).map(({ envelope }) => envelope.record)
    .filter(({ payload }) => payload.phase === 'held')
  assert.equal(holds.length, 2)
  assert.ok(holds.every(({ payload }) => !Object.hasOwn(payload, 'auditCapacityPlan')))
  const inheritedJournalLength = (await journal(f.root)).length
  const bytes = await readFile(await auditPath(f.root))
  await assertReadOnly(f, async () => {
    const classified = await classifyAuditSlots({ state, projectId, journal: bytes, storeGeneration: f.storeGeneration,
      inheritedHeld: new Set(holds.map(({ id }) => id)), inheritedJournalLength })
    assert.equal(classified.operations.size, 0)
    assert.equal(classified.outstandingBytes, 0)
  })
})

test('a native no-effect releases the inherited allowance and a private terminal-no-retry keeps it held', async (t) => {
  const released = await nativeHistory(t, 'no-effect')
  await checkBalance(released, releasedFour)

  const root = await workspace(t)
  const continuation = Promise.withResolvers()
  const f = await startNative(root, Promise.withResolvers(), continuation)
  continuation.resolve({ status: 'confirmed-failure', effect: 'terminal-no-retry', evidenceRef: { id: 'private-result', revision: 2 } })
  assert.equal((await f.native.execute(f.proposalId)).status, 'failed')
  const [attempt] = await records(root, 'gateway-attempts')
  assert.equal(attempt.envelope.record.revision, 4)
  assert.equal(attempt.envelope.record.payload.phase, 'closed')
  await checkBalance({ ...f, root, handlerCalls: f.invocations }, heldFour)
})

test('a closed native attempt requires one matching result, ordered preparation and the original Run', async (t) => {
  const f = await nativeHistory(t)
  const events = (await journal(f.root)).map(({ event }) => event)
  const result = events.at(-1)
  assert.equal(result.observationCode, 'confirmed-success')
  const other = { ...result, id: 'other-observation', subjectRef: { kind: 'run', id: result.runId, revision: 1 } }
  await writeEvents(f.root, [...events, other])
  await checkBalance(f, settledFour)

  const prefix = events.slice(0, -1)
  const wrongSubject = { ...result.subjectRef, id: 'operation-' + digest('another-proposal') }
  const unknown = { ...result, observationCode: 'execution-unknown',
    id: 'event-' + digest([result.subjectRef.id, 1, result.type, 'execution-unknown']) }
  for (const [name, changed] of [
    ['missing result', prefix],
    ['mismatched result actor', [...prefix, { ...result, actorId: 'another-actor' }]],
    ['mismatched Run', [...prefix, { ...result, runId: 'run-' + digest('another-run') }]],
    ['missing authority', [...prefix.slice(0, -1), result]],
    ['another variant with a foreign subject and the original derived ID', [...events, { ...unknown, subjectRef: wrongSubject }]],
    ['another result claiming the original proposal under a different ID', [...events, { ...unknown, id: 'other-result' }]],
  ]) {
    await t.test(name, async () => {
      await writeEvents(f.root, changed)
      await checkRefusal(f)
    })
  }
})

test('a later block for the closed attempt contradicts native closure while an unclosed catch remains held', async (t) => {
  const f = await nativeHistory(t)
  const [task] = await records(f.root, 'tasks')
  const [runRow] = await records(f.root, 'runs')
  const [attempt] = await records(f.root, 'gateway-attempts')
  const { binding } = attempt.envelope.record.payload
  const run = runRow.envelope.record.payload
  const blockId = 'block-' + digest(binding)
  for (const [id, actionRef] of [
    [blockId, { id: 'operation-' + digest('another-proposal'), revision: 1 }],
    ['another-block', binding.proposalRef],
    [blockId, binding.proposalRef],
  ]) {
    const blocked = transitionRun(task.envelope.record.payload, run, {
      id, type: 'block', projectId: run.projectId, taskId: run.taskId, runId: run.id,
      expectedRevision: run.revision, occurredAt: run.updatedAt, actionRef,
    })
    assert.equal(blocked.status, 'applied')
    await replaceFixtureRecord(runRow, { revision: blocked.run.revision, payload: blocked.run })
    await checkRefusal(f)
  }
  await replaceFixtureRecord(attempt, { revision: 3, payload: { ...attempt.envelope.record.payload, phase: 'reserved' } })
  await checkBalance(f, heldFour)
})

for (const outcome of ['confirmed-effect', 'confirmed-no-effect']) {
  test('only the applied inherited decision and its historical journal evidence project ' + outcome, async (t) => {
    const fixture = await promotedAmbiguous(t, outcome)
    const f = { ...fixture, handlerCalls: () => fixture.calls.handler }
    const native = (await journal(f.root)).map(({ event }) => event)
    assert.equal(native.at(-1).observationCode, 'execution-unknown')
    await checkBalance(f, heldFour)

    let samples = 0
    const interrupted = await openKernel(f.root, { now: () => {
      if (++samples === 2) throw new Error('clock unavailable')
      return f.qualification.qualifiedAt
    } })
    await assert.rejects(interrupted.adjudicator.apply(interrupted.issuer.issue(f.qualification)), { code: 'invalid-clock' })
    assert.equal((await decisionRows(f.root))[0].envelope.record.revision, 1)
    const qualified = (await journal(f.root)).map(({ event }) => event)
    assert.equal(qualified.at(-1).type, 'reconciliation-decision-qualified')
    await checkBalance(f, heldFour)
    await writeEvents(f.root, native)
    await checkBalance(f, heldFour)
    await writeEvents(f.root, qualified)

    const kernel = await openKernel(f.root)
    const applied = await kernel.adjudicator.apply(kernel.issuer.issue(f.qualification))
    assert.equal(applied.revision, 2)
    const expected = outcome === 'confirmed-effect' ? settledFour : releasedFour
    await checkBalance(f, expected)
    const [task] = await records(f.root, 'tasks')
    const [runRow] = await records(f.root, 'runs')
    const run = runRow.envelope.record.payload
    const extension = transitionRun(task.envelope.record.payload, run, {
      id: 'later-run-resolution', type: 'reconcile', projectId: run.projectId, taskId: run.taskId, runId: run.id,
      expectedRevision: run.revision, blockedRevision: run.revision, occurredAt: run.updatedAt,
      actionRef: run.pendingActionRef, resolution: 'resolved', resolutionRef: { id: 'separate-resolution', revision: 1 },
    })
    assert.equal(extension.status, 'applied')
    await replaceFixtureRecord(runRow, { revision: extension.run.revision, payload: extension.run })
    await checkBalance(f, expected)
    await writeEvents(f.root, native)
    await checkRefusal(f)
    await writeEvents(f.root, [...native.slice(0, -1), qualified.at(-1), native.at(-1)])
    await checkRefusal(f)
  })
}
