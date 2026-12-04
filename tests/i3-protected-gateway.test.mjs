import assert from 'node:assert/strict'
import { AsyncLocalStorage } from 'node:async_hooks'
import fs from 'node:fs/promises'
import { lstat, readFile, unlink, writeFile } from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { join } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { createProtectedActionGateway } from '../dist/internal/action-gateway.js'
import { nativeRunId, operationId } from '../dist/internal/action-allowance.js'
import { auditCapacityPolicy, completionReservationBytes, preDispatchMaximumBytes } from '../dist/internal/audit-capacity.js'
import { computeSnapshotChecksum as digest, currentDigestVersion } from '../dist/internal/digest.js'
import { auditJournalByteLimit, encodeExecutionAuditLine, planExecutionAuditAppend, readExecutionAuditBytes } from '../dist/internal/execution-audit.js'
import { createProtectedExecutionGateway } from '../dist/internal/execution-gateway.js'
import { ExecutionGatewayError } from '../dist/internal/gateway-contract.js'
import { openProtectedTaskStore } from '../dist/internal/local-store.js'
import { readProtectedAccounting } from '../dist/internal/protected-accounting.js'
import { protectOrdinaryStorage } from '../dist/internal/protected-ordinary-storage.js'
import { gatewayAgent, historicalDefinition, historicalProfile } from '../dist/internal/reconciliation.js'
import { projectManifest, taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { promoteTaskStore } from '../dist/internal/store-promotion.js'
import { createRun, transitionRun } from '../dist/internal/task-run.js'
import { config, first, persistedFiles, projectDirectory, records, second, third, time, workspace } from './fixture.mjs'
import { installFixtureCutover, replaceFixtureRecord, verifyFixtureCutover } from './i2-fixture.mjs'
import { auditPath, startNative } from './reconciliation-decision-fixture.mjs'

const bounds = { timeout: 60_000 }
const { projectId } = taskStoreIdentity('case-17')
const approvalCodes = ['exact-action-requested', 'exact-action-approved']
const preparationCodes = ['registered-proposal', 'exact-approval-policy-allow', 'reserved-before-adapter', 'ephemeral-permit-created']

async function history(root) {
  return readExecutionAuditBytes(await readFile(await auditPath(root)), projectId)
}

async function codes(root, intent) {
  return (await history(root)).filter(({ event }) => event.subjectRef.id === operationId(intent.operationKey))
    .map(({ event }) => event.observationCode)
}

async function writeHistory(root, events) {
  let previous = null
  const lines = events.map((event, index) => {
    const { envelope, line } = encodeExecutionAuditLine(event, index + 1, previous)
    previous = envelope.chainHash
    return line
  })
  await writeFile(await auditPath(root), lines.join(''))
}

async function padHistory(root, size, original) {
  const padding = size - original.byteLength
  assert.ok(padding >= 0)
  const bytes = Buffer.concat([Buffer.alloc(padding, 0x20), original], size)
  await writeFile(await auditPath(root), bytes)
  return bytes
}

async function requestOnly(root, intent = first) {
  const gateway = await createActionGateway({ ...config(root), review: async () => 'PENDING' })
  assert.equal((await gateway.execute(intent)).decision, 'APPROVAL_REQUIRED')
}

async function approved(root) {
  await startNative(root, Promise.withResolvers(), Promise.withResolvers())
  assert.deepEqual(await codes(root, first), approvalCodes)
}

async function enableFixture(root, { review, execute, now } = {}) {
  const options = config(root)
  await promoteTaskStore(root, options.task.id)
  const inheritedJournalLength = (await history(root)).length
  await installFixtureCutover(root, { inheritedJournalLength })
  const calls = { review: [], handler: [] }
  const released = async () => {
    for (const area of ['state', 'audit']) {
      const lock = join(await projectDirectory(root, area), '.writer.lock')
      await assert.rejects(lstat(lock), { code: 'ENOENT' })
    }
  }
  const gateway = await createProtectedActionGateway({
    ...options, now: now ?? options.now,
    review: async (request) => {
      await released()
      calls.review.push(request.operationKey)
      return review ? review(request) : 'APPROVED'
    },
    tool: { ...options.tool, execute: async (input, signal) => {
      await released()
      calls.handler.push(input.batch)
      return execute ? execute(input, signal) : { outcome: 'executed', evidenceId: 'effect-' + input.batch }
    } },
  }, verifyFixtureCutover)
  const store = await openProtectedTaskStore(root, projectId)
  return { gateway, calls, accounting: (intent) => readProtectedAccounting(store, verifyFixtureCutover, intent.operationKey) }
}

async function allowanceRecord(root, intent) {
  const row = (await records(root, 'action-allowance')).find(({ envelope }) => envelope.record.id === operationId(intent.operationKey))
  assert.ok(row, 'missing operation ' + intent.operationKey)
  return row.envelope.record
}

async function rewriteRun(root, selectEvents) {
  const [taskRow] = await records(root, 'tasks')
  const [runRow] = await records(root, 'runs')
  const task = taskRow.envelope.record.payload
  const { id, agentDefinitionRef, maxSteps, createdAt, appliedEvents } = runRow.envelope.record.payload
  const started = createRun(task, { id, agentDefinitionRef, maxSteps, createdAt })
  assert.equal(started.ok, true)
  let run = started.value
  for (const event of selectEvents(appliedEvents)) {
    const next = transitionRun(task, run, event)
    assert.equal(next.status, 'applied')
    run = next.run
  }
  await replaceFixtureRecord(runRow, { revision: run.revision, payload: run })
}

async function nativeFixture(root, intent, now = () => time) {
  const storage = protectOrdinaryStorage(await openProtectedTaskStore(root, projectId), verifyFixtureCutover)
  const configuration = await storage.exclusive((_port, scope) => scope.observe(async ({ state }) => {
    const manifest = await state.read('action-allowance', 'task-allowance')
    return projectManifest(manifest, projectId, state.checksumFor).configuration
  }))
  const { taskId } = taskStoreIdentity(configuration.task.id)
  const options = {
    digestVersion: currentDigestVersion,
    scope: { id: 'scope-' + digest(configuration), revision: 1, projectId, taskId, runId: nativeRunId(intent.runId),
      agentRef: gatewayAgent, expiresAt: configuration.task.expiresAt },
    agent: { id: gatewayAgent.id, declarativeProfile: { schemaVersion: 'agent-profile/v0.1', revision: 1,
      executionAvailable: false, capabilityIds: ['local-action'], actionIds: [configuration.action] } },
    approverIds: [configuration.approverId],
    approvalLifetimeMs: 300_000, adapterTimeoutMs: configuration.timeoutMs,
    host: { actorId: gatewayAgent.id, now, scopeIsCurrent: () => true, actionIsInScope: () => true },
    actions: [{ definition: historicalDefinition({ id: configuration.action, revision: configuration.revision }),
      profile: historicalProfile, adapter: { id: 'action-gateway-local-handler', revision: configuration.revision,
        invoke: () => assert.fail('this native fixture must not invoke an adapter') } }],
  }
  return { storage, options }
}

function assertPending(record) {
  assert.equal(record.revision, 1)
  assert.equal(record.payload.phase, 'pending')
  assert.equal(record.payload.binding, null)
  assert.equal(Object.hasOwn(record.payload, 'auditCapacityPlan'), false)
}

function assertHeld(record) {
  assert.equal(record.revision, 2)
  assert.equal(record.payload.phase, 'held')
  assert.deepEqual(record.payload.auditCapacityPlan, { policy: auditCapacityPolicy })
  assert.ok(record.payload.binding?.executionId)
}

for (const beforeWait of [true, false]) {
  test(`I3 continues a stored request ${beforeWait ? 'before' : 'after'} the matching wait event`, async (t) => {
    const root = await workspace(t)
    await requestOnly(root)
    const [request] = await history(root)
    await writeHistory(root, [])
    if (beforeWait) await rewriteRun(root, (events) => {
      assert.deepEqual(events.map(({ type }) => type), ['start', 'await-approval'])
      return events.slice(0, 1)
    })
    const { gateway, calls } = await enableFixture(root, { now: () => '2030-01-01T00:00:01.000Z', review: () => 'PENDING' })
    const result = await gateway.execute(first)
    assert.equal(result.decision, 'APPROVAL_REQUIRED')
    assert.deepEqual(await history(root), [request])
    assert.deepEqual(calls, { review: [first.operationKey], handler: [] })
    assertPending(await allowanceRecord(root, first))
    const [run] = await records(root, 'runs')
    assert.deepEqual(run.envelope.record.payload.appliedEvents.map(({ type }) => type), ['start', 'await-approval'])
  })
}

for (const beforeWait of [true, false]) {
  test(`I3 request-only restart checks durable time ${beforeWait ? 'before' : 'after'} the matching wait`, async (t) => {
    const root = await workspace(t)
    await requestOnly(root)
    const [requestEvent] = await history(root)
    const [requestRow] = await records(root, 'approval-requests')
    const createdAt = '2030-01-01T00:00:12.000Z'
    const waitedAt = '2030-01-01T00:00:13.000Z'
    await replaceFixtureRecord(requestRow, { payload: { ...requestRow.envelope.record.payload, createdAt } })
    const originalRequest = await readFile(requestRow.path)
    await rewriteRun(root, ([start, wait]) => beforeWait ? [start] : [start, { ...wait, occurredAt: waitedAt }])
    await writeHistory(root, [])

    let currentTime = '2030-01-01T00:00:11.999Z'
    const { gateway, calls } = await enableFixture(root, { now: () => currentTime, review: () => 'PENDING' })
    async function assertClockRefusal(expectedReview) {
      const before = await persistedFiles(root)
      const receipt = await gateway.execute(first).catch((error) => ({ error: error.code }))
      const after = await persistedFiles(root)
      const changed = [...new Set([...Object.keys(before), ...Object.keys(after)])]
        .filter((path) => !before[path] || !after[path] || !before[path].equals(after[path]))
      assert.deepEqual({ decision: receipt.decision, reason: receipt.reason, error: receipt.error, calls, changed }, {
        decision: 'BLOCKED', reason: 'expired', error: undefined, calls: { review: expectedReview, handler: [] }, changed: [],
      })
      assertPending(await allowanceRecord(root, first))
    }
    await assertClockRefusal([])
    if (!beforeWait) {
      // Reaching the request time does not make an already persisted later wait current.
      currentTime = createdAt
      await assertClockRefusal([])
    }

    currentTime = beforeWait ? createdAt : waitedAt
    assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
    assert.deepEqual((await history(root)).map(({ event }) => event), [{ ...requestEvent.event, occurredAt: createdAt }])
    assert.deepEqual(calls, { review: [first.operationKey], handler: [] })
    assertPending(await allowanceRecord(root, first))
    const [run] = await records(root, 'runs')
    assert.equal(run.envelope.record.payload.appliedEvents.at(-1).occurredAt, currentTime)
    assert.deepEqual(await readFile(requestRow.path), originalRequest)
    currentTime = requestRow.envelope.record.payload.expiresAt
    await assertClockRefusal([first.operationKey])
  })
}

test('I3 refuses incomplete approved history before review and preserves exact durable denial', async (t) => {
  await t.test('approved request without its decision witness', async (t) => {
    const root = await workspace(t)
    await approved(root)
    const [request] = await history(root)
    await writeHistory(root, [request.event])
    const { gateway, calls } = await enableFixture(root)
    const before = await persistedFiles(root)
    const result = await gateway.execute(first)
    assert.partialDeepStrictEqual(result, { decision: 'BLOCKED', reason: 'approval-history-incomplete', held: 0, settled: 0, remaining: 10 })
    assert.deepEqual(calls, { review: [], handler: [] })
    assert.deepEqual(await persistedFiles(root), before)
    assertPending(await allowanceRecord(root, first))
  })

  await t.test('denial decision without its audit line', async (t) => {
    const root = await workspace(t)
    const released = await createActionGateway({ ...config(root), review: async () => 'DENIED' })
    assert.equal((await released.execute(first)).reason, 'approval-denied')
    const [request] = await history(root)
    await writeHistory(root, [request.event])
    const { gateway, calls } = await enableFixture(root)
    const before = await persistedFiles(root)
    assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'BLOCKED', reason: 'approval-denied', held: 0, settled: 0 })
    assert.partialDeepStrictEqual(await gateway.inspect(first.operationKey), { decision: 'BLOCKED', reason: 'approval-denied' })
    assert.deepEqual(calls, { review: [], handler: [] })
    assert.deepEqual(await persistedFiles(root), before)
  })
})

test('I3 rejects a contradictory approval order before review or admission', async (t) => {
  const root = await workspace(t)
  await approved(root)
  const [request, decision] = await history(root)
  await writeHistory(root, [decision.event, request.event])
  const { gateway, calls } = await enableFixture(root)
  const before = await persistedFiles(root)
  await assert.rejects(gateway.execute(first), { code: 'corrupt-record' })
  assert.deepEqual(calls, { review: [], handler: [] })
  assert.deepEqual(await persistedFiles(root), before)
})

test('I3 needs host re-endorsement even when both approval anchors are already durable', async (t) => {
  const root = await workspace(t)
  await approved(root)
  const { gateway, calls } = await enableFixture(root, { review: () => 'PENDING' })
  const before = await persistedFiles(root)
  assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'APPROVAL_REQUIRED', held: 0, settled: 0, remaining: 10 })
  assert.deepEqual(calls, { review: [first.operationKey], handler: [] })
  assertPending(await allowanceRecord(root, first))
  assert.deepEqual(await persistedFiles(root), before)
})

test('I3 classifies host review exceptions as callback failures on a fitting journal', async (t) => {
  const root = await workspace(t)
  await requestOnly(root)
  const [request] = await records(root, 'approval-requests')
  let failure
  const { gateway, calls, accounting } = await enableFixture(root, {
    review: () => {
      if (failure) throw failure
      return 'APPROVED'
    },
  })
  const before = await persistedFiles(root)
  const { journalBytes, outstandingBytes } = await accounting(first)
  assert.equal(outstandingBytes, 0)
  assert.ok(journalBytes + preDispatchMaximumBytes + completionReservationBytes < auditJournalByteLimit)

  for (const error of [new Error('review failed'), new ExecutionGatewayError('audit-capacity-exhausted')]) {
    failure = error
    const receipt = await gateway.execute(first)
    t.diagnostic(JSON.stringify({ callbackError: error.message, reason: receipt.reason, journalBytes, outstandingBytes }))
    assert.partialDeepStrictEqual(receipt, { decision: 'BLOCKED', reason: 'storage-or-review-failure',
      held: 0, settled: 0, remaining: 10, approvalRequestId: request.envelope.record.id, refusalBasis: null })
    assert.deepEqual(await persistedFiles(root), before)
  }
  assertPending(await allowanceRecord(root, first))
  assert.deepEqual(calls, { review: [first.operationKey, first.operationKey], handler: [] })
  failure = undefined
  assert.partialDeepStrictEqual(await gateway.execute(first),
    { decision: 'EXECUTED', reason: 'confirmed-success', evidenceId: 'effect-a', held: 0, settled: 4 })
  assert.deepEqual(calls.handler, ['a'])
})

test('I3 preserves expiry, original Run and immutable input constraints', async (t) => {
  const root = await workspace(t)
  await requestOnly(root)
  let now = time
  const { gateway, calls } = await enableFixture(root, { now: () => now })
  const before = await persistedFiles(root)
  const changed = { ...first, input: { ...first.input, batch: 'altered' } }
  assert.partialDeepStrictEqual(await gateway.execute(changed), { decision: 'CONFLICT', reason: 'operation-conflict' })
  assert.partialDeepStrictEqual(await gateway.execute({ ...first, runId: second.runId }),
    { decision: 'BLOCKED', reason: 'operation-bound-to-original-run' })
  now = '2030-01-01T00:05:00.000Z'
  assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'BLOCKED', reason: 'expired' })
  assert.deepEqual(calls, { review: [], handler: [] })
  assert.deepEqual(await persistedFiles(root), before)
})

test('I3 native registration requires branded storage, manifest scope, and the pending proposal identity', async (t) => {
  const root = await workspace(t)
  await requestOnly(root)
  const [proposalRow] = await records(root, 'proposals')
  const [requestRow] = await records(root, 'approval-requests')
  const { proposal } = proposalRow.envelope.record.payload
  // Recreate the lawful identity-only prefix that can survive before proposal registration.
  await writeHistory(root, [])
  await unlink(requestRow.path)
  await unlink(proposalRow.path)
  await rewriteRun(root, (events) => events.slice(0, 1))
  await enableFixture(root)
  const { storage, options } = await nativeFixture(root, first)
  const before = await persistedFiles(root)
  assert.throws(() => createProtectedExecutionGateway(options, { ...storage }, first.operationKey), { code: 'invalid-record' })
  const wrongScope = { ...options, scope: { ...options.scope, id: 'scope-foreign' } }
  await assert.rejects(createProtectedExecutionGateway(wrongScope, storage, first.operationKey).registerProposal(proposal),
    { code: 'invalid-record' })
  const native = createProtectedExecutionGateway(options, storage, first.operationKey)
  await assert.rejects(native.registerProposal({ ...proposal, id: operationId(second.operationKey) }), { code: 'invalid-proposal' })
  const differentInput = { ...proposal.input, payload: { ...proposal.input.payload, batch: 'different' } }
  await assert.rejects(native.registerProposal({ ...proposal, input: differentInput }), { code: 'invalid-proposal' })
  assert.deepEqual(await persistedFiles(root), before)
  assert.deepEqual(await records(root, 'proposals'), [])
  await native.registerProposal(proposal)
  const [registered] = await records(root, 'proposals')
  assert.deepEqual(registered.envelope.record, proposalRow.envelope.record)
  assertPending(await allowanceRecord(root, first))
  assert.deepEqual(await history(root), [])
})

test('I3 refuses admission before the persisted approval resolution time', async (t) => {
  const root = await workspace(t)
  await approved(root)
  const resolvedAt = '2030-01-01T00:00:01.000Z'
  await rewriteRun(root, (events) => {
    assert.equal(events.at(-1).type, 'resolve-approval')
    return [...events.slice(0, -1), { ...events.at(-1), occurredAt: resolvedAt }]
  })
  const { gateway, calls } = await enableFixture(root, { now: () => time })
  const before = await persistedFiles(root)
  assert.partialDeepStrictEqual(await gateway.execute(first),
    { decision: 'BLOCKED', reason: 'expired', held: 0, settled: 0, remaining: 10, refusalBasis: null })
  assert.deepEqual(calls, { review: [first.operationKey], handler: [] })
  assertPending(await allowanceRecord(root, first))
  assert.deepEqual(await persistedFiles(root), before)
})

for (const [result, expected] of [
  [{ outcome: 'executed', evidenceId: 'complete-a' }, { decision: 'EXECUTED', reason: 'confirmed-success', held: 0, settled: 4, remaining: 6,
    terminal: 'native', resultCode: 'confirmed-success', outstandingBytes: 0 }],
  [{ outcome: 'no-effect', evidenceId: 'absent-a' }, { decision: 'BLOCKED', reason: 'confirmed-no-effect', held: 0, settled: 0, remaining: 10,
    terminal: 'native', resultCode: 'confirmed-failure', outstandingBytes: 0 }],
  [{ outcome: 'unknown' }, { decision: 'UNKNOWN', reason: 'reconciliation-required', held: 4, settled: 0, remaining: 6,
    terminal: null, resultCode: 'execution-unknown', outstandingBytes: 2272 }],
]) {
  test(`I3 funds one ${result.outcome} result and projects a write-free replay`, bounds, async (t) => {
    const root = await workspace(t)
    await approved(root)
    const { gateway, calls, accounting } = await enableFixture(root, { execute: () => result })
    const { terminal, resultCode, outstandingBytes, ...receipt } = expected
    assert.partialDeepStrictEqual(await gateway.execute(first), { ...receipt, evidenceId: result.evidenceId ?? null })
    assertHeld(await allowanceRecord(root, first))
    assert.deepEqual(await codes(root, first), [...approvalCodes, ...preparationCodes, resultCode])
    const resolved = await accounting(first)
    assert.equal(resolved.outstandingBytes, outstandingBytes)
    assert.deepEqual(resolved.slots, {
      result: 'spent', interruption: terminal ? 'retired' : 'outstanding',
      qualification: terminal ? 'retired' : 'outstanding', terminal,
    })
    const before = await persistedFiles(root)
    assert.partialDeepStrictEqual(await gateway.execute(first), receipt)
    assert.partialDeepStrictEqual(await gateway.inspect(first.operationKey), receipt)
    assert.deepEqual(await persistedFiles(root), before)
    assert.deepEqual(calls, { review: [first.operationKey], handler: ['a'] })
  })
}

test('I3 keeps the allowance held when a confirmed line exists without the durable close', async (t) => {
  const root = await workspace(t)
  await approved(root)
  const { gateway, calls, accounting } = await enableFixture(root)
  assert.equal((await gateway.execute(first)).decision, 'EXECUTED')
  const [attempt] = await records(root, 'gateway-attempts')
  const closed = attempt.envelope.record
  assert.equal(closed.revision, 4)
  await replaceFixtureRecord(attempt, { revision: 3, payload: { ...closed.payload, phase: 'reserved' } })
  const before = await persistedFiles(root)
  const pending = { decision: 'UNKNOWN', reason: 'reconciliation-required', held: 4, settled: 0, remaining: 6, evidenceId: null }
  assert.partialDeepStrictEqual(await gateway.inspect(first.operationKey), pending)
  assert.partialDeepStrictEqual(await gateway.execute(first), pending)
  assert.partialDeepStrictEqual(await accounting(first), {
    outstandingBytes: 2272, slots: { result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null },
  })
  assert.deepEqual(calls, { review: [first.operationKey], handler: ['a'] })
  assert.deepEqual(await persistedFiles(root), before)
})

test('I3 charges the exact private interruption slot and replays only the same audit body', async (t) => {
  const root = await workspace(t)
  await approved(root)
  const { gateway, accounting } = await enableFixture(root, { execute: () => ({ outcome: 'unknown' }) })
  // The synthetic handler and its native continuation have both returned.
  assert.equal((await gateway.execute(first)).decision, 'UNKNOWN')
  const operation = await allowanceRecord(root, first)
  const { binding } = operation.payload
  let now = time
  const { storage, options } = await nativeFixture(root, first, () => now)
  const native = createProtectedExecutionGateway(options, storage, first.operationKey)
  const interrupt = () => native.recordInterrupted(binding.proposalRef.id)
  assert.equal((await interrupt()).code, 'reconciliation-required')
  assert.deepEqual(await codes(root, first), [...approvalCodes, ...preparationCodes, 'execution-unknown', 'interrupted-worker-no-retry'])
  assert.partialDeepStrictEqual(await accounting(first), {
    outstandingBytes: 1291, totals: { held: 4, settled: 0, remaining: 6 },
    slots: { result: 'spent', interruption: 'spent', qualification: 'outstanding', terminal: null },
  })
  const done = await persistedFiles(root)
  assert.equal((await interrupt()).code, 'reconciliation-required')
  now = '2030-01-01T00:00:01.000Z'
  await assert.rejects(interrupt(), { code: 'event-conflict' })
  assert.deepEqual(await persistedFiles(root), done)
})

for (const decision of ['APPROVED', 'DENIED']) {
  test(`I3 prices a new ${decision.toLowerCase()} decision before persisting it or resolving the Run`, bounds, async (t) => {
    const root = await workspace(t)
    await requestOnly(root)
    const { gateway, calls } = await enableFixture(root, { review: () => decision })
    const original = await readFile(await auditPath(root))
    await padHistory(root, auditJournalByteLimit, original)
    const before = await persistedFiles(root)
    assert.partialDeepStrictEqual(await gateway.execute(first),
      { decision: 'BLOCKED', reason: 'audit-capacity-exhausted', held: 0, settled: 0, remaining: 10, refusalBasis: null })
    assert.deepEqual(await persistedFiles(root), before)
    assertPending(await allowanceRecord(root, first))
    assert.deepEqual(calls, { review: [first.operationKey], handler: [] })
  })
}

async function waitForHandler(entered, operation) {
  await Promise.race([entered.promise, operation.then((receipt) => assert.fail('operation exited before handler entry: ' + JSON.stringify(receipt)))])
}

test('I3 admits exact capacity beside a live reservation and refuses one byte over', bounds, async (t) => {
  const root = await workspace(t)
  await approved(root)
  const entered = Promise.withResolvers()
  const completed = Promise.withResolvers()
  const { gateway, calls, accounting } = await enableFixture(root, {
    execute: async (input) => {
      if (input.batch === second.input.batch) {
        entered.resolve()
        await completed.promise
      }
      return { outcome: 'executed', evidenceId: 'effect-' + input.batch }
    },
  })
  const owner = gateway.execute(second)
  try {
    await waitForHandler(entered, owner)
    const audit = await auditPath(root)
    const original = await readFile(audit)
    const prefix = readExecutionAuditBytes(original, projectId)
    assert.equal(prefix.length, 8)
    // Four new lines use sequence 9, then 10 through 12. The accepted P bound
    // uses five digits on all four, so their committed total is 13 bytes smaller.
    const preparationBytes = preDispatchMaximumBytes - 13
    const exact = auditJournalByteLimit - 2 * completionReservationBytes - preparationBytes
    const oldOwner = await allowanceRecord(root, second)
    assertHeld(oldOwner)
    await padHistory(root, exact + 1, original)
    const before = await persistedFiles(root)
    assert.partialDeepStrictEqual(await gateway.execute(first),
      { decision: 'BLOCKED', reason: 'audit-capacity-exhausted', remaining: 7, held: 3, settled: 0, refusalBasis: null })
    assertPending(await allowanceRecord(root, first))
    assert.deepEqual(await persistedFiles(root), before)
    assert.deepEqual(calls.handler, ['b'])
    assert.equal((await accounting(second)).outstandingBytes, completionReservationBytes)
    const fitted = await padHistory(root, exact, original)
    assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'EXECUTED', held: 3, settled: 4, remaining: 3 })
    assertHeld(await allowanceRecord(root, first))
    assert.deepEqual(await allowanceRecord(root, second), oldOwner)
    const after = await readFile(audit)
    assert.deepEqual(after.subarray(0, fitted.length), fitted)
    const parts = readExecutionAuditBytes(after, projectId).slice(prefix.length)
    assert.deepEqual(parts.map(({ event }) => event.observationCode), [...preparationCodes, 'confirmed-success'])
    const actual = parts.slice(0, 4).reduce((total, entry) => total + Buffer.byteLength(JSON.stringify(entry) + '\n'), 0)
    assert.equal(actual, preparationBytes)
    assert.equal((await accounting(second)).outstandingBytes, completionReservationBytes)
  } finally {
    completed.resolve()
    const receipt = await owner
    assert.equal(receipt.decision, 'EXECUTED')
  }
  assert.partialDeepStrictEqual(await gateway.inspect(first.operationKey), { settled: 7, held: 0, remaining: 3 })
  assert.deepEqual(await codes(root, second), [...approvalCodes, ...preparationCodes, 'confirmed-success'])
})

test('I3 keeps a lawful request pending at logical saturation and funds its reservation owner', bounds, async (t) => {
  const root = await workspace(t)
  await requestOnly(root, third)
  await requestOnly(root, first)
  const [historic, candidate] = await history(root)
  await writeHistory(root, [historic.event])
  const entered = Promise.withResolvers()
  const completed = Promise.withResolvers()
  const { gateway, calls, accounting } = await enableFixture(root, {
    review: (request) => request.operationKey === first.operationKey ? 'PENDING' : 'APPROVED',
    execute: async () => {
      entered.resolve()
      await completed.promise
      return { outcome: 'executed', evidenceId: 'funded-owner' }
    },
  })
  const owner = gateway.execute(second)
  try {
    await waitForHandler(entered, owner)
    const original = await readFile(await auditPath(root))
    const beforeOwner = await allowanceRecord(root, second)
    assertHeld(beforeOwner)
    const full = auditJournalByteLimit - completionReservationBytes
    assert.ok(full < auditJournalByteLimit)
    assert.equal((await accounting(second)).outstandingBytes, completionReservationBytes)
    await padHistory(root, full, original)
    const before = await persistedFiles(root)
    const receipt = await gateway.execute(first)
    assert.partialDeepStrictEqual(receipt, { decision: 'BLOCKED', reason: 'audit-capacity-exhausted', held: 3, settled: 0, remaining: 7, refusalBasis: null })
    assert.deepEqual(await persistedFiles(root), before)
    assert.deepEqual(calls.review, [second.operationKey])
    assertPending(await allowanceRecord(root, first))
    assert.deepEqual(await allowanceRecord(root, second), beforeOwner)
  } finally {
    completed.resolve()
    assert.partialDeepStrictEqual(await owner, { decision: 'EXECUTED', evidenceId: 'funded-owner', held: 0, settled: 3 })
  }
  assert.equal((await accounting(second)).outstandingBytes, 0)
  assert.equal((await history(root)).at(-1).event.observationCode, 'confirmed-success')
  assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'APPROVAL_REQUIRED', held: 0, settled: 3 })
  assert.deepEqual((await history(root)).at(-1).event, candidate.event)
  assert.deepEqual(calls.handler, ['b'])
})

test('I3 carries the capacity refusal snapshot across an intervening funded completion', bounds, async (t) => {
  const root = await workspace(t)
  await requestOnly(root, third)
  await requestOnly(root, first)
  const [historic, candidate] = await history(root)
  await writeHistory(root, [historic.event])
  const entered = Promise.withResolvers()
  const finishOwner = Promise.withResolvers()
  const { gateway, calls, accounting } = await enableFixture(root, {
    review: (request) => request.operationKey === first.operationKey ? 'PENDING' : 'APPROVED',
    execute: async () => {
      entered.resolve()
      await finishOwner.promise
      return { outcome: 'executed', evidenceId: 'funded-owner' }
    },
  })
  const owner = gateway.execute(second)
  try {
    await waitForHandler(entered, owner)
    const audit = await auditPath(root)
    const saturated = auditJournalByteLimit - completionReservationBytes
    await padHistory(root, saturated, await readFile(audit))
    const initial = await accounting(first)
    assert.equal(initial.journalBytes, saturated)
    assert.equal(initial.journalBytes + initial.outstandingBytes, auditJournalByteLimit)
    assert.deepEqual(initial.totals, { cap: 10, settled: 0, held: 3, remaining: 7 })
    const before = await persistedFiles(root)
    const pending = await allowanceRecord(root, first)
    const stateLock = join(await projectDirectory(root, 'state'), '.writer.lock')
    const caller = new AsyncLocalStorage()
    const unlinked = Promise.withResolvers()
    const finishRefusal = Promise.withResolvers()
    const realUnlink = fs.unlink
    let releases = 0
    fs.unlink = async (path) => {
      await realUnlink(path)
      // Preparation, prior approval lookup, then the refused T2 writer.
      // Both locks are gone before this cleanup returns to the refusing caller.
      if (path === stateLock && caller.getStore() === 'refusing-caller' && ++releases === 3) {
        unlinked.resolve()
        await finishRefusal.promise
      }
    }
    syncBuiltinESMExports()
    const operation = caller.run('refusing-caller', () => gateway.execute(first))
    let afterOwner
    let appendBytes
    try {
      await Promise.race([unlinked.promise, operation.then(() => assert.fail('refusal exited before writer cleanup'))])
      assert.deepEqual(await persistedFiles(root), before)
      finishOwner.resolve()
      assert.partialDeepStrictEqual(await owner, { decision: 'EXECUTED', evidenceId: 'funded-owner', held: 0, settled: 3 })
      afterOwner = await accounting(first)
      appendBytes = planExecutionAuditAppend(await readFile(audit), projectId, candidate.event).byteLength
      assert.ok(appendBytes > 0 && afterOwner.journalBytes + afterOwner.outstandingBytes + appendBytes <= auditJournalByteLimit)
    } finally {
      finishRefusal.resolve()
      await Promise.allSettled([operation])
      fs.unlink = realUnlink
      syncBuiltinESMExports()
    }
    const receipt = await operation
    t.diagnostic(JSON.stringify({
      before: { J: initial.journalBytes, R: initial.outstandingBytes, totals: initial.totals },
      afterOwner: { J: afterOwner.journalBytes, R: afterOwner.outstandingBytes, totals: afterOwner.totals },
      appendBytes, receipt: { reason: receipt.reason, held: receipt.held, settled: receipt.settled },
    }))
    assert.partialDeepStrictEqual(receipt, { decision: 'BLOCKED', reason: 'audit-capacity-exhausted',
      operationKey: first.operationKey, runId: first.runId, ...initial.totals, refusalBasis: null })
    assert.deepEqual(await allowanceRecord(root, first), pending)
    assert.deepEqual(calls, { review: [second.operationKey], handler: ['b'] })
    assert.partialDeepStrictEqual(await gateway.inspect(first.operationKey),
      { decision: 'APPROVAL_REQUIRED', ...afterOwner.totals })
    assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'APPROVAL_REQUIRED', ...afterOwner.totals })
    assert.deepEqual((await history(root)).at(-1).event, candidate.event)
    assert.deepEqual(calls, { review: [second.operationKey, first.operationKey], handler: ['b'] })
  } finally {
    finishOwner.resolve()
    await owner
  }
})

test('I3 gives Task limit precedence after approved history with no ordinary capacity left', bounds, async (t) => {
  const root = await workspace(t)
  await approved(root)
  const entered = Promise.withResolvers()
  const completed = Promise.withResolvers()
  const { gateway, calls, accounting } = await enableFixture(root, {
    execute: async () => {
      entered.resolve()
      await completed.promise
      return { outcome: 'executed', evidenceId: 'funded-high-owner' }
    },
  })
  const high = { ...second, input: { ...second.input, rows: 7 } }
  const owner = gateway.execute(high)
  try {
    await waitForHandler(entered, owner)
    const audit = await auditPath(root)
    const original = await readFile(audit)
    const padded = await padHistory(root, auditJournalByteLimit - completionReservationBytes, original)
    const receipt = await gateway.execute(first)
    assert.partialDeepStrictEqual(receipt, { decision: 'BLOCKED', reason: 'task_limit', held: 7, settled: 0, remaining: 3,
      refusalBasis: { reason: 'task_limit', requested: 4, cap: 10, held: 7, settled: 0, remaining: 3 } })
    assert.deepEqual(await readFile(audit), padded)
    assert.deepEqual(calls.handler, ['b'])
    const blocked = await allowanceRecord(root, first)
    assert.equal(blocked.payload.phase, 'blocked')
    assert.equal(Object.hasOwn(blocked.payload, 'auditCapacityPlan'), false)
    assert.equal((await accounting(high)).outstandingBytes, completionReservationBytes)
  } finally {
    completed.resolve()
    assert.equal((await owner).decision, 'EXECUTED')
  }
})

test('released R1 and R2 stores retain ordinary execution and omit the I3 plan', async (t) => {
  const root = await workspace(t)
  const options = config(root)
  for (const [intent, version] of [[first, 1], [second, 2]]) {
    if (version === 2) await promoteTaskStore(root, options.task.id)
    const gateway = await createActionGateway(options)
    assert.equal((await gateway.execute(intent)).decision, 'EXECUTED')
    const operation = await allowanceRecord(root, intent)
    assert.equal(operation.payload.phase, 'held')
    assert.equal(Object.hasOwn(operation.payload, 'auditCapacityPlan'), false)
    assert.deepEqual(await codes(root, intent), [...approvalCodes, ...preparationCodes, 'confirmed-success'])
  }
})
