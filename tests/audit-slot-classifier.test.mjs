import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { createTaskAllowance, nativeRunId, operationId } from '../dist/internal/action-allowance.js'
import { classifyAuditSlots } from '../dist/internal/audit-slot-classifier.js'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import { auditJournalByteLimit, createExecutionAuditStore } from '../dist/internal/execution-audit.js'
import { readClosedExecution } from '../dist/internal/execution-gateway.js'
import { createExecutionStateStore } from '../dist/internal/execution-state.js'
import { actionAllowanceKind, taskManifestId } from '../dist/internal/local-store.js'
import { qualificationDigest } from '../dist/internal/reconciliation-record.js'
import { reconstructReconciliationSubject } from '../dist/internal/reconciliation.js'
import { projectManifest } from '../dist/internal/store-manifest.js'
import { promoteTaskStore } from '../dist/internal/store-promotion.js'
import { createRun, transitionRun } from '../dist/internal/task-run.js'
import { config, first, persistedFiles, second, time, workspace } from './fixture.mjs'
import { auditPath, journal, makeQualification, openHistory, openKernel, promotedAmbiguous, startNative } from './reconciliation-decision-fixture.mjs'

const operation = operationId(first.operationKey)
const plan = { policy: 'audit-capacity/v1' }
const collections = [actionAllowanceKind, 'gateway-attempts', 'execution', 'tasks', 'runs',
  'proposals', 'approval-requests', 'approval-decisions']

async function fixture(root, storeGeneration) {
  const { state, projectId } = await openHistory(root)
  const rows = new Map(await Promise.all(collections.map(async (kind) => [kind, await state.list(kind)])))
  const sourceRecords = rows.get(actionAllowanceKind)
  rows.set(actionAllowanceKind, sourceRecords.map((row) => row.payload.phase === 'held'
    ? { ...row, payload: { ...row.payload, auditCapacityPlan: plan } }
    : row))
  const port = {
    checksumFor: state.checksumFor,
    async list(kind) { return rows.get(kind) ?? [] },
    async read(kind, id) { return (rows.get(kind) ?? []).find((row) => row.id === id) ?? null },
  }
  const owner = await port.read(actionAllowanceKind, operation)
  return {
    rows, sourceRecords, projectId, storeGeneration, state: port, binding: owner.payload.binding,
    journal: await readFile(await auditPath(root)),
    events: (await journal(root)).map(({ event }) => event),
  }
}

function replaceRow(view, row) {
  view.rows.set(row.kind, view.rows.get(row.kind).map((prior) => prior.id === row.id ? row : prior))
}

async function replaceAttempt(view, revision, payload) {
  const row = await view.state.read('gateway-attempts', view.binding.executionId)
  replaceRow(view, { ...row, revision, payload: { ...row.payload, ...payload } })
}

async function encodeJournal(projectId, events) {
  let history = ''
  const audit = createExecutionAuditStore({
    read: async () => history,
    async appendLine(build) {
      const line = build(history)
      if (line !== null) history += `${line}\n`
      return line
    },
  }, projectId)
  for (const event of events) await audit.append(event)
  return Buffer.from(history)
}

function classify(view, options) {
  const { state, projectId, journal, storeGeneration } = view
  return classifyAuditSlots({ state, projectId, journal, storeGeneration, ...options })
}

function assertSlots(view, statuses, outstandingBytes) {
  assert.deepEqual(view.operations.get(operation), statuses)
  assert.equal(view.outstandingBytes, outstandingBytes)
}

async function nativeSuccess(t) {
  const root = await workspace(t)
  const gateway = await createActionGateway(config(root))
  assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'EXECUTED', settled: 4, held: 0 })
  const generation = await promoteTaskStore(root, config(root).task.id)
  return { gateway: await createActionGateway(config(root)), root, generation }
}

function sameOwnerEvent(event, type, observationCode) {
  return {
    ...event, type, observationCode,
    id: 'event-' + digest([event.subjectRef.id, event.subjectRef.revision, type, observationCode]),
  }
}

test('a hold with only the approval pair keeps all slots, with or without a proposed execution', async (t) => {
  const root = await workspace(t)
  const { generation, binding } = await startNative(root, Promise.withResolvers(), Promise.withResolvers())
  const view = await fixture(root, generation)
  const before = await persistedFiles(root)
  const pending = await view.state.read(actionAllowanceKind, operation)
  assert.equal(pending.payload.phase, 'pending')
  assert.deepEqual(view.events.map(({ type }) => type), ['approval-requested', 'approval-recorded'])
  replaceRow(view, { ...pending, revision: 2, payload: { ...pending.payload, phase: 'held', binding, auditCapacityPlan: plan } })
  const outstanding = { result: 'outstanding', interruption: 'outstanding', qualification: 'outstanding', terminal: null }
  assertSlots(await classify(view), outstanding, 3246)

  const { projectId, taskId, runId, proposalRef, proposalDigest } = binding
  const executions = createExecutionStateStore({
    ...view.state,
    async create(row) { view.rows.set('execution', [row]) },
    async save(row) { replaceRow(view, { ...row, digestVersion: pending.digestVersion }) },
  }, projectId, pending.digestVersion)
  await executions.create({ projectId, taskId, runId, proposalRef, proposalDigest }, time)
  assertSlots(await classify(view), outstanding, 3246)

  // A guarded catch can record start later than the attempt's creation, then
  // stop before its unknown write. It has yet to append any preparation event.
  const [requested, approved] = view.events
  const proposed = sameOwnerEvent(requested, 'action-proposed', 'registered-proposal')
  const policy = sameOwnerEvent(requested, 'policy-evaluated', 'exact-approval-policy-allow')
  const started = sameOwnerEvent(requested, 'execution-started', 'reserved-before-adapter')
  view.rows.set('gateway-attempts', [{ kind: 'gateway-attempts', projectId, id: binding.executionId, revision: 1,
    digestVersion: pending.digestVersion, payload: { schemaVersion: 'gateway-attempt/v0.1', binding, phase: 'reserved',
      pendingEvents: [proposed, policy, requested, approved, started], result: null, createdAt: time } }])
  await executions.recordObservation(binding.executionId, 1, 'execution_started', '2030-01-01T00:00:01.000Z')
  assertSlots(await classify(view), outstanding, 3246)
  view.journal = await encodeJournal(view.projectId, [...view.events, proposed])
  await assert.rejects(classify(view), { code: 'corrupt-record' })
  assert.deepEqual(await persistedFiles(root), before)
})

test('a legitimate partial T5 interruption leaves every slot outstanding', async (t) => {
  const { root, generation } = await promotedAmbiguous(t)
  const view = await fixture(root, generation)
  // The reserved attempt stores the entire proposed group, including its two
  // approval repeats, even when only the first append has landed.
  const [, , proposed, policy, started] = view.events
  const pendingEvents = [proposed, policy, ...view.events.slice(0, 2), started]
  await replaceAttempt(view, 2, { pendingEvents })
  view.journal = await encodeJournal(view.projectId, view.events.slice(0, 3))
  assertSlots(await classify(view), {
    result: 'outstanding', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  }, 3246)
  const execution = await view.state.read('execution', view.binding.executionId)
  replaceRow(view, { ...execution, revision: 2,
    payload: { ...execution.payload, revision: 2, status: 'execution_started' } })
  await assert.rejects(classify(view), { code: 'corrupt-record' })
  replaceRow(view, execution)

  // An otherwise exact unknown line cannot spend the slot with this attempt shape.
  view.journal = await encodeJournal(view.projectId, view.events)
  await assert.rejects(classify(view), { code: 'corrupt-record' })
  await replaceAttempt(view, 3, { pendingEvents })
  await assert.rejects(classify(view), { code: 'corrupt-record' })
  await replaceAttempt(view, 3, { pendingEvents: [] })
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  }, 2272)
})

test('confirmed evidence alone spends one slot and a verified close retires the alternatives', async (t) => {
  const { root, generation, gateway } = await nativeSuccess(t)
  const view = await fixture(root, generation)
  const closed = await view.state.read('gateway-attempts', view.binding.executionId)
  assert.equal(closed.revision, 4)
  await replaceAttempt(view, 3, { phase: 'reserved' })

  const completeJournal = view.journal
  view.journal = await encodeJournal(view.projectId, view.events.slice(0, -1))
  assertSlots(await classify(view), {
    result: 'outstanding', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  }, 3246)

  view.journal = completeJournal
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  }, 2272)
  await replaceAttempt(view, 2, { phase: 'reserved' })
  await assert.rejects(classify(view), { code: 'corrupt-record' })

  replaceRow(view, closed)
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'retired', qualification: 'retired', terminal: 'native',
  }, 0)
  view.journal = await encodeJournal(view.projectId, view.events.slice(0, -1))
  await assert.rejects(classify(view), { code: 'corrupt-record' })

  // A later ordinary operation advances the same Run, leaving the original
  // bound checkpoint as the historical terminal evidence of the first.
  const later = { ...second, runId: first.runId }
  assert.partialDeepStrictEqual(await gateway.execute(later), { decision: 'EXECUTED', settled: 7, held: 0 })
  assertSlots(await classify(await fixture(root, generation)), {
    result: 'spent', interruption: 'retired', qualification: 'retired', terminal: 'native',
  }, 0)
})

test('distinct result IDs share one slot and foreign event bodies cannot spend it', async (t) => {
  const { root, generation } = await nativeSuccess(t)
  const view = await fixture(root, generation)
  const result = view.events.at(-1)
  assert.equal(result.observationCode, 'confirmed-success')
  for (const code of ['confirmed-failure', 'execution-unknown']) {
    const alternative = sameOwnerEvent(result, result.type, code)
    assert.notEqual(alternative.id, result.id)
    view.journal = await encodeJournal(view.projectId, [...view.events, alternative])
    await assert.rejects(classify(view), { code: 'corrupt-record' })
  }
  const preceding = view.events.slice(0, -1)
  const foreign = { ...result, subjectRef: { ...result.subjectRef, id: operationId('other-operation') } }
  for (const wrong of [
    { ...result, actorId: 'other-actor' },
    { ...result, runId: nativeRunId('other-run') },
    foreign,
    sameOwnerEvent(foreign, result.type, result.observationCode),
  ]) {
    view.journal = await encodeJournal(view.projectId, [...preceding, wrong])
    await assert.rejects(classify(view), { code: 'corrupt-record' })
  }
  view.journal = await encodeJournal(view.projectId, view.events)
  const { executionId } = view.binding
  view.rows.set('gateway-attempts', view.rows.get('gateway-attempts').filter(({ id }) => id !== executionId))
  await assert.rejects(classify(view), { code: 'corrupt-record' })
})

test('otherwise ordered completion cannot spend a slot outside the authorization time window', async (t) => {
  const { root, generation } = await nativeSuccess(t)
  const view = await fixture(root, generation)
  const [request] = await view.state.list('approval-requests')
  const { expiresAt } = request.payload
  const [authority, result] = view.events.slice(-2)
  assert.equal(authority.type, 'execution-authority-granted')
  view.journal = await encodeJournal(view.projectId, [...view.events.slice(0, -2),
    { ...authority, occurredAt: expiresAt }, { ...result, occurredAt: expiresAt }])
  await assert.rejects(classify(view), { code: 'corrupt-record' })

  const authorizedAt = '2030-01-01T00:00:01.000Z'
  const recordedAt = '2030-01-01T00:00:02.000Z'
  const run = await view.state.read('runs', view.binding.runId)
  const { appliedEvents } = run.payload
  replaceRow(view, { ...run, payload: { ...run.payload, updatedAt: recordedAt, appliedEvents: [
    ...appliedEvents.slice(0, -1), { ...appliedEvents.at(-1), occurredAt: recordedAt },
  ] } })
  // The Run and result line now follow authority, but execution still records
  // the outcome before authority existed. Later timestamps cannot make it valid.
  view.journal = await encodeJournal(view.projectId, [...view.events.slice(0, -2),
    { ...authority, occurredAt: authorizedAt }, { ...result, occurredAt: recordedAt }])
  await assert.rejects(classify(view), { code: 'corrupt-record' })
})

test('native no-effect closure requires the bound failure disposition and evidence', async (t) => {
  const root = await workspace(t)
  const options = config(root)
  options.tool.execute = async () => ({ outcome: 'no-effect', evidenceId: 'no-effect-evidence' })
  const gateway = await createActionGateway(options)
  assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'BLOCKED', held: 0, settled: 0, remaining: 10 })
  const generation = await promoteTaskStore(root, options.task.id)
  const view = await fixture(root, generation)
  const attempt = await view.state.read('gateway-attempts', view.binding.executionId)
  assert.equal(attempt.payload.result.effect, 'not-performed')
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'retired', qualification: 'retired', terminal: 'native',
  }, 0)

  const { result } = attempt.payload
  for (const invalid of [
    { ...result, evidenceRef: { id: '', revision: 1 } },
    { ...result, evidenceRef: { ...result.evidenceRef, revision: 2 } },
    { ...result, effect: 'terminal-no-retry' },
  ]) {
    await replaceAttempt(view, 4, { result: invalid })
    await assert.rejects(classify(view), { code: 'corrupt-record' })
  }
})

test('only a verified cutover member can remain held without a capacity plan', async (t) => {
  const { root, generation } = await promotedAmbiguous(t)
  const view = await fixture(root, generation)
  const unmarked = view.sourceRecords.find(({ id }) => id === operation)
  replaceRow(view, unmarked)
  await assert.rejects(classify(view), { code: 'corrupt-record' })
  const inherited = await classify(view, { inheritedHeld: new Set([operation]), inheritedJournalLength: view.events.length })
  assert.equal(inherited.outstandingBytes, 0)
  await assert.rejects(classify(view, { inheritedHeld: new Set([operationId('missing-operation')]) }), { code: 'corrupt-record' })
})

test('an exact private interruption spends only its own slot beyond an unknown result', async (t) => {
  const { root, generation } = await promotedAmbiguous(t)
  const view = await fixture(root, generation)
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  }, 2272)
  const result = view.events.at(-1)
  const interrupted = sameOwnerEvent(result, 'reconciliation-started', 'interrupted-worker-no-retry')
  view.journal = await encodeJournal(view.projectId, [...view.events, interrupted])
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'spent', qualification: 'outstanding', terminal: null,
  }, 1291)
  view.journal = await encodeJournal(view.projectId, [...view.events.slice(0, -1), interrupted, result])
  await assert.rejects(classify(view), { code: 'corrupt-record' })
})

test('R3 qualification spends after its owner result and only application retires the unused slot', async (t) => {
  const { root, generation, qualification, gateway } = await promotedAmbiguous(t, 'confirmed-no-effect')
  const kernel = await openKernel(root)
  const applied = await kernel.adjudicator.apply(kernel.issuer.issue(qualification))
  assert.partialDeepStrictEqual(await gateway.inspect(first.operationKey), { decision: 'BLOCKED', held: 0, remaining: 10 })

  const view = await fixture(root, generation)
  const prior = await view.state.read(actionAllowanceKind, taskManifestId)
  const { configuration } = projectManifest(prior, view.projectId, view.state.checksumFor)
  const allowance = createTaskAllowance(view.projectId, view.binding.taskId, configuration.task.cap, configuration)
  const originalEvents = view.events.slice(0, -1)
  const originalJournal = await encodeJournal(view.projectId, originalEvents)
  // The R3 witness hashes the actual held payload. Compute it for the marked
  // row while applying the released operation parser to the unchanged fields.
  const proof = await reconstructReconciliationSubject(view.state, { read: async () => originalJournal.toString('utf8') },
    view.projectId, first.operationKey, undefined, (row) => {
      const { auditCapacityPlan, ...payload } = row.payload
      assert.deepEqual(auditCapacityPlan, plan)
      return allowance.parseOperation({ ...row, payload })
    })
  assert.equal(proof.status, 'eligible')
  assert.equal(proof.result.subjectDigest, qualification.subjectDigest)
  assert.notEqual(proof.result.expectedState, qualification.expectedState)
  const marked = makeQualification(proof.result, generation, 'confirmed-no-effect')
  const checksum = qualificationDigest(marked)
  const qualified = {
    ...applied, revision: 1,
    payload: { ...applied.payload, phase: 'qualified', qualification: marked, qualificationDigest: checksum, appliedAt: null },
  }
  const qualificationEvent = { ...view.events.at(-1), observationCode: `${marked.outcome}:${checksum}` }
  replaceRow(view, qualified)

  view.journal = originalJournal
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  }, 2272)

  view.journal = await encodeJournal(view.projectId, [...originalEvents, qualificationEvent])
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'outstanding', qualification: 'spent', terminal: null,
  }, 981)

  replaceRow(view, { ...qualified, revision: 2, payload: { ...qualified.payload, phase: 'applied', appliedAt: applied.payload.appliedAt } })
  assertSlots(await classify(view), {
    result: 'spent', interruption: 'retired', qualification: 'spent', terminal: 'reconciliation',
  }, 0)

  view.journal = originalJournal
  await assert.rejects(classify(view), { code: 'corrupt-record' })

  replaceRow(view, qualified)
  const unknown = originalEvents.at(-1)
  assert.equal(qualificationEvent.occurredAt, unknown.occurredAt)
  view.journal = await encodeJournal(view.projectId, [...originalEvents.slice(0, -1), qualificationEvent, unknown])
  await assert.rejects(classify(view), { code: 'corrupt-record' })

  const invalid = { ...marked, expectedState: digest('wrong-history') }
  const invalidChecksum = qualificationDigest(invalid)
  replaceRow(view, { ...qualified, payload: { ...qualified.payload, qualification: invalid, qualificationDigest: invalidChecksum } })
  view.journal = await encodeJournal(view.projectId, [...originalEvents,
    { ...qualificationEvent, observationCode: `${invalid.outcome}:${invalidChecksum}` }])
  await assert.rejects(classify(view), { code: 'corrupt-record' })
})

function padInheritedJournal(journal, byteLength) {
  assert.ok(byteLength >= journal.byteLength)
  const bytes = Buffer.alloc(byteLength, 0x20)
  bytes.set(journal, byteLength - journal.byteLength)
  return bytes
}

test('journal snapshot preserves the original capacity boundary after caller detachment', async (t) => {
  const { root, generation } = await promotedAmbiguous(t)
  const view = await fixture(root, generation)
  const options = { inheritedJournalLength: 1 }
  const classified = await classify(view, options)
  assert.equal(classified.outstandingBytes, 2272)
  const maximum = auditJournalByteLimit - classified.outstandingBytes

  // Whitespace in the inherited approval line counts toward J. The state reads
  // are still pending when the caller transfers its original journal buffer.
  function classifyAndDetach(byteLength) {
    const journal = padInheritedJournal(view.journal, byteLength)
    const pending = classify(view, { ...options, journal })
    structuredClone(journal.buffer, { transfer: [journal.buffer] })
    assert.equal(journal.byteLength, 0)
    return pending
  }
  assert.deepEqual(await classifyAndDetach(maximum), classified)
  await assert.rejects(classifyAndDetach(maximum + 1), { code: 'corrupt-record' })
})

async function inheritedAndMarked(t) {
  const { gateway, root, generation } = await nativeSuccess(t)
  assert.partialDeepStrictEqual(await gateway.execute({ ...second, runId: first.runId }), { decision: 'EXECUTED', settled: 7, held: 0 })
  const view = await fixture(root, generation)
  replaceRow(view, view.sourceRecords.find(({ id }) => id === operation))
  const markedId = operationId(second.operationKey)
  const cut = view.events.findIndex(({ subjectRef }) => subjectRef.id === markedId)
  assert.ok(cut > 0)
  return { view, markedId, inherited: view.events.slice(0, cut), marked: view.events.slice(cut),
    options: { inheritedHeld: new Set([operation]), inheritedJournalLength: cut } }
}

for (const [idOwner, subjectOwner] of [['inherited', 'marked'], ['marked', 'inherited']]) {
  test(`inherited prefix rejects ${idOwner} event ID with ${subjectOwner} proposal subject`, async (t) => {
    const { view, inherited, marked, options } = await inheritedAndMarked(t)
    const result = { inherited: inherited.at(-1), marked: marked.at(-1) }
    // Both successes already have a journal ID. The unused failure ID keeps the chain duplicate-free.
    const identity = sameOwnerEvent(result[idOwner], 'execution-result-recorded', 'confirmed-failure')
    const mixed = { ...result[subjectOwner], observationCode: 'confirmed-failure', id: identity.id }
    view.journal = await encodeJournal(view.projectId, [...inherited, mixed, ...marked])
    await assert.rejects(classify(view, { ...options, inheritedJournalLength: inherited.length + 1 }), { code: 'corrupt-record' })
  })
}

test('inherited prefix charges the original bytes of an unrelated inherited line without changing slots', async (t) => {
  const { view, markedId, inherited, marked, options } = await inheritedAndMarked(t)
  const owner = await view.state.read(actionAllowanceKind, markedId)
  const attempt = await view.state.read('gateway-attempts', owner.payload.binding.executionId)
  replaceRow(view, { ...attempt, revision: 3, payload: { ...attempt.payload, phase: 'reserved' } })

  const before = await classify(view, options)
  assert.deepEqual([...before.operations], [[markedId, {
    result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  }]])
  assert.equal(before.outstandingBytes, 2272)

  const limit = auditJournalByteLimit - before.outstandingBytes
  const unrelated = { ...inherited[0], id: 'historical-artifact-observation',
    type: 'reconciliation-completed', observationCode: 'historical-completion',
    subjectRef: { kind: 'artifact', id: 'historical-artifact', revision: 1 } }
  const journal = await encodeJournal(view.projectId, [unrelated, ...inherited, ...marked])
  const withUnrelated = { ...options, inheritedJournalLength: inherited.length + 1 }
  view.journal = padInheritedJournal(journal, limit)
  assert.deepEqual(await classify(view, withUnrelated), before)
  view.journal = padInheritedJournal(journal, limit + 1)
  await assert.rejects(classify(view, withUnrelated), { code: 'corrupt-record' })
})

test('native witness rejects a closed success with its own subsequent Run block', async (t) => {
  const { root, generation } = await nativeSuccess(t)
  const view = await fixture(root, generation)
  const { projectId, taskId, runId, proposalRef } = view.binding
  const task = await view.state.read('tasks', taskId)
  const run = await view.state.read('runs', runId)
  const owner = view.sourceRecords.find(({ id }) => id === operation)
  const hash = view.state.checksumFor(owner.digestVersion)
  assert.equal(run.payload.appliedEvents.at(-1).id, 'result-' + hash(view.binding))
  const blocked = transitionRun(task.payload, run.payload, {
    type: 'block', id: 'block-' + hash(view.binding), actionRef: proposalRef,
    projectId, taskId, runId, expectedRevision: run.revision, occurredAt: run.payload.updatedAt,
  })
  assert.equal(blocked.status, 'applied')
  replaceRow(view, { ...run, revision: blocked.run.revision, payload: blocked.run })

  await t.test('the marked closed attempt invalidates the view', async () => {
    await assert.rejects(classify(view), { code: 'corrupt-record' })
  })

  await t.test('an inherited unclosed catch has neither a native closure nor R3 eligibility', async () => {
    replaceRow(view, owner)
    await replaceAttempt(view, 3, { phase: 'reserved' })
    const inherited = await classify(view, { inheritedHeld: new Set([operation]), inheritedJournalLength: view.events.length })
    assert.equal(inherited.operations.size, 0)
    assert.equal(inherited.outstandingBytes, 0)
    assert.equal(await readClosedExecution(view.state, view.binding, owner.digestVersion), null)
    const subject = await reconstructReconciliationSubject(view.state, { read: async () => view.journal.toString('utf8') },
      projectId, first.operationKey)
    assert.deepEqual(subject, { status: 'ineligible', reason: 'unsupported-prefix' })
  })
})

test('native witness accepts a later operation blocking the same Run', async (t) => {
  const { root, generation } = await nativeSuccess(t)
  const options = config(root)
  options.tool.execute = async () => ({ outcome: 'unknown' })
  const gateway = await createActionGateway(options)
  assert.partialDeepStrictEqual(await gateway.execute({ ...second, runId: first.runId }), { decision: 'UNKNOWN', held: 3 })
  const slots = await classify(await fixture(root, generation))
  assertSlots(slots, { result: 'spent', interruption: 'retired', qualification: 'retired', terminal: 'native' }, 2272)
  assert.deepEqual(slots.operations.get(operationId(second.operationKey)), {
    result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  })
})

test('confirmed-failure prefix validates the execution status and revision before the audit result', async (t) => {
  const root = await workspace(t)
  const options = config(root)
  options.tool.execute = async () => ({ outcome: 'no-effect', evidenceId: 'no-effect-evidence' })
  const gateway = await createActionGateway(options)
  assert.equal((await gateway.execute(first)).decision, 'BLOCKED')
  const generation = await promoteTaskStore(root, options.task.id)
  const view = await fixture(root, generation)
  const { executionId, runId, taskId } = view.binding
  const execution = await view.state.read('execution', executionId)
  const run = await view.state.read('runs', runId)
  const task = await view.state.read('tasks', taskId)
  const { appliedEvents } = run.payload
  assert.equal(appliedEvents.at(-1).type, 'fail')
  assert.equal(view.events.at(-1).observationCode, 'confirmed-failure')
  const created = createRun(task.payload, run.payload)
  assert.equal(created.ok, true)
  let prior = created.value
  for (const event of appliedEvents.slice(0, -1)) {
    const next = transitionRun(task.payload, prior, event)
    assert.equal(next.status, 'applied')
    prior = next.run
  }
  replaceRow(view, { ...run, revision: prior.revision, payload: prior })
  await replaceAttempt(view, 3, { phase: 'reserved' })
  view.journal = await encodeJournal(view.projectId, view.events.slice(0, -1))

  for (const [revision, status] of [[2, 'execution_started'], [3, 'failed'], [2, 'failed']]) {
    await t.test(`revision ${revision} ${status}`, async () => {
      replaceRow(view, { ...execution, revision, payload: { ...execution.payload, revision, status } })
      if (revision === 2 && status === 'failed') {
        await assert.rejects(classify(view), { code: 'corrupt-record' })
      } else {
        assertSlots(await classify(view), {
          result: 'outstanding', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
        }, 3246)
      }
    })
  }
})
