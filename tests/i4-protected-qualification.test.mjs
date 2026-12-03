import assert from 'node:assert/strict'
import { lstat, readFile, writeFile } from 'node:fs/promises'
import { relative } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { createProtectedActionGateway } from '../dist/internal/action-gateway.js'
import { completionReservationBytes } from '../dist/internal/audit-capacity.js'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import { auditJournalByteLimit, createExecutionAuditStore, planExecutionAuditAppend } from '../dist/internal/execution-audit.js'
import { openProtectedTaskStore } from '../dist/internal/local-store.js'
import { readProtectedAccounting } from '../dist/internal/protected-accounting.js'
import { qualificationEvent } from '../dist/internal/reconciliation-decision.js'
import { qualificationDigest, reconciliationDecisionId } from '../dist/internal/reconciliation-record.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { promoteTaskStore } from '../dist/internal/store-promotion.js'
import { createTaskRunStore } from '../dist/internal/task-run-store.js'
import { transitionRun } from '../dist/internal/task-run.js'
import { createProtectedReconciliationQualifier } from '../dist/internal/trusted-reconciliation-host.js'
import { first, persistedFiles, records, second, time } from './fixture.mjs'
import { installFixtureCutover, verifyFixtureCutover } from './i2-fixture.mjs'
import { auditPath, decisionRows, journal, openHistory } from './reconciliation-decision-fixture.mjs'
import { assertEntries, proofConfig, proofRequest, proofScope, proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const workerUrl = new URL('./i2-durability-worker.mjs', import.meta.url)
const busy = { status: 'refused', code: 'store-busy' }

function assessment({ requestId, actorId, evidenceRef, subject }) {
  return {
    status: 'confirmed-no-effect',
    binding: { requestId, actorId, evidenceRef, subjectDigest: subject.subjectDigest, expectedState: subject.expectedState },
    evidenceDigest: digest('synthetic-dossier'), qualifiedAt: time,
    effectAbsentDigest: digest('synthetic-absence'), attemptFinalityDigest: digest('synthetic-finality'),
  }
}

async function markedUnknown(t, inheritedPadding = 0) {
  const scope = await proofScope(t)
  const { root } = scope
  const options = proofConfig(scope)
  const released = await createActionGateway({ ...options, review: async () => 'PENDING' })
  assert.equal((await released.execute(first)).decision, 'APPROVAL_REQUIRED')
  if (inheritedPadding > 0) {
    const path = await auditPath(root)
    const request = await readFile(path)
    // JSON whitespace is part of the inherited bytes from promotion onward.
    await writeFile(path, Buffer.concat([Buffer.alloc(inheritedPadding, 0x20), request]))
  }
  const generation = await promoteTaskStore(root, options.task.id)
  await installFixtureCutover(root, { inheritedJournalLength: (await journal(root)).length })
  const gateway = await createProtectedActionGateway(options, verifyFixtureCutover)
  const original = await gateway.execute(first)
  assert.partialDeepStrictEqual(original, { decision: 'UNKNOWN', held: 4, settled: 0, remaining: 6 })
  await assertEntries(scope, [first])
  const { projectId } = taskStoreIdentity(options.task.id)
  const store = await openProtectedTaskStore(root, projectId)
  const accounting = () => readProtectedAccounting(store, verifyFixtureCutover, first.operationKey)
  const balance = await accounting()
  assert.partialDeepStrictEqual(balance, { outstandingBytes: 2272, slots: {
    result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null,
  } })
  const qualifier = (resolveEvidence) => createProtectedReconciliationQualifier({
    directory: root, taskId: options.task.id, host: { actorId: 'trusted-resolver', now: () => time, resolveEvidence },
  }, verifyFixtureCutover)
  return { scope, root, gateway, original, store, projectId, generation, accounting, balance, qualifier }
}

test('I4 audit contention preserves exactly one qualified revision and the original UNKNOWN attempt', { timeout: proofTimeout }, async (t) => {
  const control = await markedUnknown(t)
  const controlJournal = await readFile(await auditPath(control.root))
  assert.equal((await journal(control.root)).at(-1).event.observationCode, 'execution-unknown')
  const beforeResultBytes = controlJournal.lastIndexOf(0x0a, controlJournal.length - 2) + 1
  // Leave room for an exact admission and its entire completion reservation.
  const inheritedPadding = auditJournalByteLimit - beforeResultBytes - completionReservationBytes
  assert.ok(inheritedPadding > 0)
  await control.scope.close()
  const { scope, root, store, projectId, qualifier, gateway, original, accounting, balance, generation } = await markedUnknown(t, inheritedPadding)
  const [attempt] = await records(root, 'gateway-attempts')
  const [run] = await records(root, 'runs')
  const audit = await auditPath(root)
  const originalJournal = await readFile(audit)
  const originalFiles = await persistedFiles(root)
  const stateLock = await writerPath(root, 'state')
  const auditLock = await writerPath(root, 'audit')
  const contexts = []
  let holder
  let contend = true

  // The independent process holds the actual audit writer after syncing its
  // temporary file. Its injected EIO discards that file before any rename.
  async function holdAudit() {
    holder = scope.spawn(workerUrl, [root, JSON.stringify({ mode: 'hold-audit', projectId,
      attemptPath: attempt.path, completionLine: 'unpublished test probe' })])
    assert.notEqual(holder.pid, process.pid)
    const message = await holder.next('audit-held', 'result')
    assert.equal(message.type, 'audit-held', JSON.stringify(message))
    assert.ok((await lstat(auditLock)).isFile())
  }
  async function releaseAudit() {
    holder.send({ type: 'continue' })
    assert.partialDeepStrictEqual(await holder.result(), { code: 'EIO', injected: 1 })
  }
  async function resolveEvidence(context) {
    contexts.push(context)
    // Acquire both writers independently while the resolver is executing.
    await store.exclusive(verifyFixtureCutover, async () => {
      assert.ok((await lstat(stateLock)).isFile())
      assert.ok((await lstat(auditLock)).isFile())
    })
    if (contend) await holdAudit()
    return assessment(context)
  }

  const controller = await qualifier(resolveEvidence)
  await holdAudit()
  assert.deepEqual(await controller.qualify(proofRequest), busy)
  assert.deepEqual(contexts, [])
  assert.deepEqual(await decisionRows(root), [])
  await releaseAudit()
  assert.deepEqual(await persistedFiles(root), originalFiles)

  assert.deepEqual(await controller.qualify(proofRequest), busy)
  assert.equal(contexts.length, 1)
  assert.ok((await lstat(auditLock)).isFile())
  await assert.rejects(lstat(stateLock), { code: 'ENOENT' })
  assert.deepEqual(await readFile(audit), originalJournal)
  const rows = await decisionRows(root)
  assert.equal(rows.length, 1)
  const [row] = rows
  assert.partialDeepStrictEqual(row.envelope.record, { revision: 1, payload: {
    phase: 'qualified', appliedAt: null, runRevisionAtQualification: run.envelope.record.revision,
    qualification: { ...proofRequest, storeGeneration: generation, attemptId: attempt.envelope.record.id,
      subjectDigest: contexts[0].subject.subjectDigest, expectedState: contexts[0].subject.expectedState,
      outcome: 'confirmed-no-effect', proof: { effectAbsentDigest: digest('synthetic-absence'),
        attemptFinalityDigest: digest('synthetic-finality') } },
  } })
  const qualifiedInode = (await lstat(row.path)).ino
  await releaseAudit()
  const qualifiedFiles = { ...originalFiles, [relative(root, row.path)]: await readFile(row.path) }
  assert.deepEqual(await persistedFiles(root), qualifiedFiles)
  assert.deepEqual(await accounting(), balance)
  assert.deepEqual(await gateway.inspect(first.operationKey), original)
  assert.deepEqual(await gateway.execute(first), { ...original, replayed: true })
  await assertEntries(scope, [first])

  const changed = await qualifier(async (context) => ({ ...assessment(context), evidenceDigest: digest('changed-dossier') }))
  assert.deepEqual(await changed.qualify(proofRequest), { status: 'refused', code: 'request-conflict' })
  assert.deepEqual(await persistedFiles(root), qualifiedFiles)
  const reopened = await qualifier(resolveEvidence)
  assert.deepEqual(await reopened.qualify(proofRequest), busy)
  await releaseAudit()
  contend = false
  const expectedEvent = qualificationEvent(row.envelope.record, run.envelope.record.id)
  const plan = planExecutionAuditAppend(originalJournal, projectId, expectedEvent)
  assert.ok(plan.byteLength > 0 && plan.byteLength <= 1291)
  const free = auditJournalByteLimit - originalJournal.length - balance.outstandingBytes
  assert.ok(free >= 0 && free < plan.byteLength, 'qualification must use its own reservation')
  assert.equal((await reopened.qualify(proofRequest)).status, 'qualified')
  assert.deepEqual(contexts, Array(3).fill(contexts[0]))
  assert.equal((await lstat(row.path)).ino, qualifiedInode)
  const appended = Buffer.concat([originalJournal, plan.appendBytes])
  const auditFile = relative(root, audit)
  assert.deepEqual(await persistedFiles(root), { ...qualifiedFiles, [auditFile]: appended })
  assert.deepEqual((await journal(root)).filter(({ event }) => event.type === 'reconciliation-decision-qualified'), [plan.envelope])
  const remainingReservation = balance.outstandingBytes - 1291
  assert.equal(remainingReservation, 981)
  const spent = { ...balance, journalBytes: appended.length, outstandingBytes: remainingReservation,
    slots: { ...balance.slots, qualification: 'spent' } }
  assert.deepEqual(await accounting(), spent)
  assert.deepEqual(await gateway.execute(first), { ...original, replayed: true })
  await assertEntries(scope, [first])

  const replayInode = (await lstat(audit)).ino
  const worker = scope.spawn(new URL('./i4-qualification-worker.mjs', import.meta.url),
    [root, JSON.stringify({ request: proofRequest, finding: assessment(contexts[0]) })])
  assert.notEqual(worker.pid, process.pid)
  assert.deepEqual(await worker.result(), { receipt: { status: 'qualified' }, resolverCalls: 1 })
  assert.equal((await lstat(audit)).ino, replayInode)
  assert.equal((await lstat(row.path)).ino, qualifiedInode)
  assert.deepEqual(await persistedFiles(root), { ...qualifiedFiles, [auditFile]: appended })
  assert.deepEqual(await accounting(), spent)
  await assertEntries(scope, [first])
})

test('I4 revalidates the observed Run after a resolver returns a previously exact assessment', { timeout: proofTimeout }, async (t) => {
  const { scope, root, qualifier, projectId } = await markedUnknown(t)
  const { state } = await openHistory(root)
  let afterExtension
  const controller = await qualifier(async (context) => {
    const result = assessment(context)
    await state.exclusive(async (port) => {
      const workflow = createTaskRunStore(port, projectId)
      const { task } = await workflow.loadTask(context.subject.taskId)
      const run = await workflow.loadRun(context.subject.runId)
      const next = transitionRun(task, run, {
        id: 'authorized-test-extension', type: 'reconcile', projectId, taskId: task.id, runId: run.id,
        expectedRevision: run.revision, blockedRevision: run.revision, actionRef: run.pendingActionRef,
        resolution: 'resolved', resolutionRef: { id: 'external-resolution', revision: 1 }, occurredAt: time,
      })
      assert.equal(next.status, 'applied')
      await workflow.saveRun(next.run, run.revision)
    })
    afterExtension = await persistedFiles(root)
    return result
  })
  const result = await controller.qualify(proofRequest)
  assert.deepEqual(result, { status: 'refused', code: 'stale-state' })
  assert.deepEqual(await decisionRows(root), [])
  assert.deepEqual(await persistedFiles(root), afterExtension)
  await assertEntries(scope, [first])
})

test('I4 refuses an orphan qualification event for the observed owner before creating revision one', { timeout: proofTimeout }, async (t) => {
  const { scope, root, projectId, qualifier } = await markedUnknown(t)
  const { audit } = await openHistory(root)
  const events = createExecutionAuditStore(audit, projectId)
  const before = await persistedFiles(root)
  const auditFile = relative(root, await auditPath(root))
  let appended
  const controller = await qualifier(async (context) => {
    const finding = assessment(context)
    const { subject, actorId } = context
    const { taskId, attemptId, executionIdentity, storeGeneration, subjectDigest, expectedState } = subject
    const qualification = { ...proofRequest, projectId, taskId, actorId, attemptId, executionIdentity,
      storeGeneration, subjectDigest, expectedState, evidenceDigest: finding.evidenceDigest, qualifiedAt: time,
      outcome: finding.status, proof: { effectAbsentDigest: finding.effectAbsentDigest, attemptFinalityDigest: finding.attemptFinalityDigest } }
    const event = qualificationEvent({ id: reconciliationDecisionId(qualification),
      payload: { qualification, qualificationDigest: qualificationDigest(qualification) } }, subject.runId)
    // Install just the matching event on the real chain, with no qualification row.
    await events.append(event)
    appended = await readFile(await auditPath(root))
    return finding
  })
  assert.deepEqual(await controller.qualify(proofRequest), { status: 'refused', code: 'corrupt-storage' })
  assert.ok(appended.length > before[auditFile].length)
  assert.deepEqual(appended.subarray(0, before[auditFile].length), before[auditFile])
  assert.deepEqual(await persistedFiles(root), { ...before, [auditFile]: appended })
  assert.deepEqual(await decisionRows(root), [])
  await assertEntries(scope, [first])
})

test('I4 accepts a lawful journal extension from another operation during resolution', { timeout: proofTimeout }, async (t) => {
  const { scope, root, projectId, qualifier, gateway, original, accounting, balance } = await markedUnknown(t)
  const pending = await createProtectedActionGateway({ ...proofConfig(scope), review: async () => 'PENDING' }, verifyFixtureCutover)
  const before = await journal(root)
  let afterRequest
  const controller = await qualifier(async (context) => {
    const finding = assessment(context)
    assert.equal((await pending.execute(second)).decision, 'APPROVAL_REQUIRED')
    const history = await journal(root)
    assert.deepEqual(history.slice(0, before.length), before)
    assert.deepEqual(history.slice(before.length).map(({ event }) => event.observationCode), ['exact-action-requested'])
    afterRequest = await persistedFiles(root)
    return finding
  })
  assert.deepEqual(await controller.qualify(proofRequest), { status: 'qualified' })
  const rows = await decisionRows(root)
  assert.equal(rows.length, 1)
  const [row] = rows
  const { record } = row.envelope
  assert.partialDeepStrictEqual(record, { revision: 1, payload: { phase: 'qualified', appliedAt: null } })
  const runId = before.at(-1).event.runId
  const auditFile = relative(root, await auditPath(root))
  const plan = planExecutionAuditAppend(afterRequest[auditFile], projectId, qualificationEvent(record, runId))
  assert.ok(plan.byteLength > 0)
  assert.deepEqual(await persistedFiles(root), { ...afterRequest, [relative(root, row.path)]: await readFile(row.path),
    [auditFile]: Buffer.concat([afterRequest[auditFile], plan.appendBytes]) })
  assert.partialDeepStrictEqual(await accounting(), { totals: balance.totals, outstandingBytes: 981,
    slots: { ...balance.slots, qualification: 'spent' } })
  assert.deepEqual(await gateway.execute(first), { ...original, replayed: true })
  await assertEntries(scope, [first])
})
