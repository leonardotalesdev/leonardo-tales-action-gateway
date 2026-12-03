import assert from 'node:assert/strict'
import { execFile } from 'node:child_process'
import { lstat, mkdir, readFile, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { promisify } from 'node:util'
import { createActionGateway } from '../dist/index.js'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import { promoteTaskStore } from '../dist/internal/store-promotion.js'
import { transitionRun } from '../dist/internal/task-run.js'
import { createTaskRunStore } from '../dist/internal/task-run-store.js'
import { config, first, legacyIntent, persistedFiles, records, second } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { decisionRows, makeQualification, openHistory, readSubject } from './reconciliation-decision-fixture.mjs'
import { allowance, assertDecision, assertEntries, assertOnlyDecisionAndEventChanged, copyActivatedScope,
  proofConfig, proofRequest, proofScope, proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const bounds = { timeout: proofTimeout }

// Each call reopens the public host in a fresh process. At the resolver IPC barrier both writers must be free.
async function reconcile(scope, options) {
  const worker = await scope.start(options)
  if (worker.openingReceipt) return worker.openingReceipt
  worker.send({ type: 'start' })
  const message = await worker.next('assessed', 'result')
  if (message.type === 'result') return worker.result(message)
  for (const area of ['state', 'audit']) await assert.rejects(lstat(await writerPath(scope.root, area)), { code: 'ENOENT' })
  worker.send({ type: 'release', epoch: 1 })
  return { ...await worker.result(), context: message.context, assessment: message.assessment }
}

async function extendHistoricalRun(root, qualification, locale) {
  const { state, projectId } = await openHistory(root, locale)
  const [decision] = await decisionRows(root)
  const { runRevisionAtQualification } = decision.envelope.record.payload
  await state.exclusive(async (port) => {
    const workflow = createTaskRunStore(port, projectId)
    const { task } = await workflow.loadTask(qualification.taskId)
    const attempt = await port.read('gateway-attempts', qualification.attemptId)
    const run = await workflow.loadRun(attempt.payload.binding.runId)
    assert.equal(run.revision, runRevisionAtQualification)
    assert.equal(run.status, 'blocked')
    const extension = transitionRun(task, run, {
      id: 'later-authorized-run-resolution', type: 'reconcile', projectId, taskId: task.id, runId: run.id,
      expectedRevision: run.revision, blockedRevision: run.revision, occurredAt: run.updatedAt,
      actionRef: run.pendingActionRef, resolution: 'resolved', resolutionRef: { id: 'external-resolution', revision: 1 },
    })
    assert.equal(extension.status, 'applied')
    const saved = await workflow.saveRun(extension.run, run.revision)
    assert.equal(saved.status, 'paused')
    assert.equal(saved.revision, runRevisionAtQualification + 1)
    assert.deepEqual(saved.appliedEvents.slice(0, -1), run.appliedEvents)
  })
}

test('L1-17 one Swedish R1 lineage retains its exact witness in R2 and R3', bounds, async (t) => {
  const legacy = await proofScope(t)
  const { files, locale } = JSON.parse(await readFile(new URL('./fixtures/v0.1.0-sv-SE.json', import.meta.url), 'utf8'))
  assert.equal(locale, 'sv-SE')
  for (const [name, bytes] of Object.entries(files)) {
    const path = join(legacy.root, name)
    await mkdir(dirname(path), { recursive: true, mode: 0o700 })
    await writeFile(path, bytes, { mode: 0o600 })
  }
  const options = { ...proofConfig(legacy), legacyDigestLocale: locale }
  const intent = legacyIntent(second)
  assert.equal((await (await createActionGateway(options)).execute(intent)).decision, 'UNKNOWN')
  const r1 = await readSubject(legacy.root, second.operationKey, locale)
  const generation = await promoteTaskStore(legacy.root, options.task.id, locale)
  const r2 = await readSubject(legacy.root, second.operationKey, locale)
  assert.deepEqual(r2.subject, r1.subject)
  assert.equal(r2.subject.digestVersion, 'legacy-v0.1')
  assert.equal(r2.subjectDigest, r1.subjectDigest)
  assert.equal(r2.expectedState, digest({ domain: 'action-gateway/reconciliation-state/v2', manifestRevision: 2,
    storeGeneration: generation, historicalState: r1.expectedState }))
  const q = makeQualification(r2, generation)
  const { requestId, operationKey, evidenceRef, actorId, subjectDigest, expectedState } = q
  const request = { requestId, operationKey, evidenceRef }
  const enabled = await copyActivatedScope(t, legacy, generation, locale)
  const binding = { requestId, actorId, subjectDigest, expectedState, evidenceRef }
  let legacyContext, legacyDecision

  for (const [revision, scope] of [[2, legacy], [3, enabled]]) {
    const { root } = scope
    const workerOptions = { request, ambient: 'en_US.UTF-8', ...(revision === 2 ? { legacyDigestLocale: locale } : {}) }
    await t.test('R' + revision + ' refuses missing or wrong historical locale before callbacks', async () => {
      const manifest = (await records(root, 'action-allowance')).find(({ envelope }) => envelope.record.id === 'task-allowance')
      const original = await readFile(manifest.path)
      for (const [bad, code] of [[undefined, 'legacy-locale-required'], ['en-US', 'corrupt-storage']]) {
        if (revision === 3) {
          const payload = { ...manifest.envelope.record.payload }
          if (bad === undefined) delete payload.legacyDigestLocale
          else payload.legacyDigestLocale = bad
          await replaceFixtureRecord(manifest, { payload })
        }
        const before = await persistedFiles(root)
        const actual = await reconcile(scope, { request, ambient: 'sv_SE.UTF-8', failResolver: true, failClock: true,
          legacyDigestLocale: revision === 2 ? bad : locale })
        assert.deepEqual(actual, { receipt: { status: 'refused', code }, resolverCalls: 0, clockCalls: 0, installs: [] })
        assert.deepEqual(await persistedFiles(root), before)
      }
      if (revision === 3) await writeFile(manifest.path, original)
      await assertEntries(scope, [second])
    })
    await t.test('R' + revision + ' refuses another evidence revision without changing the held balance', async () => {
      const before = await persistedFiles(root)
      const bad = await reconcile(scope, { ...workerOptions, changes: { binding: { ...binding,
        evidenceRef: { ...evidenceRef, revision: evidenceRef.revision + 1 } } } })
      assert.deepEqual(bad.receipt, { status: 'refused', code: 'evidence-mismatch' })
      assert.deepEqual([bad.resolverCalls, bad.clockCalls, bad.installs], [1, 0, []])
      assert.deepEqual(await allowance(await createActionGateway({ ...proofConfig(scope), legacyDigestLocale: locale }), operationKey), [3, 4, 3])
      assert.deepEqual(await persistedFiles(root), before)
      await assertEntries(scope, [second])
    })
    await t.test('R' + revision + ' applies the original evidence and replays across a later authorized Run revision', async () => {
      const before = await persistedFiles(root)
      const applied = await reconcile(scope, workerOptions)
      const receipt = { ...request, status: 'applied', outcome: 'reconciled-effect' }
      assert.deepEqual(applied.receipt, receipt)
      assert.deepEqual([applied.resolverCalls, applied.clockCalls, applied.installs], [1, 2, [1, 2]])
      assert.partialDeepStrictEqual(applied.context, { requestId, evidenceRef, actorId, subject: {
        operationKey, storeGeneration: generation, attemptId: q.attemptId, executionIdentity: q.executionIdentity,
        subjectDigest, expectedState, digestVersion: 'legacy-v0.1', runId: r1.subject.binding.runId,
      } })
      await assertDecision(root, { revision: 2, qualification: q, eventCount: 1, manifestRevision: revision })
      await assertOnlyDecisionAndEventChanged(root, before, await persistedFiles(root))
      const [row] = await decisionRows(root)
      if (revision === 2) { legacyContext = applied.context; legacyDecision = row.envelope }
      else { assert.deepEqual(applied.context, legacyContext); assert.deepEqual(row.envelope, legacyDecision) }

      await extendHistoricalRun(root, q, locale)
      const extended = await persistedFiles(root)
      const replay = await reconcile(scope, { ...workerOptions, failClock: true, failResolver: true })
      assert.deepEqual(replay, { receipt: { ...receipt, status: 'replayed' }, resolverCalls: 0, clockCalls: 0, installs: [] })
      const gateway = await createActionGateway({ ...proofConfig(scope), legacyDigestLocale: locale })
      assert.deepEqual(await allowance(gateway, operationKey), [0, 7, 3])
      assert.deepEqual(await persistedFiles(root), extended)
      await assertEntries(scope, [second])
    })
  }
})

test('L1-17 a crashed reserved attempt is ineligible in both the original R2 and activated R3', bounds, async (t) => {
  const legacy = await proofScope(t)
  const { root } = legacy
  const child = fileURLToPath(new URL('./worker.mjs', import.meta.url))
  await assert.rejects(promisify(execFile)(process.execPath, [child, root, 'crash'],
    { timeout: 8000, killSignal: 'SIGKILL', env: { ...process.env, NODE_OPTIONS: '' } }), { code: 77, signal: null, stderr: '' })
  const generation = await promoteTaskStore(root, config(root).task.id)
  const captured = await readSubject(root)
  assert.equal(captured.observedPrefix, 'reserved')
  const enabled = await copyActivatedScope(t, legacy, generation)
  for (const [revision, scope] of [[2, legacy], [3, enabled]]) {
    const before = await persistedFiles(scope.root)
    const actual = await reconcile(scope, { request: proofRequest, failResolver: true, failClock: true })
    assert.deepEqual(actual, { receipt: { status: 'refused', code: 'ineligible' }, resolverCalls: 0, clockCalls: 0, installs: [] })
    await assertDecision(scope.root, { revision: 0, eventCount: 0, manifestRevision: revision })
    const gateway = await createActionGateway(config(scope.root))
    assert.deepEqual(await allowance(gateway), [4, 0, 6])
    assert.partialDeepStrictEqual(await gateway.execute(first), { decision: 'UNKNOWN', replayed: true })
    assert.equal(await readFile(join(scope.root, 'effects'), 'utf8'), '4\n')
    assert.deepEqual(await persistedFiles(scope.root), before)
  }
})
