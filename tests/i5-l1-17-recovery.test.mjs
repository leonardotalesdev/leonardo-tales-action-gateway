import assert from 'node:assert/strict'
import { lstat, unlink } from 'node:fs/promises'
import { relative } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import { first, persistedFiles } from './fixture.mjs'
import { decisionRows, makeQualification } from './reconciliation-decision-fixture.mjs'
import {
  allowance, assertDecision, assertEntries, assertOnlyDecisionAndEventChanged, copyActivatedScope,
  prepareAmbiguous, proofConfig, proofRequest, proofScope, proofTimeout, writerPath,
} from './reconciliation-process-proof-fixture.mjs'

async function resolveInProcess(scope, qualification, options) {
  const worker = await scope.start({ outcome: qualification.outcome, ...options })
  assert.ok(worker.ready, JSON.stringify(worker.openingReceipt))
  worker.send({ type: 'start' })
  const observed = await worker.next('assessed', 'result')
  assert.equal(observed.type, 'assessed')
  const { actorId, requestId, evidenceRef, subjectDigest, expectedState, storeGeneration, attemptId, executionIdentity } = qualification
  assert.partialDeepStrictEqual(observed.context, { requestId, actorId, evidenceRef,
    subject: { operationKey: first.operationKey, subjectDigest, expectedState, storeGeneration, attemptId, executionIdentity } })
  assert.deepEqual(observed.assessment, {
    status: qualification.outcome, qualifiedAt: qualification.qualifiedAt, evidenceDigest: qualification.evidenceDigest,
    binding: { requestId, actorId, evidenceRef, subjectDigest, expectedState }, ...qualification.proof,
  })
  worker.send({ type: 'release', epoch: 1 })
  return worker
}

const held = [4, 0, 6]
const cases = [
  { cut: 'a crash before application', outcome: 'confirmed-no-effect', terminal: [0, 0, 10], reason: 'reconciled-no-effect' },
  { cut: 'a lost acknowledgement', outcome: 'confirmed-effect', terminal: [0, 4, 6], reason: 'reconciled-effect' },
]

for (const { cut, outcome, terminal, reason } of cases) {
  test('R2 and activated R3 recover identically after ' + cut, { timeout: proofTimeout }, async (t) => {
    const legacy = await proofScope(t)
    const { generation, subject } = await prepareAmbiguous(legacy)
    const enabled = await copyActivatedScope(t, legacy, generation)
    const qualification = makeQualification(subject, generation, outcome)
    const receipt = { ...proofRequest, outcome: reason }
    for (const [manifestRevision, scope] of [[2, legacy], [3, enabled]]) {
      await t.test('manifest revision ' + manifestRevision, async () => {
        const { root } = scope
        const gateway = await createActionGateway(proofConfig(scope))
        const checkDecision = (revision, eventCount) => assertDecision(root, { manifestRevision, revision, eventCount, qualification })
        await checkDecision(0, 0)
        assert.deepEqual(await allowance(gateway), held)
        await assertEntries(scope, [first])
        const original = await persistedFiles(root)
        const interrupted = cut === 'a crash before application'
        const writer = await resolveInProcess(scope, qualification, interrupted ? { pauseClock: 2 } : { loseAcknowledgement: true })
        const barrier = interrupted ? 'writer-held' : 'durable-without-acknowledgement'
        assert.deepEqual(await writer.next(barrier, 'result'), {
          type: barrier, resolverCalls: 1, clockCalls: 2, installs: interrupted ? [1] : [1, 2],
        })
        await checkDecision(interrupted ? 1 : 2, 1)
        await writer.kill()
        assert.ok(writer.trace().phases.every(({ type }) => type !== 'result'))

        if (interrupted) {
          const locks = await Promise.all((manifestRevision === 3 ? ['state', 'audit'] : ['state']).map(area => writerPath(root, area)))
          for (const lock of locks) assert.ok((await lstat(lock)).isFile())
          const fenced = await persistedFiles(root)
          const blocked = await scope.start({ failResolver: true, failClock: true })
          assert.deepEqual(blocked.openingReceipt, {
            receipt: { status: 'refused', code: 'store-busy' }, resolverCalls: 0, clockCalls: 0, installs: [],
          })
          assert.deepEqual(await persistedFiles(root), fenced)
          // The fixture reaped the sole writer. Remove exactly its locks to model manual recovery.
          for (const lock of locks) await unlink(lock)
          assert.deepEqual(await allowance(gateway), held)
          const pending = await persistedFiles(root)
          const changes = { evidenceDigest: digest('a different dossier') }
          const conflicting = await resolveInProcess(scope, { ...qualification, ...changes }, { changes })
          assert.deepEqual(await conflicting.result(), {
            receipt: { status: 'refused', code: 'request-conflict' }, resolverCalls: 1, clockCalls: 0, installs: [],
          })
          await checkDecision(1, 1)
          assert.deepEqual(await allowance(gateway), held)
          assert.deepEqual(await persistedFiles(root), pending)
          await assertEntries(scope, [first])

          const resumed = await resolveInProcess(scope, qualification)
          assert.notEqual(resumed.pid, writer.pid)
          assert.deepEqual(await resumed.result(), {
            receipt: { status: 'applied', ...receipt }, resolverCalls: 1, clockCalls: 2, installs: [2],
          })
          const [row] = await decisionRows(root)
          const key = relative(root, row.path)
          const applied = await persistedFiles(root)
          assert.deepEqual(applied, { ...pending, [key]: applied[key] })
        }

        await checkDecision(2, 1)
        assert.deepEqual(await allowance(gateway), terminal)
        await assertEntries(scope, [first])
        const applied = await persistedFiles(root)
        await assertOnlyDecisionAndEventChanged(root, original, applied)
        const replay = await scope.start({ failResolver: true, failClock: true })
        assert.notEqual(replay.pid, writer.pid)
        replay.send({ type: 'start' })
        assert.deepEqual(await replay.result(), {
          receipt: { status: 'replayed', ...receipt }, resolverCalls: 0, clockCalls: 0, installs: [],
        })
        await checkDecision(2, 1)
        assert.deepEqual(await allowance(gateway), terminal)
        assert.deepEqual(await persistedFiles(root), applied)
        await assertEntries(scope, [first])
      })
    }
  })
}
