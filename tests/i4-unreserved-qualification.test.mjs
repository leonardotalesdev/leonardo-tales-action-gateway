import assert from 'node:assert/strict'
import { lstat, readFile, writeFile } from 'node:fs/promises'
import { relative } from 'node:path'
import test from 'node:test'
import { createProtectedActionGateway } from '../dist/internal/action-gateway.js'
import { operationId } from '../dist/internal/action-allowance.js'
import { auditCapacitySlots } from '../dist/internal/audit-capacity.js'
import { auditJournalByteLimit, planExecutionAuditAppend } from '../dist/internal/execution-audit.js'
import { openProtectedTaskStore } from '../dist/internal/local-store.js'
import { readProtectedAccounting } from '../dist/internal/protected-accounting.js'
import { qualificationEvent } from '../dist/internal/reconciliation-decision.js'
import { qualificationDigest, reconciliationDecisionId } from '../dist/internal/reconciliation-record.js'
import { createProtectedReconciliationQualifier } from '../dist/internal/trusted-reconciliation-host.js'
import { first, persistedFiles, second, time } from './fixture.mjs'
import { installFixtureCutover, verifyFixtureCutover } from './i2-fixture.mjs'
import { auditPath, decisionRows, journal, promotedAmbiguous } from './reconciliation-decision-fixture.mjs'
import { proofScope } from './reconciliation-process-proof-fixture.mjs'

async function inheritedAndMarkedOwners(t, paddingBytes) {
  const { root, options, calls, qualification, subject } = await promotedAmbiguous(t)
  const audit = await auditPath(root)
  const inheritedJournalLength = (await journal(root)).length
  if (paddingBytes > 0) {
    // Legal leading JSON whitespace belongs to the inherited bytes at cutover.
    await writeFile(audit, Buffer.concat([Buffer.alloc(paddingBytes, 0x20), await readFile(audit)]))
  }
  await installFixtureCutover(root, { inheritedHeld: [operationId(first.operationKey)], inheritedJournalLength })
  const gateway = await createProtectedActionGateway(options, verifyFixtureCutover)
  assert.partialDeepStrictEqual(await gateway.execute(second), { decision: 'UNKNOWN', held: 7, settled: 0 })
  assert.equal(calls.handler, 2)

  const { projectId } = qualification
  const store = await openProtectedTaskStore(root, projectId)
  const accounting = (intent) => readProtectedAccounting(store, verifyFixtureCutover, intent.operationKey)
  const other = await accounting(second)
  assert.deepEqual(other.slots, { result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null })
  assert.equal(other.outstandingBytes, auditCapacitySlots.interruption + auditCapacitySlots.qualification)
  const inherited = await accounting(first)
  assert.equal(inherited.slots, null)
  assert.equal(inherited.outstandingBytes, other.outstandingBytes)
  const event = qualificationEvent({ id: reconciliationDecisionId(qualification),
    payload: { qualification, qualificationDigest: qualificationDigest(qualification) } }, subject.subject.binding.runId)
  const append = planExecutionAuditAppend(await readFile(audit), projectId, event)
  assert.ok(append.byteLength > 0)
  return { root, options, calls, qualification, audit, accounting, other, inherited, append }
}

test('inherited T9 qualification uses only free bytes beside another owner’s reservation', { timeout: 90_000 }, async (t) => {
  // Measure the canonical appends made by both real producers before constructing the two near-full stores.
  const baseline = await inheritedAndMarkedOwners(t, 0)
  const padding = auditJournalByteLimit - baseline.other.journalBytes - baseline.other.outstandingBytes - baseline.append.byteLength
  assert.ok(padding > 0)
  for (const overflow of [0, 1]) {
    await t.test(overflow ? 'one byte over' : 'exact fit', async (st) => {
      const { root, options, calls, qualification: q, audit, accounting, other, inherited, append } =
        await inheritedAndMarkedOwners(st, padding + overflow)
      assert.equal(other.journalBytes + other.outstandingBytes + append.byteLength, auditJournalByteLimit + overflow)
      assert.ok(other.journalBytes + append.byteLength <= auditJournalByteLimit)
      const { requestId, operationKey, evidenceRef, actorId, subjectDigest, expectedState } = q
      const request = { requestId, operationKey, evidenceRef }
      const finding = { status: q.outcome, binding: { requestId, actorId, evidenceRef, subjectDigest, expectedState },
        evidenceDigest: q.evidenceDigest, qualifiedAt: q.qualifiedAt, ...q.proof }
      let resolutions = 0
      const controller = await createProtectedReconciliationQualifier({ directory: root, taskId: options.task.id, host: {
        actorId, now: () => time, async resolveEvidence(context) {
          resolutions++
          assert.equal(context.subject.subjectDigest, subjectDigest)
          assert.equal(context.subject.expectedState, expectedState)
          return finding
        },
      } }, verifyFixtureCutover)
      const before = await persistedFiles(root)
      const priorCalls = { ...calls }
      const result = await controller.qualify(request)
      assert.deepEqual(result, overflow ? { status: 'refused', code: 'audit-capacity-exhausted' } : { status: 'qualified' })
      assert.equal(resolutions, 1)
      assert.deepEqual(calls, priorCalls)
      const rows = await decisionRows(root)
      assert.equal(rows.length, 1)
      const [row] = rows
      assert.partialDeepStrictEqual(row.envelope.record, {
        id: reconciliationDecisionId(q), revision: 1, payload: { phase: 'qualified', qualification: q, appliedAt: null },
      })
      const auditFile = relative(root, audit)
      const expectedJournal = overflow ? before[auditFile] : Buffer.concat([before[auditFile], append.appendBytes])
      const expectedFiles = { ...before, [auditFile]: expectedJournal, [relative(root, row.path)]: await readFile(row.path) }
      assert.deepEqual(await persistedFiles(root), expectedFiles)
      const expectedInherited = { ...inherited, journalBytes: expectedJournal.byteLength }
      const expectedOther = { ...other, journalBytes: expectedJournal.byteLength }
      assert.deepEqual(await accounting(first), expectedInherited)
      assert.deepEqual(await accounting(second), expectedOther)
      if (!overflow) assert.equal(expectedJournal.byteLength + other.outstandingBytes, auditJournalByteLimit)
      const journalInode = (await lstat(audit)).ino
      const decisionInode = (await lstat(row.path)).ino
      const scope = await proofScope(st)
      const worker = scope.spawn(new URL('./i4-qualification-worker.mjs', import.meta.url),
        [root, JSON.stringify({ request, finding })])
      assert.notEqual(worker.pid, process.pid)
      assert.deepEqual(await worker.result(), { receipt: result, resolverCalls: 1 })
      assert.equal((await lstat(audit)).ino, journalInode)
      assert.equal((await lstat(row.path)).ino, decisionInode)
      assert.deepEqual(await persistedFiles(root), expectedFiles)
      assert.deepEqual(await accounting(first), expectedInherited)
      assert.deepEqual(await accounting(second), expectedOther)
      assert.deepEqual(calls, priorCalls)

      if (!overflow) await st.test('T10 re-attests at logical full and replays a lost acknowledgement at the same limit', async () => {
        const start = (options) => scope.spawn(new URL('./i4-application-worker.mjs', import.meta.url),
          [root, JSON.stringify({ attestation: { request, finding }, ...options })])
        const applying = start({ mode: 'lose-ack' })
        const pending = await applying.next('durable-without-acknowledgement', 'result')
        assert.equal(pending.type, 'durable-without-acknowledgement')
        assert.equal(pending.resolverCalls, 1)
        await applying.kill()
        const appliedRows = await decisionRows(root)
        assert.equal(appliedRows.length, 1)
        assert.partialDeepStrictEqual(appliedRows[0].envelope.record, {
          id: row.envelope.record.id, revision: 2, payload: { phase: 'applied', qualification: q },
        })
        const appliedFiles = { ...expectedFiles, [relative(root, row.path)]: await readFile(row.path) }
        assert.deepEqual(await persistedFiles(root), appliedFiles)
        const replay = start({ failCallbacks: true })
        assert.notEqual(replay.pid, applying.pid)
        assert.deepEqual(await replay.result(), {
          receipt: { status: 'replayed', ...request, outcome: 'reconciled-effect' }, resolverCalls: 0, clockCalls: 0,
        })
        const totals = { cap: 10, held: 3, settled: 4, remaining: 3 }
        assert.partialDeepStrictEqual(await accounting(first), { totals, slots: null,
          journalBytes: expectedJournal.byteLength, outstandingBytes: other.outstandingBytes })
        assert.deepEqual(await accounting(second), { ...expectedOther, totals })
        assert.equal((await lstat(audit)).ino, journalInode)
        assert.deepEqual(await persistedFiles(root), appliedFiles)
        assert.deepEqual(calls, priorCalls)
      })
    })
  }
})
