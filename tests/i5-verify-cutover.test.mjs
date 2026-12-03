import assert from 'node:assert/strict'
import { copyFile, readFile, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { operationId } from '../dist/internal/action-allowance.js'
import { createProtectedActionGateway } from '../dist/internal/action-gateway.js'
import { computeSnapshotChecksum, createLegacySnapshotChecksum } from '../dist/internal/digest.js'
import { encodeExecutionAuditLine, readExecutionAuditBytes } from '../dist/internal/execution-audit.js'
import { actionAllowanceKind, openProtectedTaskStore, taskManifestId } from '../dist/internal/local-store.js'
import { parseRevision3Manifest } from '../dist/internal/store-manifest.js'
import { createTaskCutoverVerifier, promoteTaskStore, readR2CutoverPreflight } from '../dist/internal/store-promotion.js'
import { transitionRun } from '../dist/internal/task-run.js'
import { config, first, persistedFiles, records, second, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { auditPath } from './reconciliation-decision-fixture.mjs'

async function setup(t, hostLocale) {
  const root = await workspace(t)
  const options = config(root)
  let calls = 0
  options.tool.execute = async ({ batch }) => {
    calls++
    return batch === first.input.batch ? { outcome: 'unknown' } : { outcome: 'executed', evidenceId: 'second-completed' }
  }
  const originalTaskId = options.task.id
  const gateway = await createActionGateway(options)
  assert.equal((await gateway.execute(first)).decision, 'UNKNOWN')
  await promoteTaskStore(root, originalTaskId)
  const cut = await readR2CutoverPreflight(root, originalTaskId)
  assert.equal(cut.inheritedHeld.count, 1)
  assert.ok(cut.auditPrefix.eventCount > 0)
  const source = (await records(root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === taskManifestId)
  const payload = { schemaVersion: 'action-allowance/v0.3', sourceManifest: source.envelope, policyVersion: cut.policyVersion,
    inheritedHeld: cut.inheritedHeld, auditPrefix: cut.auditPrefix }
  const installed = await replaceFixtureRecord(source, { revision: 3, payload })
  const historicalManifest = { ...source.envelope.record, digestVersion: source.envelope.digestVersion }
  const expected = { historicalManifest, inheritedHeld: new Set([operationId(first.operationKey)]),
    inheritedJournalLength: cut.auditPrefix.eventCount }
  const store = await openProtectedTaskStore(root, cut.projectId, { legacyDigestLocale: hostLocale })
  const verifier = createTaskCutoverVerifier(originalTaskId)
  const f = { root, handlerCalls: () => calls }
  return { ...f, cut, expected,
    // Only the synthetic writer uses this independent fixture projection to build the later history.
    async extend(review = options.review) {
      const writer = await createProtectedActionGateway({ ...options, review }, () => expected)
      return writer.execute(second)
    },
    async install(patch) {
      const row = await replaceFixtureRecord(installed, { payload: { ...payload, ...patch } })
      return parseRevision3Manifest(row.envelope, originalTaskId)
    },
    async verify(map = (evidence) => evidence) {
      // The paired snapshot is already held when the observation of verifier writes starts.
      return store.exclusive(async (evidence) => {
        let projection
        await assertReadOnly(f, async () => { projection = await verifier(map(evidence)) })
        return projection
      }, (scope) => scope.observe(async (view) => ({
        historicalManifest: JSON.parse(JSON.stringify(await view.state.read(actionAllowanceKind, taskManifestId))),
        inheritedHeld: view.inheritedHeld, inheritedJournalLength: view.inheritedJournalLength,
      })))
    },
  }
}

test('the physical R3 cut survives a later marked hold and its protected events', async (t) => {
  const f = await setup(t)
  const journal = await auditPath(f.root)
  const prefix = await readFile(journal)
  assert.equal(prefix.byteLength, f.cut.auditPrefix.byteLength)
  assert.deepEqual(await f.verify(), f.expected)
  assert.equal((await f.extend()).decision, 'EXECUTED')
  assert.equal(f.handlerCalls(), 2)
  const added = (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === operationId(second.operationKey))
  assert.partialDeepStrictEqual(added.envelope.record.payload, { phase: 'held', auditCapacityPlan: { policy: f.cut.policyVersion } })
  const extended = await readFile(journal)
  assert.deepEqual(extended.subarray(0, prefix.byteLength), prefix)
  const later = readExecutionAuditBytes(extended, f.cut.projectId).slice(f.cut.auditPrefix.eventCount)
  assert.ok(later.some(({ event }) => event.subjectRef.id === added.envelope.record.id))
  assert.deepEqual(await f.verify(), f.expected)

  const { auditCapacityPlan, ...unmarked } = added.envelope.record.payload
  await replaceFixtureRecord(added, { payload: unmarked })
  await assert.rejects(f.verify(), { code: 'corrupt-record' })
})

test('readable R3 commitments refuse a different inherited set or journal cut', async (t) => {
  const f = await setup(t)
  const otherHash = '00'.repeat(32)
  assert.notEqual(f.cut.inheritedHeld.sha256, otherHash)
  assert.notEqual(f.cut.auditPrefix.sha256, otherHash)
  const held = { ...f.cut.inheritedHeld, sha256: otherHash }
  const prefix = { ...f.cut.auditPrefix, sha256: otherHash }
  const withOtherSet = await f.install({ inheritedHeld: held })
  assert.equal(withOtherSet.inheritedHeld.sha256, otherHash)
  await assert.rejects(f.verify(), { code: 'corrupt-record' })
  const withOtherPrefix = await f.install({ auditPrefix: prefix })
  assert.equal(withOtherPrefix.auditPrefix.sha256, otherHash)
  await assert.rejects(f.verify(), { code: 'corrupt-record' })
})

test('verification checks the chain and ownership beyond an intact committed prefix', async (t) => {
  const f = await setup(t)
  const prefix = await readFile(await auditPath(f.root))
  const history = readExecutionAuditBytes(prefix, f.cut.projectId)
  const last = history.at(-1)
  const orphan = { ...last.event, id: 'unowned-artifact-event', type: 'reconciliation-completed',
    observationCode: 'historical-completion', subjectRef: { kind: 'artifact', id: 'unowned-artifact', revision: 1 } }
  const { envelope, line } = encodeExecutionAuditLine(orphan, last.sequence + 1, last.chainHash)
  const goodChain = Buffer.concat([prefix, Buffer.from(line)])
  assert.equal(readExecutionAuditBytes(goodChain, f.cut.projectId).length, history.length + 1)
  const brokenChain = Buffer.concat([prefix, Buffer.from(JSON.stringify({ ...envelope, previousHash: null }) + '\n')])
  // Supply the suffix to the verifier itself, after the outer store has captured its valid physical snapshot.
  await assert.rejects(f.verify((evidence) => ({ ...evidence, journal: () => brokenChain })), { code: 'corrupt-audit' })
  await assert.rejects(f.verify((evidence) => ({ ...evidence, journal: () => goodChain })), { code: 'corrupt-record' })
})

test('the protected approval for a denied pending operation must follow its request', async (t) => {
  const f = await setup(t)
  const journal = await auditPath(f.root)
  const prefix = await readFile(journal)
  assert.partialDeepStrictEqual(await f.extend(async () => 'DENIED'), { decision: 'BLOCKED', reason: 'approval-denied' })
  assert.equal(f.handlerCalls(), 1)
  const id = operationId(second.operationKey)
  const owner = (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === id)
  assert.equal(owner.envelope.record.payload.phase, 'pending')
  assert.equal(Object.hasOwn(owner.envelope.record.payload, 'auditCapacityPlan'), false)
  const later = readExecutionAuditBytes(await readFile(journal), f.cut.projectId).slice(f.cut.auditPrefix.eventCount)
  assert.deepEqual(later.map(({ event }) => [event.subjectRef.id, event.observationCode]),
    [[id, 'exact-action-requested'], [id, 'exact-action-denied']])
  assert.deepEqual(await f.verify(), f.expected)

  const [request, decision] = later
  const reversedFirst = encodeExecutionAuditLine(decision.event, request.sequence, request.previousHash)
  const reversedLast = encodeExecutionAuditLine(request.event, decision.sequence, reversedFirst.envelope.chainHash)
  const reversed = Buffer.concat([prefix, Buffer.from(reversedFirst.line + reversedLast.line)])
  assert.equal(readExecutionAuditBytes(reversed, f.cut.projectId).length, f.cut.auditPrefix.eventCount + 2)
  await assert.rejects(f.verify((evidence) => ({ ...evidence, journal: () => reversed })), { code: 'corrupt-record' })
  const decisionAlone = Buffer.concat([prefix, Buffer.from(reversedFirst.line)])
  assert.equal(readExecutionAuditBytes(decisionAlone, f.cut.projectId).length, f.cut.auditPrefix.eventCount + 1)
  await assert.rejects(f.verify((evidence) => ({ ...evidence, journal: () => decisionAlone })), { code: 'corrupt-record' })
})

test('a later Run block cannot claim the proposal or derived block ID of a marked native closure', async (t) => {
  const f = await setup(t)
  assert.equal((await f.extend()).decision, 'EXECUTED')
  assert.deepEqual(await f.verify(), f.expected)
  const [task] = await records(f.root, 'tasks')
  const closed = (await records(f.root, 'gateway-attempts')).find(({ envelope }) =>
    envelope.record.payload.binding.proposalRef.id === operationId(second.operationKey))
  assert.equal(closed.envelope.record.payload.phase, 'closed')
  const { binding } = closed.envelope.record.payload
  const runRow = (await records(f.root, 'runs')).find(({ envelope }) => envelope.record.id === binding.runId)
  const run = runRow.envelope.record.payload
  const blockId = 'block-' + computeSnapshotChecksum(binding)
  const other = { id: operationId('unrelated-operation'), revision: 1 }
  async function appendBlock(id, actionRef) {
    const next = transitionRun(task.envelope.record.payload, run, {
      id, actionRef, type: 'block', runId: run.id, projectId: run.projectId, taskId: run.taskId,
      expectedRevision: run.revision, occurredAt: run.updatedAt,
    })
    assert.equal(next.status, 'applied')
    await replaceFixtureRecord(runRow, { revision: next.run.revision, payload: next.run })
  }
  await appendBlock('unrelated-block', other)
  assert.deepEqual(await f.verify(), f.expected)
  await appendBlock('unrelated-block', binding.proposalRef)
  await assert.rejects(f.verify(), { code: 'corrupt-record' })
  await appendBlock(blockId, other)
  await assert.rejects(f.verify(), { code: 'corrupt-record' })
})

test('a current R2 source still requires a recorded locale for a legacy physical Task envelope', async (t) => {
  const locale = 'sv-SE'
  const f = await setup(t, locale)
  assert.equal(f.cut.sourceManifest.record.payload.sourceManifest.schemaVersion, 'local-record-envelope/v0.2')
  const [task] = await records(f.root, 'tasks')
  const { record } = task.envelope
  const legacy = { schemaVersion: 'local-record-envelope/v0.1', record, checksum: createLegacySnapshotChecksum(locale)(record) }
  await writeFile(task.path, JSON.stringify(legacy) + '\n')
  await assert.rejects(f.verify(), { code: 'legacy-digest-locale-required' })
  assert.equal((await f.install({ legacyDigestLocale: locale })).legacyDigestLocale, locale)
  assert.deepEqual(await f.verify(), f.expected)

  const damaged = Buffer.from(JSON.stringify({ ...legacy, checksum: '00'.repeat(32) }) + '\n')
  await assert.rejects(f.verify((evidence) => ({ ...evidence,
    recordBytes(kind, id) {
      return kind === 'tasks' && id === record.id ? damaged : evidence.recordBytes(kind, id)
    },
  })), { code: 'corrupt-record' })
})

test('a noncanonical JSON record name stops the physical snapshot before cutover verification', async (t) => {
  const f = await setup(t)
  const held = (await records(f.root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === operationId(first.operationKey))
  await copyFile(held.path, join(dirname(held.path), 'duplicate-held.json'))
  const before = await persistedFiles(f.root)
  const calls = f.handlerCalls()
  let observed = 0
  await assert.rejects(f.verify((evidence) => { observed++; return evidence }), { code: 'corrupt-record' })
  assert.equal(observed, 0)
  assert.equal(f.handlerCalls(), calls)
  assert.deepEqual(await persistedFiles(f.root), before)
})
