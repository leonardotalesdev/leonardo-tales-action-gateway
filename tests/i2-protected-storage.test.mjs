import assert from 'node:assert/strict'
import { AsyncResource } from 'node:async_hooks'
import { cp, readFile, rename, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { operationId } from '../dist/internal/action-allowance.js'
import { actionAllowanceKind, copyLocalJson, openLocalAuditPort, openProtectedTaskStore } from '../dist/internal/local-store.js'
import { readProtectedAccounting } from '../dist/internal/protected-accounting.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { promoteTaskStore } from '../dist/internal/store-promotion.js'
import { config, first, persistedFiles, projectDirectory, records, workspace } from './fixture.mjs'
import { createMarkedSuccess, installFixtureCutover, replaceFixtureRecord, verifyFixtureCutover } from './i2-fixture.mjs'
import { auditPath, journal, openKernel, promotedAmbiguous } from './reconciliation-decision-fixture.mjs'

async function writerOwners(t) {
  const owner = await createMarkedSuccess(t)
  const other = await createMarkedSuccess(t)
  const store = await openProtectedTaskStore(owner.directory, owner.projectId)
  const otherStore = await openProtectedTaskStore(other.directory, other.projectId)
  const outside = new AsyncResource('i2-test-outside-writer')
  t.after(() => outside.emitDestroy())
  return {
    owner, store,
    outside: (work) => outside.runInAsyncScope(work),
    otherOwner: (work) => outside.runInAsyncScope(() => otherStore.exclusive(verifyFixtureCutover, work)),
  }
}

for (const [caller, context] of [['an unscoped caller', 'outside'], ['a different live owner', 'otherOwner']]) {
  test(`live writer operations reject ${caller} without affecting the owner`, async (t) => {
    const owners = await writerOwners(t)
    const { directory, projectId, attemptRecord } = owners.owner
    const closed = attemptRecord.envelope.record
    await replaceFixtureRecord(attemptRecord, { revision: 3, payload: { ...closed.payload, phase: 'reserved' } })
    const record = { kind: 'tasks', id: 'task-scope-control', revision: 1, projectId, payload: {} }

    await owners.store.exclusive(verifyFixtureCutover, async (writer) => {
      const before = await persistedFiles(directory)
      await owners[context](async () => {
        await assert.rejects(writer.save(closed, 3), { code: 'locked' })
        await assert.rejects(writer.create(record), { code: 'locked' })
        await assert.rejects(writer.appendLine(() => assert.fail('foreign append callback ran')), { code: 'locked' })
        await assert.rejects(writer.observe(() => assert.fail('foreign observation callback ran')), { code: 'locked' })
      })
      assert.deepEqual(await persistedFiles(directory), before)
      await writer.save(closed, 3)
      await writer.observe(async ({ state }) => {
        assert.equal((await state.read(closed.kind, closed.id)).revision, 4)
      })
    })
    const recovered = await readProtectedAccounting(owners.store, verifyFixtureCutover, first.operationKey)
    assert.deepEqual(recovered.selected.result, copyLocalJson(closed.payload.result))
  })
}

for (const stage of ['cutover verification', 'protected observation']) {
  test(`live evidence requires its current owner during ${stage}`, async (t) => {
    const owners = await writerOwners(t)
    const { operationRecord, journalBytes } = owners.owner
    const { id } = operationRecord.envelope.record
    const version = operationRecord.envelope.digestVersion
    async function inspect(view, readMetadata) {
      const metadata = readMetadata.map((read) => read())
      const checksum = view.state.checksumFor(version)
      const expectedChecksum = checksum(id)
      const before = await persistedFiles(owners.owner.directory)
      for (const caller of [owners.outside, owners.otherOwner]) {
        await caller(async () => {
          await assert.rejects(view.state.read(actionAllowanceKind, id), { code: 'locked' })
          await assert.rejects(view.state.list(actionAllowanceKind), { code: 'locked' })
          assert.throws(() => view.state.checksumFor(version), { code: 'locked' })
          assert.throws(() => checksum(id), { code: 'locked' })
          assert.throws(() => view.journal(), { code: 'locked' })
          for (const read of readMetadata) assert.throws(read, { code: 'locked' })
        })
      }
      assert.deepEqual(await persistedFiles(owners.owner.directory), before)
      assert.equal((await view.state.read(actionAllowanceKind, id)).id, id)
      assert.ok((await view.state.list(actionAllowanceKind)).some((row) => row.id === id))
      assert.equal(checksum(id), expectedChecksum)
      assert.deepEqual(Buffer.from(view.journal()), journalBytes)
      assert.deepEqual(readMetadata.map((read) => read()), metadata)
    }
    if (stage === 'cutover verification') {
      await owners.store.exclusive(async (view) => {
        await inspect(view, [() => view.manifest, () => view.recordBytes(actionAllowanceKind, id)])
        assert.deepEqual(Buffer.from(view.recordBytes(actionAllowanceKind, id)), await readFile(operationRecord.path))
        return verifyFixtureCutover(view)
      }, async () => {})
    } else {
      await owners.store.exclusive(verifyFixtureCutover, (writer) => writer.observe(
        (view) => inspect(view, [() => view.inheritedJournalLength, () => view.inheritedHeld]),
      ))
    }
  })
}

test('paired scopes reject nested writers and expire before their results leave the pair', async (t) => {
  const fixture = await createMarkedSuccess(t)
  const { directory, projectId, operationRecord } = fixture
  const other = await createMarkedSuccess(t)
  const store = await openProtectedTaskStore(directory, projectId)
  const sibling = await openProtectedTaskStore(directory, projectId)
  const foreign = await openProtectedTaskStore(other.directory, other.projectId)
  const independentAudit = await openLocalAuditPort(join(other.directory, 'audit'), other.projectId)
  const before = await persistedFiles(directory)
  const beforeOther = await persistedFiles(other.directory)
  const stateLock = join(await projectDirectory(directory, 'state'), '.writer.lock')
  const auditLock = join(await projectDirectory(directory, 'audit'), '.writer.lock')
  let scope
  let view

  await store.exclusive(verifyFixtureCutover, async (writer) => {
    scope = writer
    assert.equal(JSON.parse(await readFile(stateLock, 'utf8')).projectId, projectId)
    assert.equal(JSON.parse(await readFile(auditLock, 'utf8')).projectId, projectId)
    async function unexpected() { assert.fail('nested writer callback ran') }
    for (const nested of [store, sibling, foreign]) {
      await assert.rejects(nested.exclusive(verifyFixtureCutover, unexpected), { code: 'locked' })
    }
    await assert.rejects(independentAudit.appendLine(() => assert.fail('independent append builder ran')), { code: 'locked' })

    await writer.observe(async (evidence) => {
      view = evidence
      assert.equal((await evidence.state.read(actionAllowanceKind, operationRecord.envelope.record.id)).revision, 2)
      assert.deepEqual(Buffer.from(evidence.journal()), fixture.journalBytes)
    })
    await assert.rejects(async () => view.state.list(actionAllowanceKind), { code: 'locked' })
    assert.throws(() => view.journal(), { code: 'locked' })
    assert.equal(await writer.appendLine(() => null), null)
  })
  await assert.rejects(async () => scope.observe(() => assert.fail('expired observation callback ran')), { code: 'locked' })
  await assert.rejects(async () => scope.appendLine(() => assert.fail('expired append builder ran')), { code: 'locked' })
  await assert.rejects(async () => scope.save(operationRecord.envelope.record, 2), { code: 'locked' })
  await assert.rejects(readFile(stateLock), { code: 'ENOENT' })
  await assert.rejects(readFile(auditLock), { code: 'ENOENT' })

  // A released audit writer cannot enter a private pair in reverse order.
  let nested
  await independentAudit.appendLine(() => {
    nested = assert.rejects(store.exclusive(verifyFixtureCutover, () => assert.fail('audit-to-state inversion succeeded')),
      { code: 'locked' })
    return null
  })
  await nested
  assert.deepEqual(await persistedFiles(directory), before)
  assert.deepEqual(await persistedFiles(other.directory), beforeOther)
})

test('a paired writer rejects a record from a different Task project', async (t) => {
  const { directory, projectId } = await createMarkedSuccess(t)
  const store = await openProtectedTaskStore(directory, projectId)
  await assert.rejects(readProtectedAccounting({ ...store }, verifyFixtureCutover), { code: 'invalid-record' })
  await assert.rejects(readProtectedAccounting({
    projectId, exclusive() { assert.fail('accounting accepted an unverified writer pair') },
  }, verifyFixtureCutover), { code: 'invalid-record' })
  const before = await persistedFiles(directory)
  const otherProjectId = taskStoreIdentity('other-task').projectId
  const refused = store.exclusive(verifyFixtureCutover, async (writer) => {
    await assert.rejects(writer.create({ kind: 'tasks', id: 'task-foreign',
      revision: 1, projectId: otherProjectId, payload: {} }), { code: 'invalid-record' })
    await assert.rejects(writer.observe(() => assert.fail('observation after failure ran')), { code: 'locked' })
    return 'unreachable result'
  })
  await assert.rejects(refused, { code: 'invalid-record' })
  assert.deepEqual(await persistedFiles(directory), before)
})

test('a paired handle refuses a physically replaced audit directory with byte-identical evidence', async (t) => {
  const { directory, projectId } = await createMarkedSuccess(t)
  const store = await openProtectedTaskStore(directory, projectId)
  const projectAudit = await projectDirectory(directory, 'audit')
  const moved = join(directory, 'former-audit-project')
  await rename(projectAudit, moved)
  await cp(moved, projectAudit, { recursive: true })
  const before = await persistedFiles(directory)
  await assert.rejects(
    store.exclusive(verifyFixtureCutover, () => assert.fail('writer acquired mismatched audit directory')),
    { code: 'unsafe-path' },
  )
  assert.deepEqual(await persistedFiles(directory), before)
  const reopened = await openProtectedTaskStore(directory, projectId)
  const valid = await readProtectedAccounting(reopened, verifyFixtureCutover, first.operationKey)
  assert.equal(valid.selected.result.status, 'confirmed-success')
})

test('released R1 and R2 manifests cannot enter the private paired scope', async (t) => {
  const directory = await workspace(t)
  const options = config(directory)
  const original = await (await createActionGateway(options)).execute(first)
  assert.equal(original.decision, 'EXECUTED')
  const { projectId } = taskStoreIdentity(options.task.id)
  const store = await openProtectedTaskStore(directory, projectId)
  const unexpected = () => assert.fail('released format reached the private cutover or work callback')
  for (const revision of [1, 2]) {
    const gateway = await createActionGateway(options)
    const before = await persistedFiles(directory)
    await assert.rejects(store.exclusive(unexpected, unexpected), { code: 'invalid-record' })
    assert.deepEqual(await gateway.inspect(first.operationKey), original)
    assert.deepEqual(await persistedFiles(directory), before)
    if (revision === 1) await promoteTaskStore(directory, options.task.id)
  }
})

test('the validated view owns record, cutover and journal evidence for its lifetime', async (t) => {
  const { directory, projectId, journalBytes, operationRecord } = await createMarkedSuccess(t)
  const { id } = operationRecord.envelope.record
  const recordBytes = await readFile(operationRecord.path)
  const store = await openProtectedTaskStore(directory, projectId)
  let rawEvidence
  let inheritedHeld
  async function verify(raw) {
    rawEvidence = raw
    const verified = verifyFixtureCutover(raw)
    inheritedHeld = verified.inheritedHeld
    const journal = raw.journal()
    journal.fill(0)
    assert.deepEqual(Buffer.from(raw.journal()), journalBytes)
    const rawRecord = await raw.recordBytes(actionAllowanceKind, id)
    assert.deepEqual(Buffer.from(rawRecord), recordBytes)
    rawRecord.fill(0)
    assert.deepEqual(Buffer.from(await raw.recordBytes(actionAllowanceKind, id)), recordBytes)
    return verified
  }
  await store.exclusive(verify, (writer) => writer.observe(async (view) => {
    await assert.rejects(async () => rawEvidence.recordBytes(actionAllowanceKind, id), { code: 'locked' })
    inheritedHeld.add(id)
    assert.equal(view.inheritedHeld.has(id), false)
    const row = await view.state.read(actionAllowanceKind, id)
    assert.throws(() => { row.payload.amount = 1 }, TypeError)
    assert.throws(() => { row.payload.binding.proposalRef.id = 'foreign' }, TypeError)
    const journal = view.journal()
    journal.fill(0)
    assert.deepEqual(Buffer.from(view.journal()), journalBytes)
    assert.equal((await view.state.read(actionAllowanceKind, id)).payload.amount, 4)
  }))
})

test('a live pair serializes scoped observations and rereads after a durable replacement', async (t) => {
  const { directory, projectId, attemptRecord } = await createMarkedSuccess(t)
  const closed = attemptRecord.envelope.record
  await replaceFixtureRecord(attemptRecord, { revision: 3, payload: { ...closed.payload, phase: 'reserved' } })
  const store = await openProtectedTaskStore(directory, projectId)
  await store.exclusive(verifyFixtureCutover, async (writer) => {
    const entered = Promise.withResolvers()
    const released = Promise.withResolvers()
    const reading = writer.observe(async ({ state }) => {
      entered.resolve()
      await assert.rejects(writer.save(closed, 3), { code: 'locked' })
      await released.promise
      assert.equal((await state.read(closed.kind, closed.id)).revision, 3)
    })
    try {
      await Promise.race([entered.promise, reading])
      await assert.rejects(writer.save(closed, 3), { code: 'locked' })
    } finally {
      released.resolve()
      await reading
    }
    await writer.save(closed, 3)
    await writer.observe(async ({ state }) => {
      const durable = await state.read(closed.kind, closed.id)
      assert.equal(durable.revision, 4)
      assert.equal(durable.payload.phase, 'closed')
    })
  })
  const projected = await readProtectedAccounting(store, verifyFixtureCutover, first.operationKey)
  assert.equal(projected.selected.result.status, 'confirmed-success')
})

test('capacity and allowance project from corroborated native closure in the same protected view', async (t) => {
  const fixture = await createMarkedSuccess(t)
  const { directory, projectId, attemptRecord, auditFile, journalBytes } = fixture
  const store = await openProtectedTaskStore(directory, projectId)
  const observe = () => readProtectedAccounting(store, verifyFixtureCutover, first.operationKey)
  const closed = await observe()
  assert.partialDeepStrictEqual(closed, {
    journalBytes: journalBytes.byteLength, outstandingBytes: 0,
    totals: { cap: 10, settled: 4, held: 0, remaining: 6 },
    selected: { result: { status: 'confirmed-success' } },
    slots: { result: 'spent', interruption: 'retired', qualification: 'retired', terminal: 'native' },
  })
  assert.throws(() => { closed.totals.held = 10 }, TypeError)
  assert.throws(() => { closed.slots.interruption = 'outstanding' }, TypeError)
  assert.equal(closed.operations, undefined)

  const { payload } = attemptRecord.envelope.record
  await replaceFixtureRecord(attemptRecord, { revision: 3, payload: { ...payload, phase: 'reserved' } })
  assert.partialDeepStrictEqual(await observe(), {
    journalBytes: journalBytes.byteLength, outstandingBytes: 2272,
    totals: { cap: 10, settled: 0, held: 4, remaining: 6 },
    selected: { result: null },
    slots: { result: 'spent', interruption: 'outstanding', qualification: 'outstanding', terminal: null },
  })
  assert.equal(closed.totals.settled, 4)

  await replaceFixtureRecord(attemptRecord, {})
  const startOfResult = journalBytes.lastIndexOf(0x0a, journalBytes.length - 2) + 1
  assert.ok(startOfResult > 0)
  await writeFile(auditFile, journalBytes.subarray(0, startOfResult))
  const contradictory = await persistedFiles(directory)
  await assert.rejects(observe(), { code: 'corrupt-record' })
  assert.deepEqual(await persistedFiles(directory), contradictory)

  await writeFile(auditFile, journalBytes)
  assert.deepEqual(await observe(), closed)
})

test('protected rereads refuse invalid UTF-8 and damaged supporting record checksums', async (t) => {
  const { directory, projectId, auditFile, journalBytes } = await createMarkedSuccess(t)
  const store = await openProtectedTaskStore(directory, projectId)
  const observe = () => readProtectedAccounting(store, verifyFixtureCutover, first.operationKey)
  await writeFile(auditFile, Buffer.concat([Buffer.from([0xc0, 0xaf]), journalBytes]))
  await assert.rejects(observe(), { code: 'corrupt-audit' })
  await writeFile(auditFile, journalBytes)

  const [request] = await records(directory, 'approval-requests')
  const original = await readFile(request.path)
  request.envelope.checksum = '0'.repeat(64)
  await writeFile(request.path, JSON.stringify(request.envelope))
  await assert.rejects(observe(), { code: 'corrupt-record' })
  await writeFile(request.path, original)
  assert.equal((await observe()).selected.result.status, 'confirmed-success')
})

test('a fenced reread projects applied reconciliation from its verified inherited evidence', async (t) => {
  const { root, qualification } = await promotedAmbiguous(t, 'confirmed-effect')
  const auditFile = await auditPath(root)
  const inheritedJournal = await readFile(auditFile)
  const inheritedJournalLength = await journal(root).then((entries) => entries.length)
  const kernel = await openKernel(root)
  await kernel.adjudicator.apply(kernel.issuer.issue(qualification))
  const durableJournal = await readFile(auditFile)
  const { projectId } = taskStoreIdentity(config(root).task.id)
  await installFixtureCutover(root, {
    inheritedHeld: [operationId(first.operationKey)],
    inheritedJournalLength,
  })

  const store = await openProtectedTaskStore(root, projectId)
  const observe = () => readProtectedAccounting(store, verifyFixtureCutover, first.operationKey)
  const applied = await observe()
  assert.partialDeepStrictEqual(applied, {
    journalBytes: durableJournal.byteLength, outstandingBytes: 0,
    totals: { cap: 10, settled: 4, held: 0, remaining: 6 },
    selected: { result: { status: 'reconciled-effect', evidenceRef: qualification.evidenceRef } },
    slots: null,
  })

  await writeFile(auditFile, inheritedJournal)
  const incomplete = await persistedFiles(root)
  await assert.rejects(observe(), { code: 'corrupt-record' })
  assert.deepEqual(await persistedFiles(root), incomplete)
  await writeFile(auditFile, durableJournal)
  assert.deepEqual(await observe(), applied)
})
