import assert from 'node:assert/strict'
import { readFile, unlink, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { createExecutionAuditStore } from '../dist/internal/execution-audit.js'
import { actionAllowanceKind } from '../dist/internal/local-store.js'
import { parseRevision3Manifest } from '../dist/internal/store-manifest.js'
import { readR2CutoverPreflight, readVirginTaskPreflight } from '../dist/internal/store-promotion.js'
import { createRun, createTask } from '../dist/internal/task-run.js'
import { first, persistedFiles, projectDirectory, records, time } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { virginTaskFixture } from './i5-virgin-fixture.mjs'
import { auditPath } from './reconciliation-decision-fixture.mjs'

test('one virgin Task progresses through four distinct permitted physical prefixes', async (t) => {
  const f = await virginTaskFixture(t)
  const { cap } = f.expected.task
  let generation
  let r2Envelope
  for (const revision of [null, 1, 2, 3]) {
    if (revision === 1) await f.initialize()
    if (revision === 2) generation = await f.promote()
    if (revision === 3) assert.equal(await f.activate(), generation)
    await t.test(revision === null ? 'empty target' : 'revision ' + revision, async () => {
      const files = Object.values(await persistedFiles(f.root))
      assert.equal(files.length, revision === null ? 0 : 1)
      if (revision) assert.equal(JSON.parse(files[0]).record.revision, revision)
      if (revision === 2) r2Envelope = JSON.parse(files[0])
      if (revision === 3) {
        const cut = parseRevision3Manifest(JSON.parse(files[0]), f.expected.task.id)
        assert.equal(JSON.stringify(cut.sourceManifest), JSON.stringify(r2Envelope))
      }
      await assertReadOnly(f, async () => {
        const view = await f.read()
        assert.equal(view.revision, revision)
        assert.equal(view.storeGeneration, generation ?? null)
        if (revision === null) assert.equal(view.totals, null)
        if (generation) {
          assert.deepEqual(view.totals, { cap, held: 0, settled: 0, remaining: cap })
          assert.deepEqual(await f.read(generation), view)
        }
        const wrong = generation?.startsWith('a') ? 'b'.repeat(64) : 'a'.repeat(64)
        await assert.rejects(f.read(wrong), { code: 'stale-revision' })
      })
    })
  }
  assert.equal(f.handlerCalls(), 0)
})

test('empty requires a physical private target and a complete expected configuration', async (t) => {
  const f = await virginTaskFixture(t)
  const { timeoutMs, ...incomplete } = f.expected
  await assertReadOnly(f, async () => {
    await assert.rejects(readVirginTaskPreflight(join(f.root, 'missing'), f.expected), { code: 'ENOENT' })
    await assert.rejects(f.read(undefined, incomplete), { code: 'invalid-record' })
  })
  await f.audit()
  await writeFile(await auditPath(f.root), '', { flag: 'wx', mode: 0o600 })
  await assertReadOnly(f, () => assert.rejects(f.read(), { code: 'corrupt-record' }))
})

test('the whole configuration and private target must match before the prefix can be reused', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  const { task } = f.expected
  const alternatives = [
    { task: { ...task, cap: task.cap + 1 } },
    { task: { ...task, unit: 'items' } }, { task: { ...task, expiresAt: '2031-01-01T01:00:00.000Z' } },
    { action: 'customer.inspect' }, { revision: 2 }, { approverId: 'another-approver' }, { timeoutMs: 3_000 },
  ]
  for (const revision of [1, 2, 3]) {
    if (revision === 2) await f.promote()
    if (revision === 3) await f.activate()
    await assertReadOnly(f, async () => {
      for (const patch of alternatives) {
        await assert.rejects(f.read(undefined, { ...f.expected, ...patch }), /task-configuration-conflict/)
      }
      // The requested Task is absent but the root holds a different Task's manifest.
      await assert.rejects(f.read(undefined, { ...f.expected, task: { ...task, id: 'another-task' } }), { code: 'corrupt-record' })
    })
  }
})

test('a physical Run without a manifest or other records cannot classify as empty', async (t) => {
  const f = await virginTaskFixture(t)
  const task = createTask({ id: f.taskId, projectId: f.projectId, title: 'Fixture', description: '', createdAt: time }).value
  const run = createRun(task, { id: 'run-orphan', maxSteps: f.expected.task.cap,
    agentDefinitionRef: { id: 'action-gateway-host', revision: 1 }, createdAt: time }).value
  const port = await f.state()
  await port.create({ kind: 'runs', id: run.id, projectId: f.projectId, revision: 1, payload: run })
  assert.equal(Object.keys(await persistedFiles(f.root)).length, 1)
  await assertReadOnly(f, () => assert.rejects(f.read(), { code: 'corrupt-record' }))
})

test('a valid later native Task record alone ends the virgin prefix', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  await f.promote()
  const task = createTask({ id: f.taskId, projectId: f.projectId, title: 'Fixture', description: '', createdAt: time }).value
  const port = await f.state()
  await port.create({ kind: 'tasks', id: task.id, projectId: f.projectId, revision: 1, payload: task })
  const cut = await readR2CutoverPreflight(f.root, f.expected.task.id)
  assert.equal(cut.auditPrefix.eventCount, 0)
  await assertReadOnly(f, () => assert.rejects(f.read(), { code: 'corrupt-record' }))
})

test('a valid journal event alone ends provisioning, including an R3 cut that recorded the event', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  const generation = await f.promote()
  await writeFile(await auditPath(f.root), '', { flag: 'wx', mode: 0o600 })
  await assertReadOnly(f, async () => assert.equal((await f.read(generation)).revision, 2))
  const audit = createExecutionAuditStore(await f.audit(), f.projectId)
  await audit.append({ schemaVersion: 'execution-audit-event/v0.1', id: 'previous-observation',
    projectId: f.projectId, taskId: f.taskId, runId: 'run-history', occurredAt: time, type: 'reconciliation-completed',
    actorId: 'fixture', observationCode: 'historical-completion', subjectRef: { kind: 'artifact', id: 'historical-artifact', revision: 1 } })
  const cut = await readR2CutoverPreflight(f.root, f.expected.task.id)
  assert.equal(cut.auditPrefix.eventCount, 1)
  assert.equal(Object.keys(await persistedFiles(f.root)).length, 2)
  await assertReadOnly(f, () => assert.rejects(f.read(generation), { code: 'corrupt-record' }))
  assert.equal(await f.activate(), generation)
  await assertReadOnly(f, () => assert.rejects(f.read(generation), { code: 'corrupt-record' }))

  // A physically empty journal cannot conceal a nonempty saved cut.
  await unlink(await auditPath(f.root))
  await assertReadOnly(f, () => assert.rejects(f.read(generation), { code: 'corrupt-record' }))
})

test('the empty R3 inherited set requires the checksum for this Task and generation', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  await f.promote()
  const generation = await f.activate()
  const [manifest] = await records(f.root, actionAllowanceKind)
  const { payload } = manifest.envelope.record
  assert.equal(payload.inheritedHeld.count, 0)
  const changed = await replaceFixtureRecord(manifest, { payload: { ...payload,
    inheritedHeld: { ...payload.inheritedHeld, sha256: '0'.repeat(64) } } })
  assert.equal(parseRevision3Manifest(changed.envelope, f.expected.task.id).storeGeneration, generation)
  await assertReadOnly(f, () => assert.rejects(f.read(generation), { code: 'corrupt-record' }))
})

test('a new protected approval request ends virgin provisioning and still permits general T0 replay', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  const generation = await f.promote()
  assert.equal(await f.activate(), generation)
  const gateway = await createActionGateway(f.settings)
  assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
  const journal = await readFile(await auditPath(f.root), 'utf8')
  assert.equal(JSON.parse(journal.trim()).event.observationCode, 'exact-action-requested')
  const before = await persistedFiles(f.root)
  assert.equal(await f.activate(), generation)
  assert.deepEqual(await persistedFiles(f.root), before)
  await assertReadOnly(f, () => assert.rejects(f.read(generation), { code: 'corrupt-record' }))
  assert.equal(f.handlerCalls(), 0)
})

test('a retained writer or unrecognized entry in the target prevents preflight', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  for (const [path, code] of [[join(await projectDirectory(f.root, 'state'), '.writer.lock'), 'locked'],
    [join(await projectDirectory(f.root, 'audit'), '.writer.lock'), 'locked'], [join(f.root, 'unowned'), 'corrupt-record']]) {
    await writeFile(path, 'fixture', { flag: 'wx', mode: 0o600 })
    await assertReadOnly(f, () => assert.rejects(f.read(), { code }))
    await unlink(path)
  }
})
