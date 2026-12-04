import assert from 'node:assert/strict'
import { lstat, mkdir, readFile, rm, writeFile } from 'node:fs/promises'
import { dirname, join } from 'node:path'
import test from 'node:test'
import { createActionGateway, createTrustedReconciliationHost } from '../dist/index.js'
import { auditJournalByteLimit } from '../dist/internal/execution-audit.js'
import { taskManifestId } from '../dist/internal/local-store.js'
import { activateExistingR2TaskStore, promoteTaskStore } from '../dist/internal/store-promotion.js'
import { config, first, legacyIntent, persistedFiles, records, second, time, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { auditPath, decisionRows, journal, makeQualification, promotedAmbiguous, readSubject } from './reconciliation-decision-fixture.mjs'
import { allowance, assertOnlyDecisionAndEventChanged, proofRequest, writerPath } from './reconciliation-process-proof-fixture.mjs'

const busy = { status: 'refused', code: 'store-busy' }
const stale = { status: 'refused', code: 'stale-state' }
const initialBalance = [4, 0, 6]

function trusted(root, resolveEvidence, extra = {}, now = () => time) {
  return createTrustedReconciliationHost({ directory: root, taskId: config(root).task.id,
    host: { actorId: 'trusted-resolver', now, resolveEvidence }, ...extra })
}

function finding(q) {
  const { requestId, actorId, evidenceRef, subjectDigest, expectedState, evidenceDigest, qualifiedAt } = q
  return { status: q.outcome, binding: { requestId, actorId, evidenceRef, subjectDigest, expectedState },
    evidenceDigest, qualifiedAt, ...q.proof }
}

async function activate(f) {
  // Only the fixture owns these idle synthetic stores.
  assert.equal(await activateExistingR2TaskStore(f.root, f.options.task.id, (work) => work()), f.generation)
}

async function manifest(root) {
  return (await records(root, 'action-allowance')).find(({ envelope }) => envelope.record.id === taskManifestId)
}

async function locks(root) {
  return Promise.all(['state', 'audit'].map((area) => writerPath(root, area)))
}

test('trusted construction preserves legacy prerequisites and refuses required L1 before resolver or data writes', async (t) => {
  const root = await workspace(t)
  let resolutions = 0
  let handlers = 0
  const check = (extra) => trusted(root, async () => { resolutions++; return { status: 'unresolved' } }, extra)
  const fixture = { root, handlerCalls: () => handlers }
  const required = () => assert.rejects(check({ requireL1: true }), { code: 'l1-activation-required' })

  await assertReadOnly(fixture, async () => {
    await assert.rejects(check(), { code: 'store-not-found' })
    await required()
  })
  const options = config(root)
  options.tool.execute = async () => { handlers++; return { outcome: 'unknown' } }
  await (await createActionGateway(options)).execute(first)
  const paths = await locks(root)
  await assertReadOnly(fixture, async () => {
    await assert.rejects(check(), { code: 'promotion-required' })
    await required()
  }, paths)
  await promoteTaskStore(root, options.task.id)
  await assertReadOnly(fixture, required, paths)
  assert.equal(resolutions, 0)
  await assertReadOnly(fixture, async () => {
    const controller = await check()
    assert.deepEqual(await controller.reconcile(proofRequest), { status: 'unresolved', ...proofRequest })
  }, paths)
  assert.equal(resolutions, 1)
  assert.equal(handlers, 1)
})

for (const [outcome, options, finalBalance] of [
  ['confirmed-effect', {}, [0, 4, 6]],
  ['confirmed-no-effect', { requireL1: true }, [0, 0, 10]],
]) {
  test('public R3 applies ' + outcome + ' once and replays with no callback or durable write', async (t) => {
    const f = await promotedAmbiguous(t, outcome)
    await activate(f)
    const paths = await locks(f.root)
    const gateway = await createActionGateway(f.options)
    assert.deepEqual(await allowance(gateway), initialBalance)
    const before = await persistedFiles(f.root)
    let resolutions = 0
    let clocks = 0
    const controller = await trusted(f.root, async (context) => {
      resolutions++
      for (const path of paths) await assert.rejects(lstat(path), { code: 'ENOENT' })
      assert.equal(context.subject.storeGeneration, f.generation)
      return finding(f.qualification)
    }, options, () => { clocks++; return time })
    const applied = { status: 'applied', ...proofRequest, outcome: outcome === 'confirmed-effect' ? 'reconciled-effect' : 'reconciled-no-effect' }
    assert.deepEqual(await controller.reconcile(proofRequest), applied)
    assert.equal(resolutions, 1)
    assert.equal(f.calls.handler, 1)
    assert.deepEqual(await allowance(gateway), finalBalance)
    const rows = await decisionRows(f.root)
    assert.equal(rows.length, 1)
    assert.partialDeepStrictEqual(rows[0].envelope.record, { revision: 2, payload: { phase: 'applied', qualification: f.qualification } })
    const events = (await journal(f.root)).filter(({ event }) => event.type === 'reconciliation-decision-qualified')
    assert.equal(events.length, 1)
    assert.deepEqual(events[0].event.subjectRef, { kind: 'artifact', id: rows[0].envelope.record.id, revision: 1 })
    await assertOnlyDecisionAndEventChanged(f.root, before, await persistedFiles(f.root))
    const clockAtApply = clocks
    assert.ok(clockAtApply > 0)
    await assertReadOnly({ root: f.root, handlerCalls: () => f.calls.handler }, async () => {
      assert.deepEqual(await controller.reconcile(proofRequest), { ...applied, status: 'replayed' })
      assert.deepEqual(await allowance(gateway), finalBalance)
    }, paths)
    assert.equal(resolutions, 1)
    assert.equal(clocks, clockAtApply)
  })
}

test('a damaged R3 cut refuses public construction and re-entry before assessment or mutation', async (t) => {
  const f = await promotedAmbiguous(t)
  await activate(f)
  let resolutions = 0
  const resolve = async () => { resolutions++; return finding(f.qualification) }
  const idle = await trusted(f.root, resolve)
  const row = await manifest(f.root)
  const { payload } = row.envelope.record
  await replaceFixtureRecord(row, { payload: { ...payload, inheritedHeld: { ...payload.inheritedHeld, sha256: '00'.repeat(32) } } })
  await assertReadOnly({ root: f.root, handlerCalls: () => f.calls.handler }, async () => {
    for (const options of [{}, { requireL1: true }]) await assert.rejects(trusted(f.root, resolve, options), { code: 'corrupt-storage' })
    assert.deepEqual(await idle.reconcile(proofRequest), { status: 'refused', code: 'corrupt-storage' })
  }, await locks(f.root))
  assert.equal(resolutions, 0)
  assert.equal(f.calls.handler, 1)
})

for (const change of ['R2 to R3 with the same generation', 'R3 to R2 with the same generation', 'another R3 generation']) {
  test('a resolver spanning ' + change + ' cannot apply its old evidence', async (t) => {
    const f = await promotedAmbiguous(t)
    const row = await manifest(f.root)
    const r2 = await readFile(row.path)
    await activate(f)
    let replacement
    if (change === 'R2 to R3 with the same generation') {
      replacement = await readFile(row.path)
      await writeFile(row.path, r2)
    } else if (change === 'R3 to R2 with the same generation') {
      replacement = r2
    } else {
      const other = await promotedAmbiguous(t)
      await activate(other)
      assert.notEqual(other.generation, f.generation)
      replacement = await readFile((await manifest(other.root)).path)
    }
    let resolutions = 0
    let replaced
    const resolve = async (context) => {
      resolutions++
      assert.equal(context.subject.storeGeneration, f.generation)
      // Inject a previously verified manifest between observation and the resolver response.
      await writeFile(row.path, replacement)
      replaced = await persistedFiles(f.root)
      return finding(f.qualification)
    }
    const controller = await trusted(f.root, resolve)
    assert.deepEqual(await controller.reconcile(proofRequest), stale)
    assert.equal(resolutions, 1)
    assert.deepEqual(await persistedFiles(f.root), replaced)
    assert.deepEqual(await decisionRows(f.root), [])
    assert.equal((await journal(f.root)).filter(({ event }) => event.type === 'reconciliation-decision-qualified').length, 0)
    await assertReadOnly({ root: f.root, handlerCalls: () => f.calls.handler }, async () => {
      assert.deepEqual(await controller.reconcile(proofRequest), stale)
      if (replacement === r2) {
        await assert.rejects(trusted(f.root, resolve, { requireL1: true }), { code: 'l1-activation-required' })
        await trusted(f.root, resolve)
      } else {
        await trusted(f.root, resolve, { requireL1: true })
      }
      const gateway = await createActionGateway(f.options)
      assert.deepEqual(await allowance(gateway), initialBalance)
    }, await locks(f.root))
    assert.equal(resolutions, 1)
    assert.equal(f.calls.handler, 1)
  })
}

test('the trusted R3 resolver uses the saved Swedish locale for a genuine legacy attempt', async (t) => {
  const root = await workspace(t)
  const { files, locale } = JSON.parse(await readFile(new URL('fixtures/v0.1.0-sv-SE.json', import.meta.url), 'utf8'))
  for (const [name, contents] of Object.entries(files)) {
    const path = join(root, name)
    await mkdir(dirname(path), { recursive: true, mode: 0o700 })
    await writeFile(path, contents, { mode: 0o600 })
  }
  const options = { ...config(root), legacyDigestLocale: locale }
  let handlers = 0
  options.tool.execute = async () => { handlers++; return { outcome: 'unknown' } }
  assert.equal((await (await createActionGateway(options)).execute(legacyIntent(second))).decision, 'UNKNOWN')
  const generation = await promoteTaskStore(root, options.task.id, locale)
  const subject = await readSubject(root, second.operationKey, locale)
  const q = makeQualification(subject, generation)
  const request = { requestId: q.requestId, operationKey: q.operationKey, evidenceRef: q.evidenceRef }
  await activateExistingR2TaskStore(root, options.task.id, (work) => work(), { legacyDigestLocale: locale })

  const Collator = Intl.Collator
  const collator = t.mock.method(Intl, 'Collator', function (requested, settings) {
    assert.equal(requested, locale)
    return new Collator(requested, settings)
  })
  let resolutions = 0
  const controller = await trusted(root, async (context) => {
    resolutions++
    assert.equal(context.subject.digestVersion, 'legacy-v0.1')
    return finding(q)
  })
  assert.deepEqual(await controller.reconcile(request), { status: 'applied', ...request, outcome: 'reconciled-effect' })
  assert.ok(collator.mock.callCount() > 0)
  assert.equal(resolutions, 1)
  assert.equal(handlers, 1)
})

test('public R3 keeps one qualified decision when the audit writer becomes busy during resolution', async (t) => {
  const f = await promotedAmbiguous(t)
  await activate(f)
  const path = await writerPath(f.root, 'audit')
  let resolutions = 0
  const controller = await trusted(f.root, async () => {
    resolutions++
    await writeFile(path, 'fixture audit writer', { flag: 'wx' })
    return finding(f.qualification)
  })
  const before = await readFile(await auditPath(f.root))
  try {
    assert.deepEqual(await controller.reconcile(proofRequest), busy)
    assert.equal(await readFile(path, 'utf8'), 'fixture audit writer')
  } finally { await rm(path, { force: true }) }
  const rows = await decisionRows(f.root)
  assert.equal(rows.length, 1)
  assert.partialDeepStrictEqual(rows[0].envelope.record, { revision: 1, payload: { phase: 'qualified', appliedAt: null, qualification: f.qualification } })
  assert.deepEqual(await readFile(await auditPath(f.root)), before)
  assert.deepEqual(await allowance(await createActionGateway(f.options)), initialBalance)
  assert.equal(resolutions, 1)
  assert.equal(f.calls.handler, 1)
})

test('the public R3 host reports audit-capacity-exhausted on an unfunded inherited qualification', async (t) => {
  const f = await promotedAmbiguous(t)
  const path = await auditPath(f.root)
  const bytes = await readFile(path)
  // The historical journal accepts leading whitespace. Its committed raw prefix consumes all space.
  const full = Buffer.concat([Buffer.alloc(auditJournalByteLimit - bytes.length, 0x20), bytes])
  await writeFile(path, full)
  await activate(f)
  let resolutions = 0
  const controller = await trusted(f.root, async () => { resolutions++; return finding(f.qualification) })
  assert.deepEqual(await controller.reconcile(proofRequest), { status: 'refused', code: 'audit-capacity-exhausted' })
  const rows = await decisionRows(f.root)
  assert.equal(rows.length, 1)
  assert.partialDeepStrictEqual(rows[0].envelope.record, { revision: 1, payload: { phase: 'qualified', appliedAt: null, qualification: f.qualification } })
  assert.deepEqual(await readFile(path), full)
  assert.deepEqual(await allowance(await createActionGateway(f.options)), initialBalance)
  assert.equal(resolutions, 1)
  assert.equal(f.calls.handler, 1)
})
