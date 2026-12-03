import assert from 'node:assert/strict'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { actionAllowanceKind, createExplicitStoreChecksum, openExistingPromotionStore, taskManifestId } from '../dist/internal/local-store.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { activateExistingR2TaskStore, promoteTaskStore, readTaskStoreMode, recheckTaskStoreMode } from '../dist/internal/store-promotion.js'
import { config, first, records, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'

async function fixture(t) {
  const root = await workspace(t)
  const settings = config(root)
  const id = settings.task.id
  const { projectId } = taskStoreIdentity(id)
  const calls = { measure: 0, review: 0, handler: 0 }
  settings.tool.amount = (input) => { calls.measure++; return input.rows }
  settings.review = async () => { calls.review++; return 'PENDING' }
  settings.tool.execute = async () => { calls.handler++; throw new Error('unexpected handler') }
  const gateway = await createActionGateway(settings)
  assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')

  const checksumFor = createExplicitStoreChecksum()
  const store = await openExistingPromotionStore(root, projectId, checksumFor, {})
  // Capture fixed, verified rows and their original bytes before observing the mode decision.
  async function capture() {
    const snapshot = await store.withCutoverWriters((writer) => writer.snapshot())
    const state = {
      checksumFor,
      async list(kind) { return snapshot.records.get(kind).map(({ record }) => record) },
      async read(kind, id) { return snapshot.records.get(kind).find(({ record }) => record.id === id)?.record ?? null },
    }
    return { manifest: await state.read(actionAllowanceKind, taskManifestId), state,
      journal: () => Uint8Array.from(snapshot.rawAudit), recordBytes: snapshot.recordBytes }
  }

  const r1 = await capture()
  const generation = await promoteTaskStore(root, id)
  const r2 = await capture()
  // The fixture is the sole owner and has no outstanding work.
  assert.equal(await activateExistingR2TaskStore(root, id, (work) => work()), generation)
  const r3 = await capture()
  const row = (await records(root, actionAllowanceKind)).find(({ envelope }) => envelope.record.id === taskManifestId)
  return { id, r1, r2, r3, generation,
    async withManifest(patch) {
      await replaceFixtureRecord(row, patch)
      return capture()
    },
    async observe(exercise) {
      const before = { ...calls }
      await assertReadOnly({ root, handlerCalls: () => calls.handler }, exercise)
      assert.deepEqual(calls, before)
    },
  }
}

test('requireL1 refuses verified absence, R1 and R2 before initialization or business work', async (t) => {
  const f = await fixture(t)
  await f.observe(async () => {
    for (const [evidence, mode, storeGeneration] of [
      [null, 'absent', null], [f.r1, 'legacy', null], [f.r2, 'legacy', f.generation],
    ]) {
      const released = await readTaskStoreMode(f.id, evidence)
      assert.deepEqual(released, { mode, storeGeneration })
      assert.ok(Object.isFrozen(released))
      await recheckTaskStoreMode(f.id, released, evidence)
      await assert.rejects(readTaskStoreMode(f.id, evidence, { requireL1: true }), { code: 'l1-activation-required' })
    }
  })
})

test('both host settings require protected mode on R3 and an older R2 handle refuses re-entry', async (t) => {
  const f = await fixture(t)
  await f.observe(async () => {
    const opened = await readTaskStoreMode(f.id, f.r2)
    for (const options of [undefined, { requireL1: false }, { requireL1: true }]) {
      const enabled = await readTaskStoreMode(f.id, f.r3, options)
      assert.deepEqual(enabled, { mode: 'protected', storeGeneration: f.generation })
      assert.ok(Object.isFrozen(enabled))
      await recheckTaskStoreMode(f.id, enabled, f.r3)
    }
    assert.equal(opened.storeGeneration, f.generation)
    await assert.rejects(recheckTaskStoreMode(f.id, opened, f.r3), { code: 'stale-revision' })
    const beforePromotion = await readTaskStoreMode(f.id, f.r1)
    await assert.rejects(recheckTaskStoreMode(f.id, beforePromotion, f.r2), { code: 'stale-revision' })
  })
})

test('malformed, unknown and history-inconsistent manifests cannot select a mode on open or re-entry', async (t) => {
  const f = await fixture(t)
  const invalidR2 = await f.withManifest({ revision: 2, payload: { ...f.r2.manifest.payload, storeGeneration: '' } })
  const unknown = await f.withManifest({ revision: 4 })
  const wrongCommitment = await f.withManifest({ payload: { ...f.r3.manifest.payload,
    inheritedHeld: { ...f.r3.manifest.payload.inheritedHeld, sha256: '00'.repeat(32) } } })
  const badChecksum = { ...f.r1, recordBytes(kind, id) {
    const bytes = f.r1.recordBytes(kind, id)
    if (kind !== actionAllowanceKind || id !== taskManifestId) return bytes
    const envelope = JSON.parse(Buffer.from(bytes).toString('utf8'))
    return Buffer.from(JSON.stringify({ ...envelope, checksum: '00'.repeat(32) }))
  } }
  const missingBytes = { ...f.r2, recordBytes: () => null }
  const mismatchedRow = { ...f.r2, manifest: f.r1.manifest }
  const cases = [
    [invalidR2, { message: 'invalid-store-manifest' }], [unknown, { message: 'invalid-store-manifest' }],
    [badChecksum, { code: 'corrupt-record' }], [wrongCommitment, { code: 'corrupt-record' }],
    [missingBytes, { code: 'corrupt-record' }], [mismatchedRow, { code: 'corrupt-record' }],
  ]
  await f.observe(async () => {
    const opened = await readTaskStoreMode(f.id, f.r3)
    for (const [damaged, refusal] of cases) {
      for (const options of [undefined, { requireL1: true }]) {
        await assert.rejects(readTaskStoreMode(f.id, damaged, options), refusal)
      }
      await assert.rejects(recheckTaskStoreMode(f.id, opened, damaged), refusal)
    }
  })
})

test('re-entry refuses a changed generation independently of the installed mode', async (t) => {
  const firstStore = await fixture(t)
  const secondStore = await fixture(t)
  assert.notEqual(firstStore.generation, secondStore.generation)
  await firstStore.observe(async () => {
    for (const revision of ['r2', 'r3']) {
      const opened = await readTaskStoreMode(firstStore.id, firstStore[revision])
      const current = await readTaskStoreMode(firstStore.id, secondStore[revision])
      assert.equal(opened.mode, current.mode)
      assert.equal(current.storeGeneration, secondStore.generation)
      await assert.rejects(recheckTaskStoreMode(firstStore.id, opened, secondStore[revision]), { code: 'stale-revision' })
    }
  })
})
