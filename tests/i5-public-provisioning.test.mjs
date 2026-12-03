import assert from 'node:assert/strict'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { basename, join, relative } from 'node:path'
import test from 'node:test'
import { activateTaskStoreL1, createActionGateway, provisionTaskStoreL1 } from '@leonardo-tales/action-gateway'
import { config, first, persistedFiles, projectDirectory, workspace } from './fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'

async function fixture(t) {
  const root = await workspace(t)
  const settings = config(root)
  const { task, approverId, tool } = settings
  let calls = 0
  settings.timeoutMs = 2_000
  settings.review = async () => 'PENDING'
  tool.execute = async () => { calls++; throw new Error('unexpected tool dispatch') }
  const configuration = { task, approverId, action: tool.id, revision: tool.revision, timeoutMs: settings.timeoutMs }
  const options = { directory: root, configuration, async runInMaintenance(target, work) {
    assert.deepEqual(target, { directory: root, taskId: task.id })
    assert.ok(Object.isFrozen(target))
    await work()
  } }
  return { root, settings, options, handlerCalls: () => calls }
}

async function captureManifestWrites(work, checkScope = () => {}) {
  const { open, rename, readdir } = fs
  const opens = []
  const installed = []
  fs.open = async (path, flags, ...args) => {
    checkScope()
    const writing = typeof flags === 'string' ? /[wa+]/.test(flags)
      : flags & (constants.O_WRONLY | constants.O_RDWR | constants.O_CREAT | constants.O_TRUNC)
    if (writing && basename(path) !== '.writer.lock') opens.push(path)
    return open(path, flags, ...args)
  }
  fs.rename = async (source, target) => {
    checkScope()
    const bytes = await fs.readFile(source)
    const { record } = JSON.parse(bytes)
    assert.equal(record.kind, 'action-allowance')
    assert.equal(record.id, 'task-allowance')
    assert.ok(source.startsWith(target + '.tmp-'))
    await rename(source, target)
    installed.push({ source, target, bytes, revision: record.revision })
  }
  fs.readdir = (...args) => { checkScope(); return readdir(...args) }
  syncBuiltinESMExports()
  try {
    const generation = await work()
    assert.deepEqual(opens, installed.map(entry => entry.source))
    return { generation, installed }
  } finally {
    Object.assign(fs, { open, rename, readdir })
    syncBuiltinESMExports()
  }
}

async function prefix(t, root, revision) {
  // Keep the original bytes written by the public entry at each stage.
  const donor = await fixture(t)
  const { generation, installed } = await captureManifestWrites(() => provisionTaskStoreL1(donor.options))
  assert.deepEqual(installed.map(row => row.revision), [1, 2, 3])
  const { target, bytes } = installed[revision - 1]
  await fs.cp(donor.root, root, { recursive: true })
  const name = relative(donor.root, target)
  await fs.writeFile(join(root, name), bytes)
  assert.deepEqual(await persistedFiles(root), { [name]: bytes })
  return { name, bytes, generation: revision >= 2 ? generation : undefined }
}

for (const start of [0, 1, 2, 3]) {
  test('package root provisions from ' + (start ? 'empty R' + start : 'a virgin directory'), async t => {
    const f = await fixture(t)
    const prior = start ? await prefix(t, f.root, start) : undefined
    const options = { ...f.options }
    if (prior?.generation) options.expectedGeneration = prior.generation
    let sessions = 0
    let inMaintenance = false
    const { generation, installed } = await captureManifestWrites(() => provisionTaskStoreL1({ ...options,
      async runInMaintenance(target, work) {
        assert.equal(++sessions, 1)
        inMaintenance = true
        try {
          await f.options.runInMaintenance(target, work)
          const final = Object.values(await persistedFiles(f.root))
          assert.equal(final.length, 1)
          assert.equal(JSON.parse(final[0]).record.revision, 3)
        } finally { inMaintenance = false }
      },
    }), () => assert.ok(inMaintenance, 'store access outside the maintenance session'))
    assert.equal(sessions, 1)
    assert.match(generation, /^[0-9a-f]{64}$/)
    if (prior?.generation) assert.equal(generation, prior.generation)
    assert.deepEqual(installed.map(row => row.revision), [1, 2, 3].slice(start))
    const after = await persistedFiles(f.root)
    const name = prior?.name ?? relative(f.root, installed[0].target)
    assert.deepEqual(Object.keys(after), [name])
    const { sourceManifest, auditPrefix, inheritedHeld } = JSON.parse(after[name]).record.payload
    assert.equal(sourceManifest.record.payload.storeGeneration, generation)
    assert.deepEqual(sourceManifest.record.payload.sourceManifest.record.payload,
      { schemaVersion: 'action-allowance/v0.1', ...options.configuration })
    assert.deepEqual([inheritedHeld.count, auditPrefix.byteLength, auditPrefix.eventCount], [0, 0, 0])
    if (start === 1) assert.deepEqual(sourceManifest.record.payload.sourceManifest, JSON.parse(prior.bytes))
    if (start === 2) assert.deepEqual(sourceManifest, JSON.parse(prior.bytes))
    if (start === 3) assert.deepEqual(after[name], prior.bytes)

    // The public receipt requires an operation. Measure it on a separate copy of the empty R3.
    const probe = await workspace(t)
    await fs.cp(f.root, probe, { recursive: true })
    const gateway = await createActionGateway({ ...f.settings, directory: probe, requireL1: true })
    const receipt = await gateway.execute(first)
    assert.partialDeepStrictEqual(receipt, { decision: 'APPROVAL_REQUIRED', held: 0, settled: 0, remaining: options.configuration.task.cap })
    assert.deepEqual(await persistedFiles(f.root), after)
    assert.equal(f.handlerCalls(), 0)
  })
}

test('public provisioning refuses a different Task configuration or generation before writing', async t => {
  const f = await fixture(t)
  const { generation } = await prefix(t, f.root, 2)
  const configuration = { ...f.options.configuration, task: { ...f.settings.task, cap: f.settings.task.cap + 1 } }
  await assertReadOnly(f, async () => {
    await assert.rejects(provisionTaskStoreL1({ ...f.options, configuration }), /task-configuration-conflict/)
    const expectedGeneration = (generation[0] === '0' ? '1' : '0') + generation.slice(1)
    await assert.rejects(provisionTaskStoreL1({ ...f.options, expectedGeneration }), { code: 'stale-revision' })
  })
})

test('public provisioning without a live maintenance scope cannot initialize the target', async t => {
  const f = await fixture(t)
  const { runInMaintenance, ...noHost } = f.options
  await assertReadOnly(f, async () => {
    await assert.rejects(provisionTaskStoreL1(noHost), { code: 'invalid-record' })
    await assert.rejects(provisionTaskStoreL1({ ...noHost, runInMaintenance: true }), { code: 'locked' })
    let saved
    await assert.rejects(provisionTaskStoreL1({ ...noHost, async runInMaintenance(_target, work) { saved = work } }), { code: 'locked' })
    await assert.rejects(saved(), { code: 'locked' })
    let detached
    await assert.rejects(provisionTaskStoreL1({ ...noHost, async runInMaintenance(_target, work) {
      detached = assert.rejects(work(), { code: 'locked' })
    } }), { code: 'locked' })
    await detached
  })
})

test('public activation still replays after valid R3 work while virgin provisioning refuses the same image', async t => {
  const f = await fixture(t)
  const generation = await provisionTaskStoreL1(f.options)
  const gateway = await createActionGateway({ ...f.settings, requireL1: true })
  assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
  const pending = await gateway.inspect(first.operationKey)
  assert.equal(pending.decision, 'APPROVAL_REQUIRED')
  const locks = await Promise.all(['state', 'audit'].map(async area => join(await projectDirectory(f.root, area), '.writer.lock')))
  await assertReadOnly(f, () => assert.rejects(provisionTaskStoreL1({ ...f.options, expectedGeneration: generation }), { code: 'corrupt-record' }))
  await assertReadOnly(f, async () => assert.equal(await activateTaskStoreL1({
    directory: f.root, taskId: f.settings.task.id, runInMaintenance: f.options.runInMaintenance,
  }), generation), locks)
  assert.deepEqual(await gateway.inspect(first.operationKey), pending)
  assert.equal(f.handlerCalls(), 0)
})

test('an unreadable R3 after rename leaves public provisioning uncertain and synthetic admission and restarts closed', async t => {
  const f = await fixture(t)
  const { name, generation } = await prefix(t, f.root, 2)
  const path = join(f.root, name)
  let installed = false, failedReads = 0
  const { open, rename } = fs
  fs.rename = async (from, to) => {
    await rename(from, to)
    if (to === path) installed = true
  }
  fs.open = async (file, ...args) => {
    const handle = await open(file, ...args)
    if (installed && file === path) {
      handle.readFile = async () => {
        failedReads++
        throw Object.assign(new Error('fixture R3 readback failure'), { code: 'EIO' })
      }
    }
    return handle
  }
  syncBuiltinESMExports()
  let accepting = true, restarts = true
  async function maintain(target, work) {
    accepting = false
    restarts = false
    await f.options.runInMaintenance(target, work)
    accepting = true
    restarts = true
  }
  try {
    await assert.rejects(provisionTaskStoreL1({ ...f.options, expectedGeneration: generation, runInMaintenance: maintain }),
      { code: 'write-uncertain' })
  } finally {
    Object.assign(fs, { open, rename })
    syncBuiltinESMExports()
  }
  assert.equal(failedReads, 1)
  assert.equal(accepting, false)
  assert.equal(restarts, false)
  const files = await persistedFiles(f.root)
  assert.deepEqual(Object.keys(files).filter(file => basename(file) !== '.writer.lock'), [name])
  assert.equal(JSON.parse(files[name]).record.revision, 3)
  assert.equal(f.handlerCalls(), 0)
})
