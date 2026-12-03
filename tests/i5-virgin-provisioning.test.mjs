import assert from 'node:assert/strict'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { basename, join, relative } from 'node:path'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import { actionAllowanceKind, taskManifestId } from '../dist/internal/local-store.js'
import { provisionVirginTaskStore } from '../dist/internal/store-promotion.js'
import { first, persistedFiles } from './fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { virginTaskFixture } from './i5-virgin-fixture.mjs'

// Observe the product's filesystem calls independently of its private checkpoints.
async function observeProvisioning(f, expectedGeneration) {
  const state = join(f.root, 'state', digest(f.projectId))
  const audit = join(f.root, 'audit', digest(f.projectId))
  const manifestDirectory = join(state, actionAllowanceKind)
  const manifestPath = join(manifestDirectory, digest(taskManifestId) + '.json')
  const originals = { open: fs.open, rename: fs.rename, readdir: fs.readdir, lstat: fs.lstat }
  const installed = []
  const dataOpens = []
  let inMaintenance = false
  let sessions = 0
  let inventoryReads = 0
  let pairedDirectorySynced = false
  let r3Readback = false
  function requireMaintenance() { assert.ok(inMaintenance, 'physical store access outside maintenance') }
  async function bothWritersHeld() {
    try {
      const locks = await Promise.all([state, audit].map(path => originals.lstat(join(path, '.writer.lock'))))
      return locks.every(lock => lock.isFile())
    } catch (error) {
      if (error.code === 'ENOENT') return false
      throw error
    }
  }
  fs.lstat = async (...args) => { requireMaintenance(); return originals.lstat(...args) }
  fs.readdir = async (path, ...rest) => {
    requireMaintenance()
    if (path === f.root) inventoryReads++
    return originals.readdir(path, ...rest)
  }
  fs.open = async (path, flags, ...rest) => {
    requireMaintenance()
    const writing = typeof flags === 'string' ? /[aw+]/.test(flags)
      : flags & (constants.O_WRONLY | constants.O_RDWR | constants.O_CREAT | constants.O_TRUNC)
    if (writing) {
      assert.ok(inventoryReads > 0, 'write before physical inventory')
      if (basename(path) !== '.writer.lock') dataOpens.push(path)
    }
    const handle = await originals.open(path, flags, ...rest)
    if (path === manifestDirectory && (flags & constants.O_DIRECTORY)) {
      const sync = handle.sync.bind(handle)
      handle.sync = async () => {
        await sync()
        requireMaintenance()
        pairedDirectorySynced = await bothWritersHeld()
      }
    }
    if (path === manifestPath && !writing) {
      const readFile = handle.readFile.bind(handle)
      handle.readFile = async (...args) => {
        const bytes = await readFile(...args)
        requireMaintenance()
        if (JSON.parse(bytes).record.revision === 3 && pairedDirectorySynced && await bothWritersHeld()) r3Readback = true
        return bytes
      }
    }
    return handle
  }
  fs.rename = async (from, to) => {
    requireMaintenance()
    assert.equal(to, manifestPath)
    assert.ok(from.startsWith(manifestPath + '.tmp-'))
    const envelope = JSON.parse(await fs.readFile(from))
    assert.equal(envelope.record.id, taskManifestId)
    assert.equal(envelope.record.kind, actionAllowanceKind)
    await originals.lstat(join(state, '.writer.lock'))
    if (envelope.record.revision === 3) await originals.lstat(join(audit, '.writer.lock'))
    await originals.rename(from, to)
    pairedDirectorySynced = false
    installed.push(envelope)
  }
  syncBuiltinESMExports()
  try {
    const generation = await provisionVirginTaskStore(f.root, f.expected, async (work) => {
      assert.equal(++sessions, 1)
      inMaintenance = true
      try {
        await work()
        assert.ok(r3Readback, 'R3 directory sync and canonical readback completed under both writers before maintenance returned')
      } finally {
        inMaintenance = false
      }
    }, { expectedGeneration })
    assert.equal(sessions, 1)
    assert.ok(inventoryReads > 0)
    assert.equal(dataOpens.length, installed.length)
    for (const path of dataOpens) assert.ok(path.startsWith(manifestPath + '.tmp-'))
    return { generation, installed, manifestPath }
  } finally {
    Object.assign(fs, originals)
    syncBuiltinESMExports()
  }
}

for (const start of [0, 1, 2, 3]) {
  test('single maintenance session provisions from ' + (start ? 'R' + start : 'an empty target'), async (t) => {
    const f = await virginTaskFixture(t)
    if (start >= 1) await f.initialize()
    const expectedGeneration = start >= 2 ? await f.promote() : undefined
    if (start === 3) assert.equal(await f.activate(), expectedGeneration)
    const before = await persistedFiles(f.root)
    const { generation, installed, manifestPath } = await observeProvisioning(f, expectedGeneration)
    assert.match(generation, /^[0-9a-f]{64}$/)
    if (expectedGeneration) assert.equal(generation, expectedGeneration)
    assert.deepEqual(installed.map(e => e.record.revision), [1, 2, 3].slice(start))
    const after = await persistedFiles(f.root)
    const name = relative(f.root, manifestPath)
    assert.deepEqual(Object.keys(after), [name])
    const r3 = JSON.parse(after[name])
    assert.equal(r3.record.revision, 3)
    const r2 = r3.record.payload.sourceManifest
    assert.equal(r2.record.payload.storeGeneration, generation)
    assert.deepEqual(r2.record.payload.sourceManifest.record.payload, f.expected)
    if (start === 1) assert.deepEqual(r2.record.payload.sourceManifest, JSON.parse(before[name]))
    if (start === 2) assert.deepEqual(r2, JSON.parse(before[name]))
    if (start === 3) assert.deepEqual(after, before)
    const { cap } = f.expected.task
    assert.deepEqual(await f.read(generation), { revision: 3, storeGeneration: generation, totals: { held: 0, settled: 0, remaining: cap, cap } })
    assert.equal(f.handlerCalls(), 0)
  })
}

test('provisioning refuses a different Task, configuration, generation or prior work before writing', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  const generation = await f.promote()
  const workInScope = async work => { await work() }
  const provision = (expected, expectedGeneration) => provisionVirginTaskStore(f.root, expected, workInScope, { expectedGeneration })
  const { task } = f.expected
  const wrongGeneration = (generation.startsWith('a') ? 'b' : 'a').repeat(64)
  await assertReadOnly(f, async () => {
    await assert.rejects(provision({ ...f.expected, task: { ...task, id: 'different-task' } }), { code: 'corrupt-record' })
    await assert.rejects(provision({ ...f.expected, task: { ...task, cap: task.cap + 1 } }), /task-configuration-conflict/)
    await assert.rejects(provision(f.expected, wrongGeneration), { code: 'stale-revision' })
  })

  const gateway = await createActionGateway(f.settings)
  assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
  await assertReadOnly(f, () => assert.rejects(provision(f.expected, generation), { code: 'corrupt-record' }))
  assert.equal(f.handlerCalls(), 0)
})

test('a missing, refused or expired maintenance scope cannot initialize an empty target', async (t) => {
  const f = await virginTaskFixture(t)
  let expired
  const provision = run => provisionVirginTaskStore(f.root, f.expected, run)
  await assertReadOnly(f, async () => {
    await assert.rejects(provision(undefined), { code: 'locked' })
    await assert.rejects(provision(true), { code: 'locked' })
    await assert.rejects(provision(async () => { throw new Error('fixture maintenance denied') }), /fixture maintenance denied/)
    await assert.rejects(provision(async work => { expired = work }), { code: 'locked' })
    await assert.rejects(expired(), { code: 'locked' })
    let detached
    await assert.rejects(provision(async work => {
      detached = assert.rejects(work(), { code: 'locked' })
    }), { code: 'locked' })
    await detached
  })
  assert.equal(f.handlerCalls(), 0)
})

test('subsequent protected work permits general T0 replay and ends virgin provisioning', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  const generation = await f.promote()
  assert.equal(await f.activate(), generation)
  const gateway = await createActionGateway(f.settings)
  assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
  const before = await persistedFiles(f.root)
  assert.equal(await f.activate(), generation)
  assert.deepEqual(await persistedFiles(f.root), before)
  await assertReadOnly(f, () => assert.rejects(
    provisionVirginTaskStore(f.root, f.expected, work => work(), { expectedGeneration: generation }),
    { code: 'corrupt-record' },
  ))
  assert.equal(f.handlerCalls(), 0)
})
