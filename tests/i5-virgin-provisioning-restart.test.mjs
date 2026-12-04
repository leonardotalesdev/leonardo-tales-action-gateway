import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { basename, dirname, join, relative } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { actionAllowanceKind, taskManifestId } from '../dist/internal/local-store.js'
import { provisionVirginTaskStore } from '../dist/internal/store-promotion.js'
import { first, persistedFiles, projectDirectory, records } from './fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { virginTaskFixture } from './i5-virgin-fixture.mjs'

// A fresh process is the only writer to this synthetic target. Kill it before
// the next stage acquires S, after the preceding writer has synced and exited.
if (process.argv[2] === '--stop-after-revision') {
  const [, , , root, configuration, revision] = process.argv
  const originalOpen = fs.open
  fs.open = async (path, flags, ...args) => {
    if (path.startsWith(join(root, 'state') + '/') && basename(path) === '.writer.lock' && (flags & constants.O_EXCL)) {
      const [row] = await records(root, actionAllowanceKind)
      if (row?.envelope.record.revision === Number(revision)) process.kill(process.pid, 'SIGKILL')
    }
    return originalOpen(path, flags, ...args)
  }
  syncBuiltinESMExports()
  await provisionVirginTaskStore(root, JSON.parse(configuration), async work => { await work() })
  assert.fail('worker completed without reaching the requested cut')
}

// Record each data replacement. Inject the fault only after the specified rename.
async function observeReplacements(work, failAtRevision, fault = 'directory-sync') {
  const revisions = []
  let installedPath
  let failures = 0
  const { open, rename } = fs
  fs.rename = async (source, target) => {
    const { record } = JSON.parse(await fs.readFile(source))
    assert.equal(record.kind, actionAllowanceKind)
    assert.equal(record.id, taskManifestId)
    await rename(source, target)
    revisions.push(record.revision)
    if (record.revision === failAtRevision) installedPath = target
  }
  fs.open = async (path, flags, ...args) => {
    const handle = await open(path, flags, ...args)
    if (installedPath && fault === 'directory-sync' && path === dirname(installedPath) && (flags & constants.O_DIRECTORY)) {
      handle.sync = async () => {
        failures++
        throw Object.assign(new Error('fixture directory sync failed'), { code: 'EIO' })
      }
    } else if (fault === 'readback' && path === installedPath) {
      handle.readFile = async () => {
        failures++
        throw Object.assign(new Error('fixture installed manifest read failed'), { code: 'EIO' })
      }
    }
    return handle
  }
  syncBuiltinESMExports()
  try {
    const result = await work()
    assert.equal(failures, failAtRevision === undefined ? 0 : 1)
    return { result, revisions }
  } finally {
    Object.assign(fs, { open, rename })
    syncBuiltinESMExports()
  }
}

for (const revision of [1, 2]) {
  test('restart after durable R' + revision + ' continues the original provisioning prefix', async (t) => {
    const f = await virginTaskFixture(t)
    const child = spawnSync(process.execPath, [fileURLToPath(import.meta.url), '--stop-after-revision', f.root,
      JSON.stringify(f.expected), String(revision)], { encoding: 'utf8', timeout: 15_000 })
    assert.ifError(child.error)
    assert.equal(child.signal, 'SIGKILL', child.stderr)
    const [row] = await records(f.root, actionAllowanceKind)
    const name = relative(f.root, row.path)
    assert.deepEqual(Object.keys(await persistedFiles(f.root)), [name])
    assert.equal(row.envelope.record.revision, revision)
    const expectedGeneration = revision === 2 ? row.envelope.record.payload.storeGeneration : undefined
    const prefix = await f.read(expectedGeneration)
    assert.equal(prefix.revision, revision)
    assert.equal(prefix.storeGeneration, expectedGeneration ?? null)

    let sessions = 0
    const { revisions, result } = await observeReplacements(() => provisionVirginTaskStore(f.root, f.expected,
      async work => { sessions++; await work() }, { expectedGeneration }))
    assert.equal(sessions, 1)
    assert.deepEqual(revisions, revision === 1 ? [2, 3] : [3])
    assert.match(result, /^[0-9a-f]{64}$/)
    if (expectedGeneration) assert.equal(result, expectedGeneration)
    const final = await persistedFiles(f.root)
    assert.deepEqual(Object.keys(final), [name])
    const r2 = JSON.parse(final[name]).record.payload.sourceManifest
    assert.deepEqual(revision === 1 ? r2.record.payload.sourceManifest : r2, row.envelope)
    assert.deepEqual(await f.read(result), { revision: 3, storeGeneration: result,
      totals: { cap: f.expected.task.cap, held: 0, settled: 0, remaining: f.expected.task.cap } })
    assert.equal(f.handlerCalls(), 0)
  })
}

function maintenanceOwner(f) {
  let accepting = true
  let restartsEnabled = true
  const maintain = async work => {
    accepting = false
    restartsEnabled = false
    await work()
    accepting = true
    restartsEnabled = true
  }
  const submit = async () => {
    if (!accepting) throw new Error('fixture admission stopped')
    return f.settings.tool.execute(first.input)
  }
  const restart = async () => {
    if (!restartsEnabled) throw new Error('fixture restart stopped')
    return submit()
  }
  return { provision: () => provisionVirginTaskStore(f.root, f.expected, maintain),
    async assertClosed() {
      await assert.rejects(submit(), /fixture admission stopped/)
      await assert.rejects(restart(), /fixture restart stopped/)
      assert.equal(f.handlerCalls(), 0)
    } }
}

for (const revision of [1, 2, 3]) {
  test('uncertain R' + revision + ' replacement keeps the host closed and the retained writer fences retries', async (t) => {
    const f = await virginTaskFixture(t)
    const host = maintenanceOwner(f)
    const { revisions } = await observeReplacements(() =>
      assert.rejects(host.provision(), { code: 'write-uncertain' }), revision)
    assert.deepEqual(revisions, [1, 2, 3].slice(0, revision))
    const [row] = await records(f.root, actionAllowanceKind)
    assert.equal(row.envelope.record.revision, revision)
    const lock = join(await projectDirectory(f.root, 'state'), '.writer.lock')
    assert.deepEqual(Object.keys(await persistedFiles(f.root)).sort(),
      [relative(f.root, row.path), relative(f.root, lock)].sort())
    await host.assertClosed()
    await assertReadOnly(f, () => assert.rejects(host.provision(), { code: 'locked' }))
    await host.assertClosed()
  })
}

test('unreadable installed R2 yields write-uncertain before T0 and keeps admission and restarts closed', async (t) => {
  const f = await virginTaskFixture(t)
  await f.initialize()
  assert.equal((await f.read()).revision, 1)
  const [r1] = await records(f.root, actionAllowanceKind)
  const host = maintenanceOwner(f)
  const { revisions } = await observeReplacements(() =>
    assert.rejects(host.provision(), { code: 'write-uncertain' }), 2, 'readback')
  assert.deepEqual(revisions, [2])
  const files = await persistedFiles(f.root)
  const name = relative(f.root, r1.path)
  assert.deepEqual(Object.keys(files).filter(path => basename(path) !== '.writer.lock'), [name])
  const installed = JSON.parse(files[name])
  assert.equal(installed.record.revision, 2)
  assert.deepEqual(installed.record.payload.sourceManifest, r1.envelope)
  await host.assertClosed()
})
