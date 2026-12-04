import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { lstat, readFile } from 'node:fs/promises'
import { join, relative } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import test from 'node:test'
import { activateTaskStoreL1 } from '../dist/index.js'
import { config, first, persistedFiles, records, second } from './fixture.mjs'
import { installPublishedGateway } from './i5-l1-22-archive.mjs'
import { proofScope, proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const worker = new URL('./i5-l1-16-trusted-worker.mjs', import.meta.url)
const noCalls = { handler: 0, resolver: 0, clock: 0 }

function requestFor({ operationKey }) {
  return { requestId: 'published-' + operationKey, operationKey, evidenceRef: { id: 'synthetic-evidence-' + operationKey, revision: 1 } }
}

async function requireStopped(pid) {
  const state = () => readFile('/proc/' + pid + '/status', 'utf8')
  for (let attempt = 0; attempt < 100; attempt++) {
    if (/^State:\s+T\s/m.test(await state())) return
    await delay(10)
  }
  assert.fail('published worker did not reach its stopped state')
}

test('L1-16 published trusted host', { timeout: proofTimeout }, async t => {
  const installed = await installPublishedGateway(t)
  if (!installed) { t.skip('verified published v0.2.0 archive unavailable offline'); return }
  const scope = await proofScope(t)
  const { root } = scope
  const spawn = role => scope.spawn(worker, [role, root, installed])
  const seed = await spawn('seed').result()
  assert.deepEqual(seed.result.map(r => [r.decision, r.held, r.settled, r.remaining]), [
    ['UNKNOWN', 4, 0, 6], ['UNKNOWN', 7, 0, 3],
  ])
  assert.deepEqual(seed.calls, { ...noCalls, handler: 2 })
  const { task } = config(root)
  const { bin } = JSON.parse(await readFile(join(installed, 'package.json')))
  const generation = execFileSync(process.execPath, [join(installed, bin['lt-action-gateway-promote-r2']),
    '--directory', root, '--task-id', task.id], { encoding: 'utf8' }).trim()
  assert.match(generation, /^[0-9a-f]{64}$/)
  const locks = await Promise.all(['state', 'audit'].map(area => writerPath(root, area)))
  async function free() {
    for (const lock of locks) await assert.rejects(lstat(lock), { code: 'ENOENT' })
  }
  async function command(child, msg) {
    child.send(msg)
    const { result, calls } = await child.next('reply')
    await child.next('idle')
    return { result, calls }
  }
  async function readOnly(child, msg, expected, calls) {
    await free()
    const before = await persistedFiles(root)
    assert.deepEqual(await command(child, { ...msg, locks }), { result: expected, calls })
    await free()
    assert.deepEqual(await persistedFiles(root), before)
  }

  const old = spawn('trusted')
  await old.next('idle')
  const firstRequest = requestFor(first), secondRequest = requestFor(second)
  const effect = { kind: 'reconcile', request: firstRequest, assessment: 'effect' }
  const applied = { status: 'applied', ...firstRequest, outcome: 'reconciled-effect' }
  const afterApplication = { handler: 0, resolver: 1, clock: 2 }
  const afterUnresolved = { ...afterApplication, resolver: 2 }
  await t.test('R2 applies confirmed evidence', async () => {
    assert.deepEqual(await command(old, { kind: 'open' }), { result: { opened: true }, calls: noCalls })
    assert.deepEqual(await command(old, effect), { result: applied, calls: afterApplication })
    const { result, calls } = await command(old, { kind: 'inspect' })
    assert.deepEqual([result.held, result.settled, result.remaining], [3, 4, 3])
    assert.deepEqual(calls, afterApplication)
  })
  await t.test('R2 replays exact applied evidence', () =>
    readOnly(old, effect, { ...applied, status: 'replayed' }, afterApplication))
  await t.test('R2 returns unresolved on an eligible second operation', () =>
    readOnly(old, { kind: 'reconcile', request: secondRequest, assessment: 'unresolved' },
      { status: 'unresolved', ...secondRequest }, afterUnresolved))

  await t.test('T0 preserves the stopped trusted host history', async () => {
    // The seed has exited. The coordinator owns the only surviving idle worker and its launch path.
    const before = await persistedFiles(root)
    const manifest = (await records(root, 'action-allowance')).find(row => row.envelope.record.id === 'task-allowance')
    assert.equal(manifest.envelope.record.revision, 2)
    assert.equal(manifest.envelope.record.payload.storeGeneration, generation)
    process.kill(old.pid, 'SIGSTOP')
    try {
      await requireStopped(old.pid)
      await free()
      assert.equal(await activateTaskStoreL1({ directory: root, taskId: task.id, async runInMaintenance(target, work) {
        assert.deepEqual(target, { directory: root, taskId: task.id })
        await requireStopped(old.pid)
        await work()
        await requireStopped(old.pid)
      } }), generation)
      await free()
      const after = await persistedFiles(root)
      const key = relative(root, manifest.path)
      assert.deepEqual(after, { ...before, [key]: after[key] })
      const { record } = JSON.parse(after[key])
      assert.equal(record.revision, 3)
      assert.deepEqual(record.payload.sourceManifest, manifest.envelope)
    } finally { process.kill(old.pid, 'SIGCONT') }
  })

  const refused = { status: 'refused', code: 'corrupt-storage' }
  await t.test('R3 refuses a fresh published trusted host', async () => {
    const child = spawn('trusted')
    assert.notEqual(child.pid, old.pid)
    await child.next('idle')
    await readOnly(child, { kind: 'open' }, { opened: false, code: 'corrupt-storage' }, noCalls)
    child.send({ kind: 'close' })
    assert.deepEqual(await child.result(), { result: 'closed', calls: noCalls })
  })
  await t.test('R3 refuses eligible work on a preopened published trusted host', () =>
    readOnly(old, { kind: 'reconcile', request: secondRequest, assessment: 'effect' }, refused, afterUnresolved))
  await t.test('R3 refuses applied replay on a preopened published trusted host', () =>
    readOnly(old, effect, refused, afterUnresolved))
  old.send({ kind: 'close' })
  assert.deepEqual(await old.result(), { result: 'closed', calls: afterUnresolved })
})
