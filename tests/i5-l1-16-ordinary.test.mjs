import assert from 'node:assert/strict'
import { spawnSync } from 'node:child_process'
import { lstat, readFile, realpath } from 'node:fs/promises'
import { dirname, join, relative } from 'node:path'
import test from 'node:test'
import { setTimeout as delay } from 'node:timers/promises'
import { pathToFileURL } from 'node:url'
import { activateTaskStoreL1 } from '../dist/index.js'
import { config, first, second, persistedFiles, records } from './fixture.mjs'
import { installPublishedGateway } from './i5-l1-22-archive.mjs'
import { proofScope, proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const workerURL = new URL('./i5-l1-16-ordinary-worker.mjs', import.meta.url)
const cliObserver = new URL('./i5-l1-16-observe-fs.mjs', import.meta.url)
const zeroCalls = { handler: 0, amount: 0, review: 0, clock: 0 }
const fresh = { runId: 'fresh-run', operationKey: 'fresh', input: { rows: 1, batch: 'fresh' } }
const pending = { runId: 'pending-run', operationKey: 'pending', input: { rows: 1, batch: 'pending' } }
const conflict = { ...second, input: { ...second.input, rows: 2 } }
const refusedCalls = [
  ['inspect known', 'inspect', second.operationKey], ['inspect missing', 'inspect', fresh.operationKey],
  ['exact replay', 'execute', second], ['new action', 'execute', fresh],
  ['pending continuation', 'execute', pending], ['conflicting input', 'execute', conflict],
]

async function call(worker, type, argument, pending = false) {
  worker.send({ type, argument, pending })
  const message = await worker.next('completed')
  assert.equal(message.pid, worker.pid)
  return message
}

test('L1-16 published ordinary Gateway and promotion CLI', { timeout: proofTimeout }, async t => {
  const release = await installPublishedGateway(t)
  if (!release) return t.skip('verified published v0.2.0 archive unavailable offline')
  const metadata = JSON.parse(await readFile(join(release, 'package.json')))
  const { createActionGateway } = await import(pathToFileURL(join(release, metadata.exports['.'].import)))
  const bin = join(dirname(dirname(release)), '.bin', 'lt-action-gateway-promote-r2')
  assert.equal(await realpath(bin), join(release, metadata.bin['lt-action-gateway-promote-r2']))
  const scope = await proofScope(t)
  const { root } = scope
  const settings = config(root)
  const taskId = settings.task.id
  const seed = await (await createActionGateway(settings)).execute(first)
  assert.equal(seed.decision, 'EXECUTED')
  assert.equal(await readFile(join(root, 'effects'), 'utf8'), '4\n')
  const row = (await records(root, 'action-allowance')).find(({ envelope }) => envelope.record.id === 'task-allowance')
  assert.equal(row.envelope.record.revision, 1)
  const manifest = row.path
  const locks = await Promise.all(['state', 'audit'].map(area => writerPath(root, area)))

  async function writersFree() {
    for (const path of locks) await assert.rejects(lstat(path), { code: 'ENOENT' })
  }
  async function cli(attempt) {
    const trace = join(dirname(root), attempt + '-promotion-trace.json')
    const result = spawnSync(bin, ['--directory', root, '--task-id', taskId], {
      encoding: 'utf8', timeout: 15_000,
      env: { ...process.env, NODE_OPTIONS: '--import=' + cliObserver.href,
        L16_ROOT: root, L16_MANIFEST: manifest, L16_CLI_TRACE: trace },
    })
    assert.ifError(result.error)
    assert.equal(result.signal, null)
    return { result, log: JSON.parse(await readFile(trace)) }
  }
  async function openWorker() {
    const worker = scope.spawn(workerURL, [root, manifest, release])
    const opened = await worker.next('opened')
    assert.equal(opened.pid, worker.pid)
    assert.notEqual(worker.pid, process.pid)
    assert.deepEqual(opened.calls, zeroCalls)
    assert.deepEqual(opened.log.businessWrites, [])
    return worker
  }

  let generation, originalR2, idle, reopened, idleCalls
  await t.test('R2 published CLI promotion and repeat', async () => {
    await writersFree()
    const promoted = await cli('initial')
    assert.equal(promoted.result.status, 0, promoted.result.stderr)
    assert.match(promoted.result.stdout, /^[a-f0-9]{64}\n$/)
    assert.equal(promoted.result.stderr, '')
    generation = promoted.result.stdout.trim()
    originalR2 = JSON.parse(await readFile(manifest))
    assert.equal(originalR2.record.revision, 2)
    assert.equal(originalR2.record.payload.storeGeneration, generation)
    const before = await persistedFiles(root)
    await writersFree()
    const { result, log } = await cli('repeat')
    assert.equal(result.status, 0, result.stderr)
    assert.equal(result.stdout, generation + '\n')
    assert.equal(result.stderr, '')
    assert.ok(log.manifestReads > 0)
    assert.deepEqual(log.businessWrites, [])
    assert.deepEqual(await persistedFiles(root), before)
    await writersFree()
  })
  await t.test('R2 published Gateway positive controls', async () => {
    idle = await openWorker()
    assert.deepEqual((await call(idle, 'inspect', first.operationKey)).result, seed)
    assert.deepEqual((await call(idle, 'execute', first)).result, { ...seed, replayed: true })
    assert.equal((await call(idle, 'inspect', fresh.operationKey)).result, null)
    const { result, calls } = await call(idle, 'execute', second)
    assert.partialDeepStrictEqual(result, { decision: 'EXECUTED', settled: 7, held: 0, remaining: 3 })
    assert.equal(calls.handler, 1)
    assert.deepEqual((await call(idle, 'execute', second)).result, { ...result, replayed: true })
    assert.equal((await call(idle, 'execute', conflict)).result.decision, 'CONFLICT')
    assert.equal((await call(idle, 'execute', pending, true)).result.decision, 'APPROVAL_REQUIRED')
    assert.equal((await call(idle, 'inspect', pending.operationKey)).result.decision, 'APPROVAL_REQUIRED')
    const final = await call(idle, 'inspect', second.operationKey)
    assert.deepEqual(final.result, result)
    idleCalls = final.calls
    assert.equal(idleCalls.handler, 1)
    assert.equal(await readFile(join(root, 'effects'), 'utf8'), '4\n3\n')
  })
  await t.test('R3 activation while the pre-opened process is idle', async () => {
    // The fixture owns the sole IPC admission route, with no restart mechanism.
    // All old calls have returned. Freeze the process until durable readback.
    const stopped = async () => /^State:\s+T\s+\(stopped\)/m.test(await readFile('/proc/' + idle.pid + '/status', 'utf8'))
    process.kill(idle.pid, 'SIGSTOP')
    try {
      const deadline = performance.now() + 5000
      while (!await stopped() && performance.now() < deadline) await delay(5)
      assert.ok(await stopped())
      await writersFree()
      const before = await persistedFiles(root)
      assert.equal(await activateTaskStoreL1({ directory: root, taskId, async runInMaintenance(target, work) {
        assert.deepEqual(target, { directory: root, taskId })
        assert.ok(await stopped())
        await work()
        assert.ok(await stopped())
      } }), generation)
      const installed = await readFile(manifest)
      const { record } = JSON.parse(installed)
      assert.equal(record.revision, 3)
      assert.deepEqual(record.payload.sourceManifest, originalR2)
      assert.deepEqual(await persistedFiles(root), { ...before, [relative(root, manifest)]: installed })
      await writersFree()
    } finally {
      process.kill(idle.pid, 'SIGCONT')
    }
  })
  await t.test('R3 fresh published Gateway opens', async () => {
    const before = await persistedFiles(root)
    await writersFree()
    reopened = await openWorker()
    assert.notEqual(reopened.pid, idle.pid)
    assert.deepEqual(await persistedFiles(root), before)
    await writersFree()
  })
  for (const [state, worker, expectedCalls] of [['fresh', reopened, zeroCalls], ['pre-opened', idle, idleCalls]]) {
    for (const [name, method, argument] of refusedCalls) {
      await t.test('R3 ' + state + ' Gateway ' + name, async () => {
        const before = await persistedFiles(root)
        await writersFree()
        const { error, calls, log } = await call(worker, method, argument)
        assert.equal(error?.message, 'invalid-store-manifest')
        assert.match(error.stack, /at projectManifest .*@leonardo-tales\/action-gateway\/dist\/internal\/store-manifest\.js:/)
        assert.ok(log.manifestReads > 0)
        assert.deepEqual(log.businessWrites, [])
        assert.deepEqual(calls, expectedCalls)
        assert.deepEqual(await persistedFiles(root), before)
        await writersFree()
      })
    }
    worker.send({ type: 'close' })
    assert.deepEqual(await worker.waitExit(), { code: 0, signal: null })
  }
  await t.test('R3 published CLI refuses the manifest', async () => {
    const before = await persistedFiles(root)
    await writersFree()
    const { result, log } = await cli('refusal')
    assert.equal(result.status, 1)
    assert.equal(result.stdout, '')
    assert.equal(result.stderr, 'promotion refused: invalid or unavailable history\n')
    assert.ok(log.manifestReads > 0)
    assert.deepEqual(log.lockChanges, [])
    assert.deepEqual(log.businessWrites, [])
    assert.deepEqual(await persistedFiles(root), before)
    await writersFree()
  })
})
