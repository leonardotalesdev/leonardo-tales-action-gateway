import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { lstat, readFile, writeFile } from 'node:fs/promises'
import { dirname, join, relative } from 'node:path'
import test from 'node:test'
import { pathToFileURL } from 'node:url'
import { activateTaskStoreL1, createActionGateway } from '../dist/index.js'
import { config, first, persistedFiles, records, second } from './fixture.mjs'
import { installPublishedGateway } from './i5-l1-22-archive.mjs'
import { proofScope, proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const unknown = { decision: 'UNKNOWN', reason: 'reconciliation-required', held: 3, settled: 4, remaining: 3 }
const executed = { decision: 'EXECUTED', reason: 'confirmed-success', held: 0, settled: 7, remaining: 3 }
const cases = [
  ['review denial drains on R2', 'review', { decision: 'BLOCKED', reason: 'approval-denied', held: 0, settled: 4, remaining: 6 }],
  ['terminated handler preserves its UNKNOWN hold', 'handler', unknown],
  ['returned handler result drains on R2', 'handler-result', executed],
  ['bound resolver drains on R2', 'resolver', { decision: 'EXECUTED', reason: 'reconciled-effect', held: 0, settled: 4, remaining: 6 }],
  ['prepared permit drains once on R2', 'pre-entry', executed],
]

async function verifyContinuation(t, oldPackage, oldGateway, cli, role, expected) {
  const { root, spawn } = await proofScope(t)
  const resolver = role === 'resolver'
  const target = resolver ? first : second
  const ledger = join(dirname(root), 'old-effects.log')
  await writeFile(ledger, '', { mode: 0o600 })
  const settings = config(root)
  let seedCalls = 0
  settings.tool.execute = async () => {
    seedCalls++
    return resolver ? { outcome: 'unknown' } : { outcome: 'executed', evidenceId: 'fixture-seed' }
  }
  const seed = await (await oldGateway(settings)).execute(first)
  assert.equal(seed.decision, resolver ? 'UNKNOWN' : 'EXECUTED')
  const taskId = settings.task.id
  const generation = execFileSync(process.execPath, [cli, '--directory', root, '--task-id', taskId], { encoding: 'utf8' }).trim()
  const r2 = await oldGateway(settings)
  assert.deepEqual(await r2.inspect(first.operationKey), seed)
  const manifest = (await records(root, 'action-allowance')).find(({ envelope }) => envelope.record.id === 'task-allowance')
  assert.equal(manifest.envelope.record.revision, 2)
  assert.equal(manifest.envelope.record.payload.storeGeneration, generation)
  const locks = await Promise.all(['state', 'audit'].map(area => writerPath(root, area)))
  const writersFree = async () => {
    for (const path of locks) await assert.rejects(lstat(path), { code: 'ENOENT' })
  }

  // The parent owns the only old worker and its restart route for this synthetic directory.
  let accepting = true
  function launch() {
    if (!accepting) throw new Error('fixture admission and restart stopped')
    const script = resolver ? './i5-l1-22-service-worker.mjs' : './i5-l1-22-old-worker.mjs'
    return spawn(new URL(script, import.meta.url), [role, root, oldPackage, ledger])
  }
  const worker = launch()
  const paused = await worker.next('barrier')
  assert.equal(paused.pid, worker.pid)
  assert.equal(paused.role, role)
  await writersFree()
  const live = await persistedFiles(root)
  if (resolver) {
    assert.partialDeepStrictEqual(paused, { resolverCalls: 1, clockCalls: 0, context: {
      subject: { operationKey: target.operationKey, storeGeneration: generation, observedPrefix: 'reconciliation-required' },
    } })
  } else {
    assert.deepEqual(paused.calls, { review: 1, handler: Number(role === 'handler' || role === 'handler-result'),
      resultReturned: Number(role === 'handler-result') })
    const journal = Object.keys(live).find(path => path.endsWith('/events.jsonl'))
    const { event } = JSON.parse(live[journal].toString().trimEnd().split('\n').at(-1))
    assert.equal(event.type, role === 'review' ? 'approval-requested' : 'execution-authority-granted')
    if (role === 'pre-entry') {
      assert.equal(event.subjectRef.id, paused.operationId)
      assert.equal(event.observationCode, 'ephemeral-permit-created')
    }
  }
  accepting = false
  const activate = () => activateTaskStoreL1({ directory: root, taskId, async runInMaintenance(target, work) {
    assert.deepEqual(target, { directory: root, taskId })
    if (accepting || !worker.trace().exit) throw new Error('fixture old worker active')
    await work()
  } })
  assert.throws(launch, /fixture admission and restart stopped/)
  await assert.rejects(activate(), /fixture old worker active/)
  assert.deepEqual(await persistedFiles(root), live)

  if (role === 'handler') {
    await worker.kill()
    assert.deepEqual(await persistedFiles(root), live)
  } else {
    if (role === 'pre-entry') worker.releaseWriter()
    else worker.send({ type: 'continue' })
    const result = await worker.result()
    if (resolver) {
      assert.partialDeepStrictEqual(result, { resolverCalls: 1, clockCalls: 2,
        receipt: { status: 'applied', outcome: 'reconciled-effect', operationKey: target.operationKey } })
    } else {
      assert.partialDeepStrictEqual(result.receipt, expected)
      assert.deepEqual(result.calls, { review: 1, handler: Number(role !== 'review'), resultReturned: Number(role !== 'review') })
    }
  }
  await writersFree()
  const drained = await r2.inspect(target.operationKey)
  assert.partialDeepStrictEqual(drained, expected)
  const effects = await readFile(ledger, 'utf8')
  assert.equal(effects, role === 'pre-entry' || role === 'handler-result' ? second.operationKey + '\n' : '')
  const before = await persistedFiles(root)
  assert.equal(await activate(), generation)
  await writersFree()
  const after = await persistedFiles(root)
  const name = relative(root, manifest.path)
  const wrapper = JSON.parse(after[name]).record
  assert.equal(wrapper.revision, 3)
  assert.deepEqual(wrapper.payload.sourceManifest, manifest.envelope)
  assert.deepEqual(after, { ...before, [name]: after[name] })
  assert.throws(launch, /fixture admission and restart stopped/)
  const enabled = await createActionGateway({ ...settings, requireL1: true })
  assert.deepEqual(await enabled.inspect(target.operationKey), drained)
  assert.deepEqual(await persistedFiles(root), after)
  assert.equal(await readFile(ledger, 'utf8'), effects)
  assert.equal(seedCalls, 1)
}

test('L1-16 published continuations finish on fenced R2 before cutover', async t => {
  const oldPackage = await installPublishedGateway(t)
  if (!oldPackage) return t.skip('published v0.2.0 archive unavailable offline')
  const metadata = JSON.parse(await readFile(join(oldPackage, 'package.json')))
  const { createActionGateway: oldGateway } = await import(pathToFileURL(join(oldPackage, metadata.exports['.'].import)))
  const cli = join(oldPackage, metadata.bin['lt-action-gateway-promote-r2'])
  for (const [name, role, expected] of cases) {
    await t.test(name, { timeout: proofTimeout }, t => verifyContinuation(t, oldPackage, oldGateway, cli, role, expected))
  }
})
