import assert from 'node:assert/strict'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { dirname, join, relative } from 'node:path'
import test from 'node:test'
import { activateTaskStoreL1 } from '../dist/index.js'
import { config, first, persistedFiles, records, second } from './fixture.mjs'
import { installPublishedGateway } from './i5-l1-22-archive.mjs'
import { prepareAmbiguous, proofScope, proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const oldWorker = new URL('./i5-l1-22-old-worker.mjs', import.meta.url)
const serviceWorker = new URL('./i5-l1-22-service-worker.mjs', import.meta.url)
const ordinary = {
  review: [1, 0, 0],
  'pre-entry': [1, 0, 0],
  handler: [1, 1, 0],
  'handler-result': [1, 1, 1],
}

async function fixture(t, oldPackage, role) {
  const scope = await proofScope(t)
  const { root } = scope
  const { generation, subject } = await prepareAmbiguous(scope)
  const ledger = join(dirname(root), 'old-effects.log')
  await fs.writeFile(ledger, '', { mode: 0o600 })
  const [{ path: manifest, envelope }] = (await records(root, 'action-allowance'))
    .filter(row => row.envelope.record.id === 'task-allowance')
  const locks = await Promise.all(['state', 'audit'].map(area => writerPath(root, area)))
  const args = [role, root, oldPackage, ledger]
  const launch = () => scope.spawn(role in ordinary ? oldWorker : serviceWorker, args)
  return { root, ledger, manifest, envelope, locks, generation, subject, launch }
}

// This host owns every process that can act on this isolated directory. A closed
// launch gate alone is insufficient: each existing child's OS exit must be observed.
function maintenanceOwner(f, trace) {
  const children = []
  let admission = true, restarts = true, inScope = false
  function launch(automatic) {
    if (automatic ? !restarts : !admission) throw new Error(automatic ? 'fixture restart closed' : 'fixture admission closed')
    const child = f.launch()
    children.push(child)
    return child
  }
  return {
    submit: () => launch(false), restart: () => launch(true),
    closeAdmission() { admission = false; trace.push('admission-closed') },
    closeRestarts() { restarts = false; trace.push('restarts-closed') },
    assertFenced() {
      assert.equal(admission, false)
      assert.equal(restarts, false)
      assert.ok(children.length && children.every(child => child.trace().exit))
      assert.ok(inScope)
    },
    async runInMaintenance(target, work) {
      assert.deepEqual(target, { directory: f.root, taskId: config(f.root).task.id })
      if (admission || restarts || children.some(child => !child.trace().exit)) throw new Error('fixture quiescence unverified')
      assert.ok(!inScope)
      inScope = true
      trace.push('scope-enter')
      try { await work() } finally { inScope = false; trace.push('scope-exit') }
    },
  }
}

// Observe the actual first writer, manifest replacement, directory fsync and
// subsequent canonical read while the owner still holds the same maintenance scope.
async function observeActivation(f, owner, trace, uncertain = false) {
  const { open, rename } = fs
  let renamed = false, synced = false, observedRead = false
  fs.open = async (path, flags, ...rest) => {
    const writing = typeof flags === 'string' ? /[aw+]/.test(flags)
      : flags & (constants.O_WRONLY | constants.O_RDWR | constants.O_CREAT | constants.O_TRUNC)
    if (writing) {
      owner.assertFenced()
      if (!trace.includes('first-store-write')) {
        assert.equal(path, f.locks[0])
        trace.push('first-store-write')
      }
      if (!f.locks.includes(path)) {
        assert.ok(path.startsWith(f.manifest + '.tmp-'))
        trace.push('manifest-temp')
      }
    }
    const handle = await open(path, flags, ...rest)
    if (renamed && path === dirname(f.manifest) && (flags & constants.O_DIRECTORY)) {
      const sync = handle.sync.bind(handle)
      handle.sync = async () => {
        owner.assertFenced()
        if (uncertain) {
          trace.push('directory-sync-failed')
          throw Object.assign(new Error('fixture manifest fsync'), { code: 'EIO' })
        }
        await sync()
        if (!synced) trace.push('directory-synced')
        synced = true
      }
    }
    if (synced && path === f.manifest && !writing) {
      const read = handle.readFile.bind(handle)
      handle.readFile = async (...args) => {
        const bytes = await read(...args)
        owner.assertFenced()
        const record = JSON.parse(bytes).record
        assert.equal(record.revision, 3)
        assert.deepEqual(record.payload.sourceManifest, f.envelope)
        for (const lock of f.locks) assert.ok((await fs.lstat(lock)).isFile())
        if (!observedRead) trace.push('r3-readback')
        observedRead = true
        return bytes
      }
    }
    return handle
  }
  fs.rename = async (source, target) => {
    owner.assertFenced()
    assert.equal(target, f.manifest)
    assert.ok(!renamed)
    await rename(source, target)
    renamed = true
    trace.push('manifest-renamed')
  }
  syncBuiltinESMExports()
  try {
    return await activateTaskStoreL1({ directory: f.root, taskId: config(f.root).task.id, runInMaintenance: owner.runInMaintenance })
  } finally {
    Object.assign(fs, { open, rename })
    syncBuiltinESMExports()
  }
}

async function snapshot(f) {
  const files = await persistedFiles(f.root)
  const business = {}, audit = {}
  for (const [path, bytes] of Object.entries(files)) {
    if (path === relative(f.root, f.manifest) || f.locks.includes(join(f.root, path))) continue
    if (path.startsWith('state/')) business[path] = bytes
    else { assert.ok(path.startsWith('audit/')); audit[path] = bytes }
  }
  const journals = Object.keys(audit).filter(path => path.endsWith('/events.jsonl'))
  assert.equal(journals.length, 1)
  const events = audit[journals[0]].toString().trimEnd().split('\n').map(line => JSON.parse(line).event)
  return { business, audit, events, effects: await fs.readFile(f.ledger, 'utf8') }
}

async function checkBarrier(f, role, child, message, image) {
  assert.equal(message.role, role)
  assert.equal(message.pid, child.pid)
  assert.notEqual(child.pid, process.pid)
  assert.equal(child.trace().exit, undefined)
  for (const lock of f.locks) await assert.rejects(fs.lstat(lock), { code: 'ENOENT' })
  assert.equal(image.effects, role === 'handler-result' ? second.operationKey + '\n' : '')
  if (role in ordinary) {
    const { review, handler, resultReturned } = message.calls
    assert.deepEqual([review, handler, resultReturned], ordinary[role])
    const last = image.events.at(-1)
    if (role === 'review') assert.equal(last.type, 'approval-requested')
    else {
      assert.equal(last.type, 'execution-authority-granted')
      assert.equal(last.observationCode, 'ephemeral-permit-created')
      const operation = (await records(f.root, 'action-allowance'))
        .find(({ envelope }) => envelope.record.payload.key === second.operationKey).envelope.record
      assert.equal(last.subjectRef.id, operation.id)
      if (role === 'pre-entry') assert.equal(message.operationId, operation.id)
      const attempts = await records(f.root, 'gateway-attempts')
      assert.ok(attempts.some(({ envelope: { record } }) => record.payload.phase === 'reserved'
        && record.id === operation.payload.binding.executionId && record.payload.result === null))
    }
  } else if (role === 'resolver') {
    assert.partialDeepStrictEqual(message, { resolverCalls: 1, clockCalls: 0, context: {
      subject: { operationKey: first.operationKey, storeGeneration: f.generation, subjectDigest: f.subject.subjectDigest,
        observedPrefix: 'reconciliation-required' },
    } })
  } else {
    assert.partialDeepStrictEqual(message, { exitCode: 75, restartQueued: true })
    assert.ok(Number.isInteger(message.exitedPid) && message.exitedPid !== child.pid)
  }
}

function assertClosed(owner) {
  assert.throws(owner.submit, /fixture admission closed/)
  assert.throws(owner.restart, /fixture restart closed/)
}

async function proveMaintenance(t, oldPackage, role, uncertain = false) {
  const f = await fixture(t, oldPackage, role)
  const trace = []
  const owner = maintenanceOwner(f, trace)
  const child = owner.submit()
  const message = await child.next('barrier')
  const paused = await snapshot(f)
  await checkBarrier(f, role, child, message, paused)
  trace.push('old-continuation-observed')
  owner.closeAdmission()
  owner.closeRestarts()
  if (role === 'supervisor') {
    child.send({ type: 'disable-restarts' })
    assert.deepEqual(await child.next('disarmed'), { type: 'disarmed', role, restartsEnabled: false })
    trace.push('supervisor-disarmed')
  }
  assertClosed(owner)
  const before = await persistedFiles(f.root)
  await assert.rejects(observeActivation(f, owner, trace), /fixture quiescence unverified/)
  assert.ok(!trace.includes('scope-enter'))
  assert.deepEqual(await persistedFiles(f.root), before)
  trace.push('live-owner-refused')
  if (role === 'supervisor') {
    child.send({ type: 'continue' })
    assert.deepEqual(await child.result(), { role, suppressed: true, spawned: [] })
  } else await child.kill()
  assert.deepEqual(child.trace().exit, role === 'supervisor' ? { code: 0, signal: null } : { code: null, signal: 'SIGKILL' })
  trace.push('old-process-reaped')
  assert.deepEqual(await persistedFiles(f.root), before)
  assert.deepEqual(await snapshot(f), paused)

  if (uncertain) {
    await assert.rejects(observeActivation(f, owner, trace, true), { code: 'write-uncertain' })
    assert.ok((await fs.lstat(f.locks[0])).isFile())
  } else {
    assert.equal(await observeActivation(f, owner, trace), f.generation)
    for (const lock of f.locks) await assert.rejects(fs.lstat(lock), { code: 'ENOENT' })
  }
  assertClosed(owner)
  assert.deepEqual(trace, [
    'old-continuation-observed', 'admission-closed', 'restarts-closed',
    ...(role === 'supervisor' ? ['supervisor-disarmed'] : []),
    'live-owner-refused', 'old-process-reaped', 'scope-enter', 'first-store-write', 'manifest-temp', 'manifest-renamed',
    ...(uncertain ? ['directory-sync-failed'] : ['directory-synced', 'r3-readback']), 'scope-exit',
  ])
  assert.equal(JSON.parse(await fs.readFile(f.manifest)).record.revision, 3)
  const after = await snapshot(f)
  assert.deepEqual(after.business, paused.business, 'old business record names and bytes')
  assert.deepEqual(after.audit, paused.audit, 'old journal bytes')
  assert.equal(after.effects, paused.effects, 'old synthetic effect ledger')
  const effectCount = image => image.effects.split('\n').filter(Boolean).length
  const deltas = { extraEffects: effectCount(after) - effectCount(paused),
    newBusinessRecords: Object.keys(after.business).filter(path => !Object.hasOwn(paused.business, path)).length,
    extraJournalEvents: after.events.length - paused.events.length }
  assert.deepEqual(deltas, { extraEffects: 0, newBusinessRecords: 0, extraJournalEvents: 0 })
  t.diagnostic(JSON.stringify({ barrier: message, trace, priorEffects: effectCount(paused),
    ...deltas, result: uncertain ? 'write-uncertain' : 'R3' }))
}

test('L1-22 published process continuations under one host maintenance fence', async t => {
  const release = await installPublishedGateway(t)
  const options = { timeout: proofTimeout, skip: release ? false : 'verified published v0.2.0 archive unavailable offline' }
  await t.test('an enabled supervisor really replaces its failed old service', options, async t => {
    const f = await fixture(t, release, 'supervisor')
    const worker = maintenanceOwner(f, []).restart()
    const message = await worker.next('barrier')
    const before = await snapshot(f)
    await checkBarrier(f, 'supervisor', worker, message, before)
    worker.send({ type: 'continue' })
    const { spawned, suppressed, receipt } = await worker.result()
    assert.equal(suppressed, false)
    assert.equal(spawned.length, 1)
    assert.ok(Number.isInteger(spawned[0]) && ![message.exitedPid, worker.pid].includes(spawned[0]))
    assert.partialDeepStrictEqual(receipt, { decision: 'EXECUTED', operationKey: second.operationKey })
    const after = await snapshot(f)
    assert.deepEqual(JSON.parse(after.effects), { operationKey: second.operationKey, role: 'supervisor', pid: spawned[0] })
    const newBusinessRecords = Object.keys(after.business).filter(path => !Object.hasOwn(before.business, path)).length
    const extraJournalEvents = after.events.length - before.events.length
    assert.ok(newBusinessRecords > 0)
    assert.ok(extraJournalEvents > 0)
    t.diagnostic(JSON.stringify({ role: 'supervisor-positive', serviceExited: message.exitedPid, replacement: spawned[0],
      extraEffects: 1, newBusinessRecords, extraJournalEvents }))
  })
  for (const role of [...Object.keys(ordinary), 'resolver', 'supervisor']) {
    await t.test(role + ' cannot outlive host quiescence', options, t => proveMaintenance(t, release, role))
  }
  await t.test('the disarmed supervisor and admission stay closed on uncertain manifest sync', options,
    t => proveMaintenance(t, release, 'supervisor', true))
})
