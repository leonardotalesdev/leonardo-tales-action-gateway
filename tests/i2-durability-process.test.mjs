import assert from 'node:assert/strict'
import { lstat, writeFile } from 'node:fs/promises'
import { dirname, join, relative } from 'node:path'
import test from 'node:test'
import { first, persistedFiles } from './fixture.mjs'
import { createMarkedSuccess, replaceFixtureRecord } from './i2-fixture.mjs'
import { proofScope, proofTimeout, writerPath } from './reconciliation-process-proof-fixture.mjs'

const workerUrl = new URL('./i2-durability-worker.mjs', import.meta.url)
const options = { timeout: proofTimeout }

async function fixture(t, { omitResult = false } = {}) {
  const { root, spawn } = await proofScope(t)
  const { projectId, attemptRecord, auditFile, journalBytes } = await createMarkedSuccess(t, root)
  const closed = await persistedFiles(root)
  const closedRecord = attemptRecord.envelope.record
  await replaceFixtureRecord(attemptRecord, { revision: 3, payload: { ...closedRecord.payload, phase: 'reserved' } })
  const confirmed = await persistedFiles(root)
  const lastLine = journalBytes.lastIndexOf(0x0a, journalBytes.length - 2) + 1
  const completionLine = journalBytes.subarray(lastLine, -1).toString('utf8')
  assert.equal(JSON.parse(completionLine).event.observationCode, 'confirmed-success')
  if (omitResult) await writeFile(auditFile, journalBytes.subarray(0, lastLine))
  const initial = await persistedFiles(root)
  return {
    root, projectId, initial, confirmed, closed, closedResult: closedRecord.payload.result,
    attempt: relative(root, attemptRecord.path), audit: relative(root, auditFile),
    stateLock: relative(root, await writerPath(root, 'state')), auditLock: relative(root, await writerPath(root, 'audit')),
    start(mode, fault) {
      return spawn(workerUrl, [root, JSON.stringify({ projectId, operationKey: first.operationKey,
        attemptPath: attemptRecord.path, closedRecord, completionLine, mode, fault })],
      { timeout: proofTimeout, killSignal: 'SIGKILL' })
    },
  }
}

async function atBarrier(worker, stage) {
  const message = await worker.next(stage, 'result')
  assert.equal(message.type, stage, JSON.stringify(message))
}

async function resume(worker) {
  worker.send({ type: 'continue' })
  return worker.result()
}

function errorResult(result, code) {
  assert.equal(result.code, code)
  assert.equal(Object.hasOwn(result, 'value'), false)
}

function lockTrace(result) {
  return result.trace.filter(([event]) => ['acquire', 'acquired', 'unlinked'].includes(event))
}

function pairTrace(f) {
  return [['acquire', f.stateLock], ['acquired', f.stateLock], ['acquire', f.auditLock], ['acquired', f.auditLock],
    ['unlinked', f.auditLock], ['unlinked', f.stateLock]]
}

async function blocked(f, held, mode = 'read') {
  const result = await f.start(mode).result()
  errorResult(result, 'locked')
  assert.equal(result.entered, false)
  assert.equal(result.injected, 0)
  const expected = held === 'state' ? [['acquire', f.stateLock]]
    : [['acquire', f.stateLock], ['acquired', f.stateLock], ['acquire', f.auditLock], ['unlinked', f.stateLock]]
  assert.deepEqual(lockTrace(result), expected)
  assert.equal(result.trace.some(([event]) => event === 'read' || event === 'renamed'), false)
}

async function assertFiles(f, expected, retained = []) {
  const files = await persistedFiles(f.root)
  for (const lock of retained) {
    assert.deepEqual(JSON.parse(files[lock]), { schemaVersion: 'local-writer-lock/v0.1', projectId: f.projectId })
    delete files[lock]
  }
  assert.deepEqual(files, expected)
}

async function observe(f, expected, outstandingBytes) {
  const result = await f.start('read').result()
  assert.deepEqual(lockTrace(result), pairTrace(f))
  assert.equal(result.code, undefined)
  assert.equal(result.injected, 0)
  const closed = outstandingBytes === 0
  assert.partialDeepStrictEqual(result.value, {
    journalBytes: expected[f.audit].length, outstandingBytes,
    selected: { result: closed ? { status: 'confirmed-success' } : null },
    totals: { cap: 10, remaining: 6, held: closed ? 0 : 4, settled: closed ? 4 : 0 },
    slots: { result: outstandingBytes === 3246 ? 'outstanding' : 'spent',
      interruption: closed ? 'retired' : 'outstanding', qualification: closed ? 'retired' : 'outstanding',
      terminal: closed ? 'native' : null },
  })
  // A fresh observer must synchronize supporting data directories after acquiring A
  // and before reading the attempt or journal. Include the parents of their entries.
  const acquired = result.trace.findIndex(([event, path]) => event === 'acquired' && path === f.auditLock)
  const firstRead = result.trace.findIndex(([event]) => event === 'read')
  assert.ok(firstRead > acquired)
  const fence = result.trace.slice(acquired + 1, firstRead).filter(([event]) => event === 'sync').map(([, path]) => path)
  const stateBase = dirname(f.stateLock)
  for (const path of [stateBase, dirname(f.auditLock), 'state', 'audit', '.', '..',
    ...['tasks', 'runs', 'execution', 'proposals', 'approval-requests', 'approval-decisions', 'gateway-attempts',
      'action-allowance'].map((kind) => join(stateBase, kind))]) {
    assert.ok(fence.includes(path), 'missing directory sync before reread of ' + path)
  }
  for (const path of [f.audit, f.attempt]) assert.ok(result.trace.some(([event, file]) => event === 'read' && file === path))
  await assertFiles(f, expected)
  return result.value
}

function durableReplacement(result, target) {
  const synced = result.trace.findIndex(([event, path]) => event === 'temporary-synced' && path === target)
  const renamed = result.trace.findIndex(([event, path]) => event === 'renamed' && path === target)
  const directorySynced = result.trace.slice(renamed + 1).some(([event, path]) => event === 'sync' && path === dirname(target))
  assert.ok(synced >= 0 && renamed > synced && directorySynced, JSON.stringify(result.trace))
}

test('separate writers persist the result and close before a fresh reader projects settlement', options, async (t) => {
  const f = await fixture(t, { omitResult: true })
  await observe(f, f.initial, 3246)
  const appended = await f.start('append-result').result()
  assert.equal(appended.value, 3)
  assert.deepEqual(lockTrace(appended), pairTrace(f))
  durableReplacement(appended, f.audit)
  await observe(f, f.confirmed, 2272)
  const closed = await f.start('close-attempt').result()
  assert.equal(closed.value, 4)
  assert.deepEqual(lockTrace(closed), pairTrace(f))
  durableReplacement(closed, f.attempt)
  await observe(f, f.closed, 0)
})

for (const [mode, barrier, held] of [['hold-state', 'state-held', 'state'], ['hold-audit', 'audit-held', 'audit'],
  ['hold-pair', 'pair-held', 'state']]) {
  test(mode + ' fences both an independent observation and a write until release', options, async (t) => {
    const f = await fixture(t, { omitResult: true })
    const holder = f.start(mode)
    await atBarrier(holder, barrier)
    await blocked(f, held)
    await blocked(f, held, 'close-attempt')
    const result = await resume(holder)
    if (mode === 'hold-audit') {
      errorResult(result, 'EIO') // the synthetic append stops after its temporary file is synced
      assert.equal(result.injected, 1)
    } else {
      assert.equal(result.code, undefined)
      if (mode === 'hold-pair') assert.deepEqual(lockTrace(result), pairTrace(f))
    }
    await observe(f, f.initial, 3246)
  })
}

for (const [fault, code] of [['temporary-file-sync', 'EIO'], ['pre-rename', 'ENOSPC']]) {
  test(fault + ' failure preserves the committed bytes and releases both writers', options, async (t) => {
    const f = await fixture(t)
    const writer = f.start('close-attempt', fault)
    await atBarrier(writer, fault)
    await blocked(f, 'state')
    const result = await resume(writer)
    errorResult(result, code)
    assert.equal(result.injected, 1)
    assert.deepEqual(lockTrace(result), pairTrace(f))
    assert.equal(result.trace.some(([event]) => event === 'renamed'), false)
    await observe(f, f.confirmed, 2272)
  })
}

test('termination before rename leaves the original record authoritative and the writers retained', options, async (t) => {
  const f = await fixture(t)
  const writer = f.start('close-attempt', 'pre-rename')
  await atBarrier(writer, 'pre-rename')
  await writer.kill()
  const files = await persistedFiles(f.root)
  const temporary = Object.keys(files).filter((path) => path.startsWith(f.attempt + '.tmp-'))
  assert.equal(temporary.length, 1)
  assert.deepEqual(files[temporary[0]], f.closed[f.attempt])
  const retained = [f.stateLock, f.auditLock]
  const expected = { ...f.confirmed, [temporary[0]]: f.closed[f.attempt] }
  await blocked(f, 'state')
  await assertFiles(f, expected, retained)
})

for (const [mode, area] of [['close-attempt', 'state'], ['append-result', 'audit']]) {
  test(area + ' directory sync failure fences the visible replacement after writer exit', options, async (t) => {
    const f = await fixture(t, { omitResult: area === 'audit' })
    const expected = area === 'state' ? f.closed : f.confirmed
    const lock = area === 'state' ? f.stateLock : f.auditLock
    const writer = f.start(mode, 'data-directory-sync')
    await atBarrier(writer, 'data-directory-sync')
    await assertFiles(f, expected, [f.stateLock, f.auditLock])
    const owner = await lstat(join(f.root, lock), { bigint: true })
    await blocked(f, 'state')
    const result = await resume(writer)
    errorResult(result, 'write-uncertain')
    assert.equal(result.injected, 1)
    assert.equal(result.phase, undefined)
    await blocked(f, area)
    const retained = await lstat(join(f.root, lock), { bigint: true })
    assert.equal(retained.dev, owner.dev)
    assert.equal(retained.ino, owner.ino)
    await assertFiles(f, expected, [lock])
  })
}

test('cleanup failure before state lock unlink retains the lock over the committed close', options, async (t) => {
  const f = await fixture(t)
  const writer = f.start('close-attempt', 'pre-unlink')
  await atBarrier(writer, 'pre-unlink')
  await assertFiles(f, f.closed, [f.stateLock])
  const result = await resume(writer)
  errorResult(result, 'write-uncertain')
  assert.partialDeepStrictEqual(result, { injected: 1, phase: 'before-unlink', causeCode: 'EIO' })
  durableReplacement(result, f.attempt)
  await blocked(f, 'state')
  await assertFiles(f, f.closed, [f.stateLock])
})

test('post-unlink failure withholds acknowledgement and a fresh reader must sync and verify the close', options, async (t) => {
  const f = await fixture(t)
  const writer = f.start('close-attempt', 'post-unlink-sync')
  await atBarrier(writer, 'post-unlink-sync')
  await assertFiles(f, f.closed)
  const result = await resume(writer)
  errorResult(result, 'write-uncertain')
  assert.partialDeepStrictEqual(result, { injected: 1, phase: 'after-unlink', causeCode: 'EIO' })
  assert.deepEqual(lockTrace(result), pairTrace(f))
  durableReplacement(result, f.attempt)
  const failed = await f.start('read', 'reread-sync').result()
  errorResult(failed, 'EIO')
  assert.equal(failed.injected, 1)
  assert.deepEqual(lockTrace(failed), pairTrace(f))
  assert.equal(failed.trace.some(([event]) => event === 'read'), false)
  const recovered = await observe(f, f.closed, 0)
  assert.deepStrictEqual(recovered.selected.result, f.closedResult)
})

test('a writer lost after durable close leaves the exact result observable on each reopen', options, async (t) => {
  const f = await fixture(t)
  const writer = f.start('close-attempt', 'lost-ack')
  await atBarrier(writer, 'durable-without-acknowledgement')
  await writer.kill()
  assert.equal(writer.trace().phases.some(({ type }) => type === 'result'), false)
  const committed = await observe(f, f.closed, 0)
  assert.deepEqual(await observe(f, f.closed, 0), committed)
})
