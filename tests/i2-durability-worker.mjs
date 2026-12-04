import assert from 'node:assert/strict'
import { once } from 'node:events'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { dirname, join, relative } from 'node:path'
import { projectDirectory } from './fixture.mjs'
import { verifyFixtureCutover } from './i2-fixture.mjs'

const [root, serialized] = process.argv.slice(2)
const { projectId, operationKey, attemptPath, closedRecord, completionLine, mode, fault } = JSON.parse(serialized)
const stateBase = await projectDirectory(root, 'state')
const auditBase = await projectDirectory(root, 'audit')
const stateLock = join(stateBase, '.writer.lock')
const auditLock = join(auditBase, '.writer.lock')
const auditPath = join(auditBase, 'events.jsonl')
const attemptDirectory = dirname(attemptPath)
const target = mode === 'append-result' ? auditPath : attemptPath
const trace = []
let renamed
let unlinked
let injected = 0

async function barrier(type) {
  const pending = once(process, 'message')
  process.send({ type })
  const [message] = await pending
  assert.equal(message.type, 'continue')
}

function record(type, path) {
  trace.push([type, relative(root, path) || '.'])
}

async function fail(stage, code = 'EIO', pause = true) {
  injected++
  if (pause) await barrier(stage)
  throw Object.assign(new Error('injected ' + stage), { code })
}

const { open, rename, unlink } = fs
fs.open = async (path, flags, ...rest) => {
  const lock = path === stateLock || path === auditLock
  const acquiring = lock && (flags & constants.O_EXCL) !== 0
  if (acquiring) record('acquire', path)
  const handle = await open(path, flags, ...rest)
  if (acquiring) record('acquired', path)
  if (path === attemptPath || path === auditPath) record('read', path)
  if (typeof path === 'string' && path.startsWith(target + '.tmp-')) {
    const sync = handle.sync.bind(handle)
    handle.sync = async () => {
      if (fault === 'temporary-file-sync') await fail(fault)
      await sync()
      record('temporary-synced', target)
    }
  }
  if ((flags & constants.O_DIRECTORY) !== 0) {
    const sync = handle.sync.bind(handle)
    handle.sync = async () => {
      record('sync', path)
      if (fault === 'data-directory-sync' && path === renamed) await fail(fault)
      if (fault === 'post-unlink-sync' && path === stateBase && unlinked === stateLock) await fail(fault)
      if (fault === 'reread-sync' && path === attemptDirectory) await fail(fault, 'EIO', false)
      return sync()
    }
  }
  return handle
}
fs.rename = async (source, path) => {
  if (path === target && fault === 'pre-rename') await fail(fault, 'ENOSPC')
  await rename(source, path)
  if (path === target) {
    renamed = dirname(path)
    record('renamed', path)
  }
}
fs.unlink = async (path) => {
  if (path === stateLock && fault === 'pre-unlink') await fail(fault)
  await unlink(path)
  if (path === stateLock || path === auditLock) {
    unlinked = path
    record('unlinked', path)
  }
}
syncBuiltinESMExports()

const { openLocalAuditPort, openLocalRecordStore, openProtectedTaskStore } = await import('../dist/internal/local-store.js')
const { readProtectedAccounting } = await import('../dist/internal/protected-accounting.js')
let entered = false

async function work() {
  if (mode === 'hold-state') {
    const state = await openLocalRecordStore(join(root, 'state'), projectId)
    return state.exclusive(() => barrier('state-held'))
  }
  if (mode === 'hold-audit') {
    const audit = await openLocalAuditPort(join(root, 'audit'), projectId, {
      async checkpoint(stage) {
        if (stage === 'temporary-synced') await fail('audit-held', 'EIO')
      },
    })
    return audit.appendLine(() => completionLine)
  }
  const store = await openProtectedTaskStore(root, projectId)
  if (mode === 'read') return readProtectedAccounting(store, verifyFixtureCutover, operationKey)
  return store.exclusive(verifyFixtureCutover, async (scope) => {
    entered = true
    if (mode === 'hold-pair') return barrier('pair-held')
    if (mode === 'append-result') await scope.appendLine(() => completionLine)
    else {
      assert.equal(mode, 'close-attempt')
      await scope.save(closedRecord, 3)
    }
    return scope.observe(async ({ state }) => (await state.read('gateway-attempts', closedRecord.id)).revision)
  })
}

let outcome
try {
  const value = await work()
  if (fault === 'lost-ack') {
    assert.equal(value, 4)
    await barrier('durable-without-acknowledgement')
  }
  outcome = { value }
} catch (error) {
  outcome = { code: error.code ?? error.message, phase: error.phase, causeCode: error.cause?.code }
}
await new Promise((resolve, reject) => {
  process.send({ type: 'result', ...outcome, entered, injected, trace }, (error) => error ? reject(error) : resolve())
})
process.disconnect()
