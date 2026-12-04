import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { constants, existsSync, readFileSync, readSync } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { config, projectDirectory, second, time } from './fixture.mjs'

const [role, root, releasedPackage, effectLedger] = process.argv.slice(2)
assert.ok(['review', 'pre-entry', 'handler', 'handler-result'].includes(role))
const manifest = JSON.parse(await fs.readFile(join(releasedPackage, 'package.json'), 'utf8'))
assert.equal(manifest.name, '@leonardo-tales/action-gateway')
assert.equal(manifest.version, '0.2.0')
const { createActionGateway } = await import(pathToFileURL(join(releasedPackage, manifest.exports['.'].import)))
const options = config(root)
const stateLock = join(await projectDirectory(root, 'state'), '.writer.lock')
const audit = await projectDirectory(root, 'audit')
const auditLock = join(audit, '.writer.lock')
const operationId = 'operation-' + createHash('sha256').update(JSON.stringify(second.operationKey)).digest('hex')
const calls = { review: 0, handler: 0, resultReturned: 0 }
let paused = false

function reportBarrier(extra = {}) {
  assert.equal(paused, false)
  paused = true
  process.send({ type: 'barrier', role, pid: process.pid, calls, ...extra })
}

async function pause() {
  const resume = once(process, 'message')
  reportBarrier()
  const [message] = await resume
  assert.deepEqual(message, { type: 'continue' })
}

options.review = async () => {
  calls.review++
  if (role !== 'review') return 'APPROVED'
  await pause()
  return 'DENIED'
}
options.tool.execute = async () => {
  calls.handler++
  if (role === 'handler') await pause()
  await fs.appendFile(effectLedger, second.operationKey + '\n', { mode: 0o600 })
  calls.resultReturned++
  return { outcome: 'executed', evidenceId: 'synthetic-export' }
}

if (role === 'pre-entry') {
  // The released gateway calls its synchronous host clock again after installing
  // the permit and releasing both writers, just before invoking the adapter.
  options.now = () => {
    if (paused || existsSync(stateLock) || existsSync(auditLock)) return time
    const line = readFileSync(join(audit, 'events.jsonl'), 'utf8').trimEnd().split('\n').at(-1)
    const event = line && JSON.parse(line).event
    if (event?.type !== 'execution-authority-granted' || event.subjectRef.id !== operationId) return time
    assert.equal(event.observationCode, 'ephemeral-permit-created')
    assert.equal(calls.handler, 0)
    reportBarrier({ operationId })
    // The clock cannot await IPC. Only the parent's pipe byte releases this stop.
    const byte = Buffer.alloc(1)
    const wait = new Int32Array(new SharedArrayBuffer(4))
    const deadline = performance.now() + 30_000
    for (;;) {
      assert.ok(performance.now() < deadline, 'timed out waiting for the operator')
      try { assert.equal(readSync(0, byte), 1); break }
      catch (error) {
        if (error.code !== 'EAGAIN') throw error
        Atomics.wait(wait, 0, 0, 10)
      }
    }
    assert.equal(byte[0], 1)
    return time
  }
}
if (role === 'handler-result') {
  // Observe the released gateway requesting the state writer to persist the
  // completed adapter result. The original lock acquisition proceeds on resume.
  const open = fs.open
  fs.open = async (path, flags, ...args) => {
    if (!paused && calls.resultReturned === 1 && path === stateLock && (flags & constants.O_EXCL)) await pause()
    return open(path, flags, ...args)
  }
  syncBuiltinESMExports()
}

const gateway = await createActionGateway(options)
const receipt = await gateway.execute(second)
assert.ok(paused, 'released worker completed without reaching the requested continuation')
await new Promise((resolve, reject) => process.send({ type: 'result', receipt, calls }, e => e ? reject(e) : resolve()))
process.disconnect()
