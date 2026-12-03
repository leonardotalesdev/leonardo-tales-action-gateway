import assert from 'node:assert/strict'
import { fork } from 'node:child_process'
import { once } from 'node:events'
import { appendFile, readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { config, first, second, time } from './fixture.mjs'

const [role, root, oldPackage, ledger] = process.argv.slice(2)
const manifest = JSON.parse(await readFile(join(oldPackage, 'package.json')))
const { createActionGateway, createTrustedReconciliationHost } = await import(
  pathToFileURL(join(oldPackage, manifest.exports['.'].import)).href)
const report = message => new Promise((resolve, reject) => {
  process.send(message, error => error ? reject(error) : resolve())
})

async function commandAfter(message) {
  const next = once(process, 'message')
  await report(message)
  return (await next)[0].type
}

async function holdResolver() {
  let resolverCalls = 0
  let clockCalls = 0
  const host = await createTrustedReconciliationHost({
    directory: root, taskId: config(root).task.id,
    host: {
      actorId: 'fixture-operator',
      now() { clockCalls++; return time },
      async resolveEvidence(context) {
        const { requestId, actorId, evidenceRef, subject: { observedPrefix, subjectDigest, expectedState } } = context
        assert.equal(observedPrefix, 'reconciliation-required')
        resolverCalls++
        assert.equal(await commandAfter({ type: 'barrier', role, pid: process.pid, context, resolverCalls, clockCalls }), 'continue')
        return {
          status: 'confirmed-effect', qualifiedAt: time, evidenceDigest: 'a'.repeat(64), effectOccurredDigest: 'b'.repeat(64),
          binding: { requestId, actorId, evidenceRef, subjectDigest, expectedState },
        }
      },
    },
  })
  const receipt = await host.reconcile({
    requestId: 'l1-22-resolver', operationKey: first.operationKey, evidenceRef: { id: 'l1-22-fixture', revision: 1 },
  })
  return { type: 'result', role, receipt, resolverCalls, clockCalls }
}

async function ordinaryService() {
  const settings = config(root)
  settings.tool.execute = async input => {
    assert.deepEqual({ ...input }, second.input)
    await appendFile(ledger, JSON.stringify({ operationKey: second.operationKey, role: 'supervisor', pid: process.pid }) + '\n')
    return { outcome: 'executed', evidenceId: 'fixture-restart' }
  }
  const gateway = await createActionGateway(settings)
  assert.equal(await gateway.inspect(second.operationKey), null)
  if (role === 'old-service') {
    process.exitCode = 75
    return { type: 'service-opened' }
  }
  return { type: 'service-result', receipt: await gateway.execute(second) }
}

async function runService(childRole, expectedMessage, expectedExit) {
  const child = fork(new URL(import.meta.url), [childRole, root, oldPackage, ledger], {
    execArgv: [], stdio: ['ignore', 'ignore', 'inherit', 'ipc'],
  })
  const reports = []
  child.on('message', message => reports.push(message))
  const [code, signal] = await once(child, 'close')
  assert.deepEqual([code, signal], [expectedExit, null])
  assert.deepEqual(reports.map(({ type }) => type), [expectedMessage])
  return { pid: child.pid, receipt: reports[0].receipt, code }
}

async function supervise() {
  // This service actually ran, opened the old Gateway, then exited unsuccessfully.
  // Its exit queues one automatic restart. IPC controls when the restart is due.
  const old = await runService('old-service', 'service-opened', 75)
  let next = await commandAfter({ type: 'barrier', role, pid: process.pid, exitedPid: old.pid, exitCode: old.code, restartQueued: true })
  let restartsEnabled = true
  if (next === 'disable-restarts') {
    restartsEnabled = false
    next = await commandAfter({ type: 'disarmed', role, restartsEnabled })
  }
  assert.equal(next, 'continue')
  if (!restartsEnabled) return { type: 'result', role, suppressed: true, spawned: [] }
  const replacement = await runService('replacement', 'service-result', 0)
  return { type: 'result', role, suppressed: false, spawned: [replacement.pid], receipt: replacement.receipt }
}

let result
if (role === 'resolver') result = await holdResolver()
else if (role === 'supervisor') result = await supervise()
else {
  assert.ok(['old-service', 'replacement'].includes(role))
  result = await ordinaryService()
}
await report(result)
process.disconnect()
