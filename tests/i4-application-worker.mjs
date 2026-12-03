import assert from 'node:assert/strict'
import { once } from 'node:events'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { dirname, join } from 'node:path'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import { config, projectDirectory, time } from './fixture.mjs'
import { verifyFixtureCutover } from './i2-fixture.mjs'
import { proofRequest } from './reconciliation-process-proof-fixture.mjs'

const [directory, serialized] = process.argv.slice(2)
const { outcome = 'confirmed-effect', mode, invalid, failCallbacks, attestation } = JSON.parse(serialized)
const request = attestation?.request ?? proofRequest
const send = (message) => new Promise((resolve, reject) => {
  process.send(message, (error) => error ? reject(error) : resolve())
})
let resolverCalls = 0
let clockCalls = 0
let faults = 0
let trackWinner = false
const acquired = []
const syncFault = mode === 'application-directory-sync' || mode === 'post-unlink-sync'

if (mode === 'before-revision-two') {
  const collection = join(await projectDirectory(directory, 'state'), 'action-allowance')
  const { open, readFile } = fs
  fs.open = async (path, ...args) => {
    if (typeof path === 'string' && dirname(path) === collection && path.includes('.json.tmp-')) {
      const installed = await readFile(path.split('.tmp-')[0], 'utf8').catch((error) => {
        if (error.code !== 'ENOENT') throw error
      })
      const record = installed && JSON.parse(installed).record
      if (record?.id.startsWith('reconciliation-') && record.revision === 1 && record.payload.phase === 'qualified') {
        // The parent inspects the durable prefix, then kills this process before any replacement is opened.
        const command = once(process, 'message')
        await send({ type: 'before-revision-two' })
        await command
      }
    }
    return open(path, ...args)
  }
  syncBuiltinESMExports()
}

if (syncFault) {
  const state = await projectDirectory(directory, 'state')
  const collection = join(state, 'action-allowance')
  const { open, rename, unlink, readFile } = fs
  let applied = false
  let released = false
  fs.rename = async (source, target) => {
    const row = dirname(target) === collection ? JSON.parse(await readFile(source, 'utf8')).record : undefined
    await rename(source, target)
    if (row?.id.startsWith('reconciliation-') && row.revision === 2 && row.payload.phase === 'applied') applied = true
  }
  fs.unlink = async (path) => {
    await unlink(path)
    if (applied && path === join(state, '.writer.lock')) released = true
  }
  fs.open = async (path, flags, ...args) => {
    const handle = await open(path, flags, ...args)
    if (applied && (flags & constants.O_DIRECTORY) && (mode === 'application-directory-sync'
      ? path === collection : released && path === state)) {
      handle.sync = async () => {
        faults++
        throw Object.assign(new Error('injected ' + mode), { code: 'EIO' })
      }
    }
    return handle
  }
  syncBuiltinESMExports()
}

if (mode === 'pause-resolver') {
  const stateLock = join(await projectDirectory(directory, 'state'), '.writer.lock')
  const auditLock = join(await projectDirectory(directory, 'audit'), '.writer.lock')
  const { open } = fs
  fs.open = async (path, flags, ...args) => {
    const handle = await open(path, flags, ...args)
    if (trackWinner && (flags & constants.O_EXCL)) {
      if (path === stateLock) acquired.push('state')
      if (path === auditLock) {
        assert.ok((await fs.lstat(stateLock)).isFile())
        acquired.push('audit')
      }
    }
    return handle
  }
  syncBuiltinESMExports()
}

const { createProtectedReconciliationHost } = await import('../dist/internal/trusted-reconciliation-host.js')
const controller = await createProtectedReconciliationHost({
  directory, taskId: config(directory).task.id, host: {
    actorId: attestation?.finding.binding.actorId ?? 'trusted-resolver',
    now() {
      clockCalls++
      assert.ok(!failCallbacks, 'terminal replay sampled the clock')
      if (mode === 'clock-rollback' && clockCalls === 1) return new Date(Date.parse(time) + 1000).toISOString()
      return time
    },
    async resolveEvidence({ requestId, actorId, evidenceRef, subject }) {
      resolverCalls++
      assert.ok(!failCallbacks, 'terminal replay resolved evidence')
      assert.equal(subject.operationKey, request.operationKey)
      const binding = { requestId, actorId, evidenceRef, subjectDigest: subject.subjectDigest, expectedState: subject.expectedState }
      if (attestation) {
        assert.deepEqual(attestation.finding.binding, binding)
        return attestation.finding
      }
      if (outcome === 'unresolved') return { status: 'unresolved' }
      if (invalid === 'wrong-subject') binding.subjectDigest = digest('different subject')
      const finding = { status: outcome, binding, qualifiedAt: time,
        evidenceDigest: digest(invalid === 'changed-dossier' ? 'different dossier' : 'synthetic dossier') }
      if (mode === 'pause-resolver') {
        const command = once(process, 'message')
        await send({ type: 'resolving' })
        const [message] = await command
        assert.equal(message.type, 'resume')
        trackWinner = true
      }
      if (outcome === 'confirmed-effect') return { ...finding, effectOccurredDigest: digest('effect observed') }
      assert.equal(outcome, 'confirmed-no-effect')
      if (invalid !== 'finality-only') finding.effectAbsentDigest = digest('effect absent')
      if (invalid !== 'absence-only') finding.attemptFinalityDigest = digest('attempt final')
      return finding
    },
  },
}, verifyFixtureCutover)
const receipt = await controller.reconcile(request)
if (mode === 'lose-ack') {
  assert.equal(receipt.status, 'applied')
  const command = once(process, 'message')
  await send({ type: 'durable-without-acknowledgement', resolverCalls, clockCalls })
  await command
}
await send({ type: 'result', receipt, resolverCalls, clockCalls,
  ...(syncFault ? { faults } : {}), ...(trackWinner ? { acquired } : {}) })
process.disconnect()
