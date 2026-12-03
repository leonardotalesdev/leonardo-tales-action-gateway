import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { dirname, join, relative } from 'node:path'
import test from 'node:test'
import { fileURLToPath } from 'node:url'
import { activateTaskStoreL1, createActionGateway } from '@leonardo-tales/action-gateway'
import { config, first, persistedFiles, projectDirectory, records, second, workspace } from './fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'

// All workers and restart requests in this isolated fixture go through this host.
function maintenanceOwner(directory, taskId) {
  let accepting = true
  let restartsEnabled = true
  let active = 0
  async function submit(work) {
    if (!accepting) throw new Error('fixture admission stopped')
    active++
    try { return await work() } finally { active-- }
  }
  return {
    submit,
    async restart(work) {
      if (!restartsEnabled) throw new Error('fixture restarts stopped')
      return submit(work)
    },
    stop() { accepting = false; restartsEnabled = false },
    async runInMaintenance(target, work) {
      assert.deepEqual(target, { directory, taskId })
      assert.ok(Object.isFrozen(target))
      if (accepting || restartsEnabled || active) throw new Error('fixture maintenance unavailable')
      await work()
    },
  }
}

async function promotedTask(t) {
  const root = await workspace(t)
  const options = config(root)
  const taskId = options.task.id
  let handlerCalls = 0
  options.tool.execute = async ({ batch }) => {
    handlerCalls++
    return batch === first.input.batch ? { outcome: 'executed', evidenceId: 'effect-a' } : { outcome: 'unknown' }
  }
  const legacy = await createActionGateway(options)
  // The fixture has a single submitter and both calls finish before the offline promotion.
  await legacy.execute(first)
  await legacy.execute(second)
  const cli = process.env.ACTION_GATEWAY_TEST_PROMOTE_BIN ??
    fileURLToPath(new URL('./cli/promote-r2.js', import.meta.resolve('@leonardo-tales/action-gateway')))
  const generation = execFileSync(process.execPath, [cli, '--directory', root, '--task-id', taskId], { encoding: 'utf8' }).trim()
  assert.match(generation, /^[a-f0-9]{64}$/)
  const manifest = (await records(root, 'action-allowance')).find(({ envelope }) => envelope.record.id === 'task-allowance')
  assert.equal(manifest.envelope.record.revision, 2)
  assert.equal(manifest.envelope.record.payload.storeGeneration, generation)
  const locks = await Promise.all(['state', 'audit'].map(async area => join(await projectDirectory(root, area), '.writer.lock')))
  const host = maintenanceOwner(root, taskId)
  const activate = (runInMaintenance = host.runInMaintenance) => activateTaskStoreL1({ directory: root, taskId, runInMaintenance })
  return { root, options, taskId, host, activate, generation, manifest, locks, handlerCalls: () => handlerCalls }
}

test('public activation preserves R2 history and accounting and verifies an identical repeat without rewriting', async (t) => {
  const f = await promotedTask(t)
  const r2 = await createActionGateway(f.options)
  const success = await r2.inspect(first.operationKey)
  const unknown = await r2.inspect(second.operationKey)
  assert.partialDeepStrictEqual(success, { decision: 'EXECUTED', held: 3, settled: 4, remaining: 3 })
  assert.partialDeepStrictEqual(unknown, { decision: 'UNKNOWN', held: 3, settled: 4, remaining: 3 })
  const before = await persistedFiles(f.root)
  f.host.stop()
  assert.equal(await f.activate(), f.generation)
  const after = await persistedFiles(f.root)
  const name = relative(f.root, f.manifest.path)
  assert.notDeepEqual(after[name], before[name])
  assert.deepEqual(after, { ...before, [name]: after[name] })
  const installed = JSON.parse(after[name]).record
  assert.equal(installed.revision, 3)
  assert.deepEqual(installed.payload.sourceManifest, f.manifest.envelope)
  const r3 = await createActionGateway({ ...f.options, requireL1: true })
  assert.deepEqual(await r3.inspect(first.operationKey), success)
  assert.deepEqual(await r3.inspect(second.operationKey), unknown)
  await assertReadOnly(f, async () => assert.equal(await f.activate(), f.generation), f.locks)
  assert.equal(f.handlerCalls(), 2)
})

test('the public writer requires the target host to grant a live maintenance scope', async (t) => {
  const f = await promotedTask(t)
  const drained = Promise.withResolvers()
  const priorWork = f.host.submit(() => drained.promise)
  f.host.stop()
  try {
    await assertReadOnly(f, async () => {
      await assert.rejects(f.activate(), /fixture maintenance unavailable/)
      await assert.rejects(f.activate(true), { code: 'locked' })
      let savedWork
      await assert.rejects(f.activate(async (_target, work) => { savedWork = work }), { code: 'locked' })
      await assert.rejects(savedWork(), { code: 'locked' })
    })
  } finally {
    drained.resolve()
    await priorWork
  }
})

test('public activation rejects an uncertain manifest rename and the host keeps admission and restarts stopped', async (t) => {
  const f = await promotedTask(t)
  f.host.stop()
  const { rename, open } = fs
  let manifestRenamed = false
  let failedSyncs = 0
  fs.rename = async (source, target) => {
    await rename(source, target)
    if (target === f.manifest.path) manifestRenamed = true
  }
  fs.open = async (path, flags, ...rest) => {
    const handle = await open(path, flags, ...rest)
    if (manifestRenamed && path === dirname(f.manifest.path) && (flags & constants.O_DIRECTORY)) {
      handle.sync = async () => {
        failedSyncs++
        throw Object.assign(new Error('fixture manifest directory sync failure'), { code: 'EIO' })
      }
    }
    return handle
  }
  syncBuiltinESMExports()
  try {
    await assert.rejects(f.activate(), { code: 'write-uncertain' })
  } finally {
    Object.assign(fs, { rename, open })
    syncBuiltinESMExports()
  }
  assert.equal(failedSyncs, 1)
  assert.equal(JSON.parse(await fs.readFile(f.manifest.path)).record.revision, 3)
  await fs.access(f.locks[0])
  await assert.rejects(f.host.submit(() => assert.fail('unexpected admission')), /fixture admission stopped/)
  await assert.rejects(f.host.restart(() => assert.fail('unexpected restart')), /fixture restarts stopped/)
  assert.equal(f.handlerCalls(), 2)
})
