import { join } from 'node:path'
import { createTaskAllowance } from '../dist/internal/action-allowance.js'
import { openLocalAuditPort, openLocalRecordStore } from '../dist/internal/local-store.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { activateExistingR2TaskStore, promoteTaskStore, readVirginTaskPreflight } from '../dist/internal/store-promotion.js'
import { config, workspace } from './fixture.mjs'

export async function virginTaskFixture(t) {
  const root = await workspace(t)
  const settings = config(root)
  settings.timeoutMs = 2_000
  settings.review = async () => 'PENDING'
  let calls = 0
  settings.tool.execute = async () => { calls++; throw new Error('unexpected fixture dispatch') }
  const { task, approverId, timeoutMs, tool } = settings
  const expected = { schemaVersion: 'action-allowance/v0.1', task, action: tool.id, revision: tool.revision, approverId, timeoutMs }
  const { projectId, taskId } = taskStoreIdentity(task.id)
  const state = () => openLocalRecordStore(join(root, 'state'), projectId)
  const audit = () => openLocalAuditPort(join(root, 'audit'), projectId)
  return { root, settings, expected, projectId, taskId, state, audit, handlerCalls: () => calls,
    async initialize() {
      const port = await state()
      await audit()
      const allowance = createTaskAllowance(projectId, taskId, task.cap, expected)
      await port.exclusive((writer) => allowance.verifyManifest(writer, 'initialize'))
    },
    promote: () => promoteTaskStore(root, task.id),
    // This temporary directory has a single owner and no concurrent calls.
    activate: () => activateExistingR2TaskStore(root, task.id, (work) => work()),
    read: (expectedGeneration, configuration = expected) => readVirginTaskPreflight(root, configuration, { expectedGeneration }),
  }
}
