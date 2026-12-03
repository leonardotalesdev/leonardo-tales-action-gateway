import assert from 'node:assert/strict'
import { createProtectedReconciliationQualifier } from '../dist/internal/trusted-reconciliation-host.js'
import { config, time } from './fixture.mjs'
import { verifyFixtureCutover } from './i2-fixture.mjs'

const [directory, serialized] = process.argv.slice(2)
const { request, finding } = JSON.parse(serialized)
let resolverCalls = 0
const controller = await createProtectedReconciliationQualifier({
  directory, taskId: config(directory).task.id, host: {
    actorId: finding.binding.actorId, now: () => time,
    async resolveEvidence({ requestId, actorId, evidenceRef, subject }) {
      resolverCalls++
      assert.deepEqual(finding.binding, { requestId, actorId, evidenceRef,
        subjectDigest: subject.subjectDigest, expectedState: subject.expectedState })
      return finding
    },
  },
}, verifyFixtureCutover)
const receipt = await controller.qualify(request)
await new Promise((resolve, reject) => {
  process.send({ type: 'result', receipt, resolverCalls }, (error) => error ? reject(error) : resolve())
})
process.disconnect()
