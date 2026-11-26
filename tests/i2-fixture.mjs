import assert from 'node:assert/strict'
import { readFile, writeFile } from 'node:fs/promises'
import { createActionGateway } from '../dist/index.js'
import { operationId } from '../dist/internal/action-allowance.js'
import { auditCapacityPolicy } from '../dist/internal/audit-capacity.js'
import { actionAllowanceKind, encodeRecordEnvelope, taskManifestId } from '../dist/internal/local-store.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { promoteTaskStore } from '../dist/internal/store-promotion.js'
import { config, first, records, workspace } from './fixture.mjs'
import { auditPath } from './reconciliation-decision-fixture.mjs'

export async function replaceFixtureRecord({ path, envelope }, patch) {
  const replacement = encodeRecordEnvelope({ ...envelope.record, ...patch }, envelope.digestVersion)
  await writeFile(path, JSON.stringify(replacement) + '\n')
  return { path, envelope: replacement }
}

const fixtureSchema = 'i2-test-cutover'

// I5 will verify the real cutover commitments. This schema exists only in tests.
export function verifyFixtureCutover({ manifest }) {
  const { schema, historicalManifest, inheritedHeld, inheritedJournalLength } = manifest.payload
  assert.equal(schema, fixtureSchema)
  return { historicalManifest, inheritedHeld: new Set(inheritedHeld), inheritedJournalLength }
}

export async function installFixtureCutover(directory, { inheritedHeld = [], inheritedJournalLength = 0 } = {}) {
  const allowance = await records(directory, actionAllowanceKind)
  const manifest = allowance.find(({ envelope }) => envelope.record.id === taskManifestId)
  assert.equal(manifest.envelope.record.revision, 2)
  return replaceFixtureRecord(manifest, {
    revision: 3,
    payload: {
      schema: fixtureSchema,
      historicalManifest: { ...manifest.envelope.record, digestVersion: manifest.envelope.digestVersion },
      inheritedHeld,
      inheritedJournalLength,
    },
  })
}

export async function createMarkedSuccess(t, directory) {
  directory ??= await workspace(t)
  const options = config(directory)
  const taskId = options.task.id
  const { projectId } = taskStoreIdentity(taskId)
  const gateway = await createActionGateway(options)
  const receipt = await gateway.execute(first)
  assert.partialDeepStrictEqual(receipt, { decision: 'EXECUTED', settled: 4, held: 0, remaining: 6 })
  const storeGeneration = await promoteTaskStore(directory, taskId)
  const allowance = await records(directory, actionAllowanceKind)
  const operation = allowance.find(({ envelope }) => envelope.record.id === operationId(first.operationKey))
  const operationRecord = await replaceFixtureRecord(operation, {
    payload: { ...operation.envelope.record.payload, auditCapacityPlan: { policy: auditCapacityPolicy } },
  })
  const manifestRecord = await installFixtureCutover(directory)
  const [attemptRecord] = await records(directory, 'gateway-attempts')
  assert.equal(attemptRecord.envelope.record.payload.phase, 'closed')
  const auditFile = await auditPath(directory)
  const journalBytes = await readFile(auditFile)
  return { directory, taskId, projectId, storeGeneration, gateway, receipt, manifestRecord, operationRecord, attemptRecord, auditFile, journalBytes }
}
