import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import {
  auditCapacitySlots, canAppendAuditCapacity, canReserveAuditCapacity, completionReservationBytes,
  measureAuditCapacityEvent, preDispatchMaximumBytes, validateAuditCapacityEvent, verifyAuditCapacity,
} from '../dist/internal/audit-capacity.js'
import { nativeRunId, operationId } from '../dist/internal/action-allowance.js'
import { computeSnapshotChecksum as digest } from '../dist/internal/digest.js'
import {
  auditJournalByteLimit, createExecutionAuditStore, encodeExecutionAuditLine, planExecutionAuditAppend,
  readExecutionAuditBytes, validateExecutionAuditEvent,
} from '../dist/internal/execution-audit.js'
import { taskStoreIdentity } from '../dist/internal/store-manifest.js'
import { config, first, time, workspace } from './fixture.mjs'
import { auditPath, openKernel, promotedAmbiguous, startNative } from './reconciliation-decision-fixture.mjs'

const scope = taskStoreIdentity('case-17')
const { projectId } = scope
const priorHash = 'a'.repeat(64)
const maxActor = 'a'.repeat(256)

function proposalEvent(key, type, observationCode) {
  const id = operationId(key)
  return {
    schemaVersion: 'execution-audit-event/v0.1', id: `event-${digest([id, 1, type, observationCode])}`,
    ...scope, runId: nativeRunId(first.runId), occurredAt: time, type, actorId: 'action-gateway-host', observationCode,
    subjectRef: { kind: 'proposal', id, revision: 1 },
  }
}

function resultEvent(key) {
  return proposalEvent(key, 'execution-result-recorded', 'execution-unknown')
}

function paddedJournal(line, byteLength) {
  const bytes = Buffer.alloc(byteLength, 0x20)
  bytes.write(line.slice(0, -1))
  bytes[bytes.length - 1] = 0x0a
  return bytes
}

test('canonical byte sizing includes LF, the first previousHash and decimal sequence widths', () => {
  const event = resultEvent(first.operationKey)
  const expected = [[1, 908], [9, 970], [10, 971], [99, 971], [100, 972], [999, 972], [1000, 973], [9999, 973], [10000, 974]]
  for (const [sequence, bytes] of expected) {
    const previousHash = sequence === 1 ? null : priorHash
    const encoded = encodeExecutionAuditLine(event, sequence, previousHash)
    assert.equal(encoded.line, JSON.stringify(encoded.envelope) + '\n')
    assert.equal(encoded.byteLength, bytes, `sequence ${sequence}`)
    assert.equal(Buffer.byteLength(encoded.line, 'utf8'), bytes)
    assert.equal(measureAuditCapacityEvent(event, sequence, previousHash), bytes)
  }
  const widest = {
    ...event, id: 'e'.repeat(256), projectId: 'project-' + 'p'.repeat(248), taskId: 'task-' + 't'.repeat(251),
    runId: 'run-' + 'r'.repeat(252), type: 'reconciliation-decision-qualified', actorId: maxActor,
    observationCode: 'o'.repeat(256), subjectRef: { kind: 'execution', id: 's'.repeat(256), revision: Number.MAX_SAFE_INTEGER },
  }
  assert.equal(encodeExecutionAuditLine(widest, 99999, priorHash).byteLength, 2387)
})

test('planning validates raw history and preserves noncanonical but valid prior bytes', async () => {
  const previous = encodeExecutionAuditLine(resultEvent(first.operationKey), 1, null)
  const reordered = Object.fromEntries(Object.entries(previous.envelope).reverse())
  const history = Buffer.from(' ' + JSON.stringify(reordered).replace('"id":"event-', '"id":"\\u0065vent-') + ' \n')
  const original = Buffer.from(history)
  const next = resultEvent('next')
  const planned = planExecutionAuditAppend(history, projectId, next)
  const combined = Buffer.concat([history, planned.appendBytes])
  assert.notDeepEqual(history, Buffer.from(previous.line))
  assert.deepEqual(history, original)
  assert.deepEqual(combined.subarray(0, history.length), original)
  assert.equal(planned.byteLength, combined.length - original.length)
  assert.deepEqual(readExecutionAuditBytes(combined, projectId), [previous.envelope, planned.envelope])

  let persisted = original.toString('utf8')
  const store = createExecutionAuditStore({
    async read() { return persisted },
    async appendLine(build) {
      const line = build(persisted)
      if (line !== null) persisted += line + '\n'
      return line
    },
  }, projectId)
  assert.deepEqual(await store.append(next), planned.envelope)
  assert.deepEqual(Buffer.from(persisted, 'utf8'), combined)

  for (const malformed of [Buffer.from([0xc0, 0xaf]), Buffer.from([0xef, 0xbb, 0xbf])]) {
    const bytes = Buffer.concat([malformed, original])
    assert.throws(() => readExecutionAuditBytes(bytes, projectId), { code: 'corrupt-audit' })
    assert.throws(() => planExecutionAuditAppend(bytes, projectId, next), { code: 'corrupt-audit' })
  }
  assert.throws(() => planExecutionAuditAppend(combined, projectId, { ...next, actorId: 'different-host' }), { code: 'event-conflict' })
})

test('exact duplicate consumes zero bytes at the full raw journal boundary', () => {
  const event = resultEvent(first.operationKey)
  const { envelope, line } = encodeExecutionAuditLine(event, 1, null)
  const full = paddedJournal(line, auditJournalByteLimit)
  const planned = planExecutionAuditAppend(full, projectId, event)
  assert.deepEqual(planned.envelope, envelope)
  assert.equal(planned.byteLength, 0)
  assert.equal(planned.appendBytes, null)
  assert.equal(canAppendAuditCapacity(full.length, 0, planned.byteLength), true)
  const proposed = planExecutionAuditAppend(full, projectId, resultEvent('new-at-full'))
  assert.equal(proposed.byteLength, 970)
  assert.equal(canAppendAuditCapacity(full.length, 0, proposed.byteLength), false)
  assert.throws(() => planExecutionAuditAppend(full, projectId, { ...event, occurredAt: '2030-01-01T00:00:00.001Z' }), { code: 'event-conflict' })
  assert.throws(() => readExecutionAuditBytes(Buffer.concat([full, Buffer.from('\n')]), projectId), { code: 'corrupt-audit' })
})

async function producerEvents(root) {
  const bytes = await readFile(await auditPath(root))
  const journal = readExecutionAuditBytes(bytes, projectId)
  assert.deepEqual(Buffer.from(journal.map((entry) => JSON.stringify(entry) + '\n').join('')), bytes)
  return journal.map(({ event }) => event)
}

function assertProducerSize(event, expected) {
  assert.deepEqual(validateAuditCapacityEvent(event), event)
  assert.equal(measureAuditCapacityEvent(event, 10000, priorHash), expected, event.observationCode)
}

for (const [outcome, decision, resultCode] of [
  ['executed', 'EXECUTED', 'confirmed-success'], ['no-effect', 'BLOCKED', 'confirmed-failure'],
  ['unknown', 'UNKNOWN', 'execution-unknown'], ['denied', 'BLOCKED', null],
]) {
  test(`actual approval and ${outcome} producers preserve the supported byte bounds`, async (t) => {
    const root = await workspace(t)
    const options = config(root)
    let calls = 0
    options.approverId = maxActor
    options.review = async () => outcome === 'denied' ? 'DENIED' : 'APPROVED'
    options.tool.execute = async () => {
      calls++
      return outcome === 'unknown' ? { outcome } : { outcome, evidenceId: maxActor }
    }
    const receipt = await (await createActionGateway(options)).execute(first)
    const events = await producerEvents(root)
    assert.equal(receipt.decision, decision)
    assert.equal(calls, resultCode === null ? 0 : 1)
    assert.deepEqual(events.map(({ observationCode }) => observationCode), resultCode === null
      ? ['exact-action-requested', 'exact-action-denied']
      : ['exact-action-requested', 'exact-action-approved', 'registered-proposal', 'exact-approval-policy-allow',
        'reserved-before-adapter', 'ephemeral-permit-created', resultCode])
    const bounds = resultCode === null ? [972, 1205] : [972, 1207, 966, 975, 972, 983, auditCapacitySlots.result]
    events.forEach((event, index) => assertProducerSize(event, bounds[index]))
  })
}

test('actual private interruption is bounded for the fixed actor and rejects broader producer shapes', async (t) => {
  const root = await workspace(t)
  const { native, proposalId } = await startNative(root, Promise.withResolvers(), { promise: Promise.resolve({ status: 'unknown' }) })
  assert.equal((await native.execute(proposalId)).status, 'execution_unknown')
  assert.equal((await native.recordInterrupted(proposalId)).code, 'reconciliation-required')
  const event = (await producerEvents(root)).at(-1)
  assert.equal(event.observationCode, 'interrupted-worker-no-retry')
  assertProducerSize(event, auditCapacitySlots.interruption)

  const wider = { ...event, actorId: maxActor }
  assert.equal(encodeExecutionAuditLine(wider, 10000, priorHash).byteLength, 1218)
  for (const unsupported of [wider, { ...event, runId: 'run-nonderived' }, { ...event, subjectRef: { ...event.subjectRef, revision: 2 } }]) {
    assert.deepEqual(validateExecutionAuditEvent(unsupported), unsupported)
    assert.throws(() => measureAuditCapacityEvent(unsupported, 10000, priorHash), { code: 'unsupported-producer' })
  }
})

for (const [outcome, bytes] of [['confirmed-effect', 1288], ['confirmed-no-effect', 1291]]) {
  test(`actual R3 ${outcome} qualification supports a maximum-width actor`, async (t) => {
    const { root, qualification } = await promotedAmbiguous(t, outcome)
    const kernel = await openKernel(root)
    const result = await kernel.adjudicator.apply(kernel.issuer.issue({ ...qualification, actorId: maxActor }))
    assert.equal(result.revision, 2)
    const event = (await producerEvents(root)).at(-1)
    assert.equal(event.type, 'reconciliation-decision-qualified')
    assert.equal(event.actorId, maxActor)
    assertProducerSize(event, bytes)
  })
}

test('capacity equality admits while one more byte cannot spend another operation’s reservation', () => {
  const ceiling = auditJournalByteLimit
  const completion = completionReservationBytes
  const preparation = preDispatchMaximumBytes
  assert.equal(ceiling, 16 * 1024 * 1024)
  assert.deepEqual(auditCapacitySlots, { result: 974, interruption: 981, qualification: 1291 })
  assert.equal(completion, 3246)
  assert.equal(preparation, 3896)
  assert.equal(canReserveAuditCapacity(ceiling - 2 * completion - preparation, completion, preparation, completion), true)
  assert.equal(canReserveAuditCapacity(ceiling - 2 * completion - preparation + 1, completion, preparation, completion), false)

  const journal = ceiling - completion
  assert.ok(journal < ceiling)
  assert.equal(canAppendAuditCapacity(journal - 1, completion, 1), true)
  assert.equal(canAppendAuditCapacity(journal, completion, 1), false)
  assert.equal(canAppendAuditCapacity(journal, completion, 0), true)
  assert.equal(canAppendAuditCapacity(journal, completion, auditCapacitySlots.result, auditCapacitySlots.result), true)
  verifyAuditCapacity(journal + auditCapacitySlots.result, completion - auditCapacitySlots.result)
  assert.throws(() => canAppendAuditCapacity(journal, completion, 0, auditCapacitySlots.result), { code: 'invalid-capacity' })
  assert.throws(() => canAppendAuditCapacity(journal, completion, auditCapacitySlots.result + 1, auditCapacitySlots.result), { code: 'invalid-capacity' })

  for (const invalid of [-1, 0.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => verifyAuditCapacity(0, invalid), { code: 'invalid-capacity' })
  }
  assert.throws(() => verifyAuditCapacity(journal + 1, completion), { code: 'invalid-capacity' })
})

test('a valid unreserved request cannot use a claimed slot at logical saturation below the file limit', () => {
  const reserved = completionReservationBytes
  const prior = encodeExecutionAuditLine(resultEvent('previous-operation'), 1, null)
  const journal = paddedJournal(prior.line, auditJournalByteLimit - reserved)
  const original = Buffer.from(journal)
  const request = validateAuditCapacityEvent(proposalEvent('pending-operation', 'approval-requested', 'exact-action-requested'))
  const result = validateAuditCapacityEvent(resultEvent('reserved-operation'))
  const requestPlan = planExecutionAuditAppend(journal, projectId, request)
  const resultPlan = planExecutionAuditAppend(journal, projectId, result)

  assert.ok(journal.length < auditJournalByteLimit)
  assert.equal(requestPlan.byteLength, 968)
  assert.equal(resultPlan.byteLength, 970)
  assert.equal(canAppendAuditCapacity(journal.length, 0, requestPlan.byteLength), true)
  assert.equal(canAppendAuditCapacity(journal.length, reserved, requestPlan.byteLength), false)
  assert.equal(canAppendAuditCapacity(journal.length, reserved, resultPlan.byteLength), false)
  assert.equal(canAppendAuditCapacity(journal.length, reserved, resultPlan.byteLength, auditCapacitySlots.result), true)

  // The slot is supplied as an arithmetic input. I1 does not install or consume durable reservations.
  const candidate = Buffer.concat([journal, resultPlan.appendBytes])
  const outstanding = reserved - auditCapacitySlots.result
  verifyAuditCapacity(candidate.length, outstanding)
  assert.equal(auditJournalByteLimit - candidate.length - outstanding, 4)
  assert.deepEqual(readExecutionAuditBytes(candidate, projectId), [prior.envelope, resultPlan.envelope])
  assert.deepEqual(journal, original)
})
