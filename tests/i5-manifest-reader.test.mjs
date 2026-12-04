import assert from 'node:assert/strict'
import test from 'node:test'
import { createLegacySnapshotChecksum } from '../dist/internal/digest.js'
import { encodeRecordEnvelope } from '../dist/internal/local-store.js'
import { parseRevision3Manifest, taskStoreIdentity } from '../dist/internal/store-manifest.js'

const originalTaskId = 'manifest-reader-task'
const { projectId } = taskStoreIdentity(originalTaskId)
const generation = '12'.repeat(32)
const emptyPrefix = { byteLength: 0, sha256: 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
  eventCount: 0, lastChainHash: null }
const inheritedHeld = { count: 2, sha256: 'ab'.repeat(32) }
const manifest = { projectId, kind: 'action-allowance', id: 'task-allowance' }

function r1(taskId = originalTaskId) {
  return encodeRecordEnvelope({ ...manifest, revision: 1, payload: {
    schemaVersion: 'action-allowance/v0.1', task: { id: taskId, cap: 10, unit: 'rows', expiresAt: '2030-01-01T01:00:00.000Z' },
    action: 'customer.export', revision: 1, approverId: 'operator', timeoutMs: 1000,
  } })
}

function r2(source = r1()) {
  return encodeRecordEnvelope({ ...manifest, revision: 2, payload: {
    schemaVersion: 'action-allowance/v0.2', storeGeneration: generation, sourceManifest: source,
  } })
}

function payload(sourceManifest = r2()) {
  return { schemaVersion: 'action-allowance/v0.3', sourceManifest, policyVersion: 'audit-capacity/v1',
    inheritedHeld: { ...inheritedHeld }, auditPrefix: { ...emptyPrefix } }
}

function outer(body, patch = {}) {
  return encodeRecordEnvelope({ ...manifest, revision: 3, payload: body, ...patch })
}

test('reads the exact verified R2 envelope and its generation with empty or nonempty audit evidence', () => {
  const source = Object.fromEntries(Object.entries(r2()).reverse())
  const nonempty = { byteLength: 1600, eventCount: 2, sha256: 'c4'.repeat(32), lastChainHash: '49'.repeat(32) }
  for (const auditPrefix of [emptyPrefix, nonempty]) {
    const input = outer({ ...payload(source), auditPrefix })
    const before = JSON.stringify(input)
    const parsed = parseRevision3Manifest(input, originalTaskId)
    assert.equal(parsed.schemaVersion, 'action-allowance/v0.3')
    assert.equal(parsed.policyVersion, 'audit-capacity/v1')
    assert.equal(parsed.storeGeneration, generation)
    assert.equal(Object.hasOwn(parsed, 'legacyDigestLocale'), false)
    assert.equal(JSON.stringify(parsed.sourceManifest), JSON.stringify(source))
    assert.notEqual(parsed.sourceManifest.record.payload, source.record.payload)
    assert.ok(Object.isFrozen(parsed.sourceManifest.record.payload.sourceManifest.record.payload.task))
    assert.equal(Object.isFrozen(source.record.payload.sourceManifest.record.payload.task), false)
    // The reader only has a manifest. These commitments have no corresponding rows or journal.
    assert.deepEqual(JSON.parse(JSON.stringify(parsed.inheritedHeld)), inheritedHeld)
    assert.deepEqual(JSON.parse(JSON.stringify(parsed.auditPrefix)), auditPrefix)
    assert.equal(JSON.stringify(input), before)
  }
})

test('requires the existing outer envelope, physical revision and Task identity', () => {
  const body = payload()
  for (const envelope of [
    outer(body, { revision: 2 }), outer(body, { revision: 4 }),
    outer(body, { kind: 'runs' }), outer(body, { id: 'different-manifest' }),
    outer(body, { projectId: taskStoreIdentity('other-task').projectId }),
    encodeRecordEnvelope(outer(body).record, 'legacy-v0.1'),
    { ...outer(body), checksum: '00'.repeat(32) }, outer(body).record,
  ]) assert.throws(() => parseRevision3Manifest(envelope, originalTaskId))
  assert.throws(() => parseRevision3Manifest(outer(body), 'other-task'))
})

test('requires the approved tag, policy and exact payload keys', () => {
  const body = payload()
  for (const key of Object.keys(body)) {
    const missing = { ...body }
    delete missing[key]
    assert.throws(() => parseRevision3Manifest(outer(missing), originalTaskId), 'missing ' + key)
  }
  for (const patch of [
    { schemaVersion: 'i2-test-cutover' }, { policyVersion: 'unknown' },
    { storeGeneration: generation }, { totals: {} }, { inheritedHeldIds: [] }, { fingerprint: '00'.repeat(32) },
    { inheritedHeld: { ...inheritedHeld, ids: [] } }, { auditPrefix: { ...emptyPrefix, bytes: [] } },
  ]) assert.throws(() => parseRevision3Manifest(outer({ ...body, ...patch }), originalTaskId))
})

test('rejects a damaged or foreign source even when the outer checksum is valid', () => {
  const valid = r2()
  const wrongProject = taskStoreIdentity('other-task').projectId
  for (const source of [
    valid.record, { ...valid, checksum: '00'.repeat(32) }, r1(),
    encodeRecordEnvelope({ ...valid.record, projectId: wrongProject }),
    encodeRecordEnvelope({ ...valid.record, id: 'different-manifest' }),
    encodeRecordEnvelope({ ...valid.record, payload: { ...valid.record.payload, storeGeneration: '00'.repeat(32) } }),
    r2({ ...r1(), checksum: '00'.repeat(32) }), r2(r1('other-task')), r2(valid),
  ]) assert.throws(() => parseRevision3Manifest(outer(payload(source)), originalTaskId))
})

test('validates commitment types, hash encoding and the explicit empty journal', () => {
  for (const held of [
    { count: 0 }, { ...inheritedHeld, count: -1 }, { ...inheritedHeld, count: 1.5 },
    { ...inheritedHeld, count: Number.MAX_SAFE_INTEGER + 1 }, { ...inheritedHeld, count: '2' },
    { ...inheritedHeld, sha256: 'AB'.repeat(32) }, { ...inheritedHeld, sha256: '0' },
  ]) assert.throws(() => parseRevision3Manifest(outer({ ...payload(), inheritedHeld: held }), originalTaskId))
  for (const prefix of [
    { ...emptyPrefix, sha256: 'ab'.repeat(32) }, { ...emptyPrefix, eventCount: 1 },
    { ...emptyPrefix, lastChainHash: 'aa'.repeat(32) }, { ...emptyPrefix, byteLength: 1600 },
    { byteLength: 1600, sha256: 'aa'.repeat(32), eventCount: 1, lastChainHash: null },
    { byteLength: 1600, sha256: 'aa'.repeat(32), eventCount: 1, lastChainHash: 'AB'.repeat(32) },
    { byteLength: Number.MAX_SAFE_INTEGER + 1, sha256: 'aa'.repeat(32), eventCount: 1, lastChainHash: 'cd'.repeat(32) },
    { byteLength: 16 * 1024 * 1024 + 1, sha256: 'aa'.repeat(32), eventCount: 1, lastChainHash: 'cd'.repeat(32) },
    { byteLength: 1, sha256: 'aa'.repeat(32), eventCount: 2, lastChainHash: 'cd'.repeat(32) },
    { byteLength: 1600, sha256: 'aa'.repeat(32), eventCount: 0.5, lastChainHash: 'cd'.repeat(32) },
    { byteLength: 0, sha256: emptyPrefix.sha256, eventCount: 0 },
  ]) assert.throws(() => parseRevision3Manifest(outer({ ...payload(), auditPrefix: prefix }), originalTaskId))
})

test('verifies a legacy R1 source with its explicit locale inside a current R2 envelope', () => {
  const legacyDigestLocale = 'sv-SE'
  const { record } = r1()
  const historical = { schemaVersion: 'local-record-envelope/v0.1', record, checksum: createLegacySnapshotChecksum(legacyDigestLocale)(record) }
  const source = r2(historical)
  const body = payload(source)
  const parsed = parseRevision3Manifest(outer({ ...body, legacyDigestLocale }), originalTaskId)
  assert.equal(parsed.legacyDigestLocale, legacyDigestLocale)
  assert.equal(JSON.stringify(parsed.sourceManifest), JSON.stringify(source))
  const modern = parseRevision3Manifest(outer({ ...payload(), legacyDigestLocale }), originalTaskId)
  assert.equal(modern.legacyDigestLocale, legacyDigestLocale)
  assert.throws(() => parseRevision3Manifest(outer(body), originalTaskId), { code: 'legacy-digest-locale-required' })
  for (const locale of [null, '', 'zz-ZZ']) {
    assert.throws(() => parseRevision3Manifest(outer({ ...body, legacyDigestLocale: locale }), originalTaskId))
  }
})
