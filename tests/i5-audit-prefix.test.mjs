import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import fs from 'node:fs/promises'
import test from 'node:test'
import { createActionGateway } from '../dist/index.js'
import { promoteTaskStore, readAuditPrefixCommitment } from '../dist/internal/store-promotion.js'
import { config, first, records, second, workspace } from './fixture.mjs'
import { replaceFixtureRecord } from './i2-fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'
import { auditPath } from './reconciliation-decision-fixture.mjs'

const sha256 = (bytes) => createHash('sha256').update(bytes).digest('hex')
const empty = Object.freeze({ byteLength: 0, sha256: 'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855',
  eventCount: 0, lastChainHash: null })

// Compute fixture expectations from the actual bytes and independently check each link.
function expectedPrefix(bytes) {
  assert.equal(bytes.at(-1), 0x0a)
  const lines = bytes.toString('utf8').slice(0, -1).split('\n')
  let previous = null
  for (const [i, line] of lines.entries()) {
    const envelope = JSON.parse(line)
    const eventHash = sha256(JSON.stringify(envelope.event))
    const chainHash = sha256(JSON.stringify([i + 1, previous, eventHash]))
    assert.equal(envelope.sequence, i + 1)
    assert.equal(envelope.previousHash, previous)
    assert.equal(envelope.eventHash, eventHash)
    assert.equal(envelope.chainHash, chainHash)
    previous = chainHash
  }
  return { byteLength: bytes.length, sha256: sha256(bytes), eventCount: lines.length, lastChainHash: previous }
}

async function setup(t, { emptyJournal = false, promote = true } = {}) {
  const root = await workspace(t)
  const options = config(root)
  let calls = 0
  options.review = async () => 'PENDING'
  options.tool.execute = async () => { calls++; return { outcome: 'unknown' } }
  const gateway = await createActionGateway(options)
  if (emptyJournal) {
    // The released writer establishes the Task manifest before checking the requested amount.
    await assert.rejects(gateway.execute({ ...first, input: { rows: 0 } }), /invalid-action-amount/)
  } else {
    assert.equal((await gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
  }
  if (promote) await promoteTaskStore(root, options.task.id)
  assert.equal(calls, 0)
  return { root, path: await auditPath(root), gateway: promote ? await createActionGateway(options) : gateway, handlerCalls: () => calls,
    read: (expected) => readAuditPrefixCommitment(root, options.task.id, { expected }) }
}

test('an empty R2 audit prefix has explicit empty evidence and survives the first append', async (t) => {
  const f = await setup(t, { emptyJournal: true })
  await assert.rejects(fs.stat(f.path), { code: 'ENOENT' })
  await assertReadOnly(f, async () => {
    assert.deepEqual(await f.read(), empty)
    assert.deepEqual(await f.read(empty), empty)
    await assert.rejects(f.read({ byteLength: 0, sha256: empty.sha256, eventCount: 0 }), { code: 'corrupt-record' })
  })
  await fs.writeFile(f.path, Buffer.alloc(0))
  await assertReadOnly(f, async () => assert.deepEqual(await f.read(empty), empty))

  assert.equal((await f.gateway.execute(first)).decision, 'APPROVAL_REQUIRED')
  const current = expectedPrefix(await fs.readFile(f.path))
  assert.equal(current.eventCount, 1)
  await assertReadOnly(f, async () => {
    assert.deepEqual(await f.read(empty), empty)
    assert.deepEqual(await f.read(), current)
  })
})

test('a saved R2 prefix covers its original bytes and complete events across a valid append', async (t) => {
  const f = await setup(t)
  const original = await fs.readFile(f.path)
  const padded = Buffer.concat([Buffer.from(' '), original])
  await fs.writeFile(f.path, padded)
  const saved = expectedPrefix(padded)
  assert.equal(saved.eventCount, 1)
  await assertReadOnly(f, async () => {
    assert.deepEqual(await f.read(), saved)
    assert.deepEqual(await f.read(saved), saved)
  })

  assert.equal((await f.gateway.execute(second)).decision, 'APPROVAL_REQUIRED')
  const extended = await fs.readFile(f.path)
  assert.deepEqual(extended.subarray(0, saved.byteLength), padded)
  const current = expectedPrefix(extended)
  assert.equal(current.eventCount, saved.eventCount + 1)
  await assertReadOnly(f, async () => {
    assert.deepEqual(await f.read(saved), saved)
    assert.deepEqual(await f.read(), current)
  })

  // Replace a space with a tab: same length, events and chain; only the raw SHA-256 differs.
  const alternate = Buffer.concat([Buffer.from('\t'), extended.subarray(1)])
  await fs.writeFile(f.path, alternate)
  const changed = expectedPrefix(alternate.subarray(0, saved.byteLength))
  assert.deepEqual({ ...changed, sha256: saved.sha256 }, saved)
  assert.notEqual(changed.sha256, saved.sha256)
  await assertReadOnly(f, async () => {
    await assert.rejects(f.read(saved), { code: 'corrupt-record' })
    assert.deepEqual(await f.read(changed), changed)
  })
})

test('R2 refuses inconsistent evidence, a prefix ending before its newline, and a missing prefix', async (t) => {
  const f = await setup(t)
  const raw = await fs.readFile(f.path)
  const saved = expectedPrefix(raw)
  const beforeNewline = raw.subarray(0, -1)
  await assertReadOnly(f, async () => {
    for (const patch of [
      { sha256: empty.sha256 }, { lastChainHash: null }, { lastChainHash: '0'.repeat(64) }, { eventCount: 0 },
      { byteLength: undefined }, { byteLength: NaN }, { byteLength: -1 }, { byteLength: 0.5 },
      { byteLength: raw.length + 1 }, { byteLength: beforeNewline.length, sha256: sha256(beforeNewline) },
    ]) {
      await assert.rejects(f.read({ ...saved, ...patch }), { code: 'corrupt-record' })
    }
  })
  await fs.unlink(f.path)
  await assertReadOnly(f, async () => assert.rejects(f.read(saved), { code: 'corrupt-record' }))
})

test('a matching R2 prefix cannot conceal a broken chain link or invalid UTF-8 in a later event', async (t) => {
  const f = await setup(t)
  const original = await fs.readFile(f.path)
  const saved = expectedPrefix(original)
  assert.equal((await f.gateway.execute(second)).decision, 'APPROVAL_REQUIRED')
  const extended = await fs.readFile(f.path)
  assert.deepEqual(extended.subarray(0, original.length), original)
  const suffix = JSON.parse(extended.subarray(original.length).toString('utf8'))
  suffix.previousHash = '0'.repeat(64)
  await fs.writeFile(f.path, Buffer.concat([original, Buffer.from(JSON.stringify(suffix) + '\n')]))
  await assertReadOnly(f, async () => {
    await assert.rejects(f.read(saved))
    await assert.rejects(f.read())
  })

  const invalidUtf8 = Buffer.from(extended)
  const textOffset = invalidUtf8.indexOf('exact-action-requested', original.length)
  assert.ok(textOffset >= original.length)
  invalidUtf8[textOffset] = 0xff
  await fs.writeFile(f.path, invalidUtf8)
  await assertReadOnly(f, async () => {
    await assert.rejects(f.read(saved))
    await assert.rejects(f.read(empty))
  })
})

test('the audit prefix reader requires a promoted R2 source', async (t) => {
  const f = await setup(t, { promote: false })
  const saved = expectedPrefix(await fs.readFile(f.path))
  await assertReadOnly(f, async () => assert.rejects(f.read(saved), { code: 'invalid-record' }))
})

test('a valid journal cannot supply a prefix from an R2 snapshot with inconsistent proposal history', async (t) => {
  const f = await setup(t)
  const saved = expectedPrefix(await fs.readFile(f.path))
  const [proposal] = await records(f.root, 'proposals')
  const { payload } = proposal.envelope.record
  await replaceFixtureRecord(proposal, { payload: { ...payload,
    binding: { ...payload.binding, executionIdentity: '0'.repeat(64) } } })
  await assertReadOnly(f, async () => {
    await assert.rejects(f.read(saved))
    await assert.rejects(f.read())
  })
})
