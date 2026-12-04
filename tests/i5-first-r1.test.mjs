import assert from 'node:assert/strict'
import fs, { readFile } from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { join } from 'node:path'
import test from 'node:test'
import { pathToFileURL } from 'node:url'
import { createActionGateway } from '@leonardo-tales/action-gateway'
import { config, first, projectDirectory, records, second, workspace } from './fixture.mjs'
import { installPublishedGateway } from './i5-l1-22-archive.mjs'

async function useFirstR1(t, open) {
  const directory = await workspace(t)
  const settings = config(directory)
  const reviews = []
  settings.review = async request => {
    reviews.push(request.operationKey)
    return 'APPROVED'
  }
  const initializer = await open(settings)
  const peer = await open(settings)
  const receipt = await initializer.execute(first)
  assert.partialDeepStrictEqual(receipt, { decision: 'EXECUTED', settled: 4, held: 0, remaining: 6 })
  const manifest = (await records(directory, 'action-allowance')).find(({ envelope }) => envelope.record.id === 'task-allowance')
  assert.equal(manifest.envelope.record.revision, 1)

  assert.deepEqual(await peer.inspect(first.operationKey), receipt)
  assert.deepEqual(await peer.execute(first), { ...receipt, replayed: true })
  assert.deepEqual(reviews, [first.operationKey])
  assert.equal(await readFile(join(directory, 'effects'), 'utf8'), '4\n')

  const next = await peer.execute(second)
  assert.partialDeepStrictEqual(next, { decision: 'EXECUTED', settled: 7, held: 0, remaining: 3, replayed: false })
  assert.deepEqual(reviews, [first.operationKey, second.operationKey])
  assert.equal(await readFile(join(directory, 'effects'), 'utf8'), '4\n3\n')
  assert.deepEqual(await initializer.inspect(second.operationKey), next)
}

test('two ordinary Gateways opened on an empty Task share its first R1', t => useFirstR1(t, createActionGateway))

test('published v0.2.0 ordinary Gateways opened on an empty Task share its first R1', async t => {
  const installed = await installPublishedGateway(t)
  if (!installed) return t.skip('verified published v0.2.0 archive unavailable offline')
  const metadata = JSON.parse(await readFile(join(installed, 'package.json')))
  const published = await import(pathToFileURL(join(installed, metadata.exports['.'].import)))
  await useFirstR1(t, published.createActionGateway)
})

test('a peer whose first execute sees R1 arrive before it acquires the state writer can replay', async t => {
  const directory = await workspace(t)
  const settings = config(directory)
  const initializer = await createActionGateway(settings)
  const peer = await createActionGateway(settings)
  const lock = join(await projectDirectory(directory, 'state'), '.writer.lock')
  let originalReceipt
  const open = fs.open
  fs.open = async (path, ...args) => {
    if (path === lock) {
      fs.open = open
      syncBuiltinESMExports()
      originalReceipt = await initializer.execute(first)
    }
    return open(path, ...args)
  }
  syncBuiltinESMExports()
  try {
    const replay = await peer.execute(first)
    assert.equal(originalReceipt.decision, 'EXECUTED')
    assert.deepEqual(replay, { ...originalReceipt, replayed: true })
    assert.equal(await readFile(join(directory, 'effects'), 'utf8'), '4\n')
  } finally {
    fs.open = open
    syncBuiltinESMExports()
  }
})
