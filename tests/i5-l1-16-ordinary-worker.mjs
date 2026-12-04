import assert from 'node:assert/strict'
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { config } from './fixture.mjs'
import { observeStore } from './i5-l1-16-observe-fs.mjs'

const [root, manifest, release] = process.argv.slice(2)
const metadata = JSON.parse(await readFile(join(release, 'package.json')))
const { createActionGateway } = await import(pathToFileURL(join(release, metadata.exports['.'].import)))
const settings = config(root)
const calls = { handler: 0, amount: 0, review: 0, clock: 0 }
let pending = false
settings.review = async () => pending ? 'PENDING' : 'APPROVED'
for (const [name, target, key] of [
  ['handler', settings.tool, 'execute'], ['amount', settings.tool, 'amount'],
  ['review', settings, 'review'], ['clock', settings, 'now'],
]) {
  const original = target[key]
  target[key] = (...args) => { calls[name]++; return original(...args) }
}

const opening = observeStore(root, manifest)
let gateway
try { gateway = await createActionGateway(settings) } finally { opening.restore() }
let next = once(process, 'message')
process.send({ type: 'opened', pid: process.pid, calls, log: opening.log })

for (;;) {
  const [command] = await next
  if (command.type === 'close') break
  assert.ok(['execute', 'inspect'].includes(command.type))
  pending = command.pending === true
  const observer = observeStore(root, manifest)
  let result, error
  try { result = await gateway[command.type](command.argument) }
  catch (failure) { error = { message: failure.message, stack: failure.stack } }
  finally { observer.restore() }
  // Only the parent issues work. A response means the public call has returned.
  next = once(process, 'message')
  process.send({ type: 'completed', pid: process.pid, result, error, calls, log: observer.log })
}
process.disconnect()
