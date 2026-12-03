import assert from 'node:assert/strict'
import { createHash } from 'node:crypto'
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import { join } from 'node:path'
import { pathToFileURL } from 'node:url'
import { config, first, second, time } from './fixture.mjs'
import { assertReadOnly } from './i5-read-only-fixture.mjs'

const [role, root, installed] = process.argv.slice(2)
const manifest = JSON.parse(await readFile(join(installed, 'package.json')))
const { createActionGateway, createTrustedReconciliationHost } = await import(
  pathToFileURL(join(installed, manifest.exports['.'].import)).href)
const calls = { handler: 0, resolver: 0, clock: 0 }
const settings = config(root)
settings.tool.execute = async () => { calls.handler++; return { outcome: 'unknown' } }

let assessment = 'effect'
const digest = value => createHash('sha256').update(value).digest('hex')
const trusted = { directory: root, taskId: settings.task.id, host: {
  actorId: 'published-v020-agent',
  now() { calls.clock++; return time },
  async resolveEvidence({ requestId, actorId, evidenceRef, subject }) {
    calls.resolver++
    if (assessment === 'unresolved') return { status: 'unresolved' }
    return { status: 'confirmed-effect', qualifiedAt: time,
      binding: { requestId, actorId, evidenceRef, subjectDigest: subject.subjectDigest, expectedState: subject.expectedState },
      evidenceDigest: digest('synthetic-dossier'), effectOccurredDigest: digest(subject.attemptId) }
  },
} }

const send = (type, result) => new Promise((resolve, reject) => {
  process.send({ type, result, calls }, error => error ? reject(error) : resolve())
})

if (role === 'seed') {
  const gateway = await createActionGateway(settings)
  await send('result', [await gateway.execute(first), await gateway.execute(second)])
} else {
  let controller
  async function exercise(command) {
    if (command.kind === 'open') {
      try { controller = await createTrustedReconciliationHost(trusted); return { opened: true } }
      catch (error) { return { opened: false, code: error.code } }
    }
    if (command.kind === 'inspect') return (await createActionGateway(settings)).inspect(first.operationKey)
    assert.equal(command.kind, 'reconcile')
    assessment = command.assessment
    return controller.reconcile(command.request)
  }

  // Process a single command at a time. An idle reply means every prior store call has finished.
  for (;;) {
    const pending = once(process, 'message')
    await send('idle')
    const [command] = await pending
    if (command.kind === 'close') break
    let result
    if (command.locks) {
      await assertReadOnly({ root, handlerCalls: () => calls.handler }, async () => {
        result = await exercise(command)
      }, command.locks)
    } else result = await exercise(command)
    await send('reply', result)
  }
  await send('result', 'closed')
}
process.disconnect()
