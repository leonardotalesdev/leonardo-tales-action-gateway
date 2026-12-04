import { basename, join } from 'node:path'
import { pipeline } from 'node:stream/promises'
import { run } from 'node:test'
import { tap } from 'node:test/reporters'
import { readPublishedArchive } from '../tests/i5-l1-22-archive.mjs'

// Check the compressed bytes before starting any test or installed consumer.
await readPublishedArchive()

// A passing parent test alone cannot establish that its required cases ran.
const operations = ['inspect known', 'inspect missing', 'exact replay', 'new action', 'pending continuation', 'conflicting input']
const required = {
  'i5-l1-16-ordinary.test.mjs': [
    'R2 published CLI promotion and repeat',
    'R2 published Gateway positive controls',
    'R3 activation while the pre-opened process is idle',
    'R3 fresh published Gateway opens',
    ...['fresh', 'pre-opened'].flatMap(state => operations.map(operation => `R3 ${state} Gateway ${operation}`)),
    'R3 published CLI refuses the manifest',
  ],
  'i5-l1-16-trusted.test.mjs': [
    'R2 applies confirmed evidence',
    'R2 replays exact applied evidence',
    'R2 returns unresolved on an eligible second operation',
    'T0 preserves the stopped trusted host history',
    'R3 refuses a fresh published trusted host',
    'R3 refuses eligible work on a preopened published trusted host',
    'R3 refuses applied replay on a preopened published trusted host',
  ],
  'i5-l1-16-continuations.test.mjs': [
    'review denial drains on R2',
    'terminated handler preserves its UNKNOWN hold',
    'returned handler result drains on R2',
    'bound resolver drains on R2',
    'prepared permit drains once on R2',
  ],
  'i5-l1-22-maintenance.test.mjs': [
    'an enabled supervisor really replaces its failed old service',
    ...['review', 'pre-entry', 'handler', 'handler-result', 'resolver', 'supervisor'].map(role => role + ' cannot outlive host quiescence'),
    'the disarmed supervisor and admission stay closed on uncertain manifest sync',
  ],
}
const missing = new Map(Object.entries(required).map(([file, names]) => [file, new Set(names)]))
const files = process.argv.length > 2 ? process.argv.slice(2) : Object.keys(required).map(file => join('tests', file))
const results = run({ files, concurrency: true })
results.on('test:fail', () => { process.exitCode = 1 })
results.on('test:pass', ({ file, name, skip, todo }) => {
  // Node reports skipped and TODO subtests as passes with a directive.
  const scenarios = file && missing.get(basename(file))
  if (!scenarios) return
  if ((skip !== undefined && skip !== false) || (todo !== undefined && todo !== false)) {
    console.error(`Skipped or TODO published-v0.2.0 test: ${name}`)
    process.exitCode = 1
  } else {
    scenarios.delete(name)
  }
})
await pipeline(results, tap, process.stdout)
for (const [file, names] of missing) {
  if (names.size) {
    console.error(`Required published-v0.2.0 scenarios did not pass in ${file}:\n` + [...names].join('\n'))
    process.exitCode = 1
  }
}
