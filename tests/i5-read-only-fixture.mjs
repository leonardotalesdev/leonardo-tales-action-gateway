import assert from 'node:assert/strict'
import { constants } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { persistedFiles } from './fixture.mjs'

export async function assertReadOnly(f, exercise, writerLocks = []) {
  const before = await persistedFiles(f.root)
  const calls = f.handlerCalls()
  const writes = []
  // Observe even same-byte replacements and transient write attempts inside the product call.
  const originals = new Map()
  for (const method of ['open', 'mkdir', 'rename', 'unlink', 'rm', 'truncate', 'writeFile', 'appendFile', 'copyFile']) {
    const original = fs[method]
    originals.set(method, original)
    fs[method] = async (...args) => {
      if (method === 'open') {
        const flags = args[1]
        const writing = typeof flags === 'string' ? /[aw+]/.test(flags)
          : flags & (constants.O_WRONLY | constants.O_RDWR | constants.O_CREAT | constants.O_TRUNC)
        if (!writing) return original(...args)
      }
      if ((method === 'open' || method === 'unlink') && writerLocks.includes(args[0])) return original(...args)
      writes.push([method, args[0]])
      throw new Error('unexpected store write: ' + method)
    }
  }
  syncBuiltinESMExports()
  try {
    await exercise()
  } finally {
    for (const [method, original] of originals) fs[method] = original
    syncBuiltinESMExports()
    assert.deepEqual(writes, [])
    assert.deepEqual(await persistedFiles(f.root), before)
    assert.equal(f.handlerCalls(), calls)
  }
}
