// Child-only observation of the released Gateway and its promotion executable.
import { constants, writeFileSync } from 'node:fs'
import fs from 'node:fs/promises'
import { syncBuiltinESMExports } from 'node:module'
import { basename, relative, sep } from 'node:path'

export function observeStore(root, manifest) {
  const log = { businessWrites: [], lockChanges: [], manifestReads: 0 }
  const originals = {}
  for (const method of ['open', 'rename', 'unlink', 'rm', 'truncate', 'writeFile', 'appendFile', 'copyFile']) {
    const original = fs[method]
    originals[method] = original
    fs[method] = (...args) => {
      const paths = method === 'rename' ? args.slice(0, 2) : [method === 'copyFile' ? args[1] : args[0]]
      for (const path of paths) {
        if (typeof path !== 'string' || !path.startsWith(root + sep)) continue
        if (method === 'open') {
          const flags = args[1]
          const write = typeof flags === 'string' ? /[wa+]/.test(flags)
            : flags & (constants.O_CREAT | constants.O_WRONLY | constants.O_RDWR | constants.O_TRUNC)
          if (!write) {
            if (path === manifest) log.manifestReads++
            continue
          }
        }
        const changes = basename(path) === '.writer.lock' ? log.lockChanges : log.businessWrites
        changes.push([method, relative(root, path)])
      }
      return original(...args)
    }
  }
  syncBuiltinESMExports()
  return { log, restore() { Object.assign(fs, originals); syncBuiltinESMExports() } }
}

// The CLI runs through its installed bin. Write the trace outside the store.
if (process.env.L16_CLI_TRACE) {
  const { log } = observeStore(process.env.L16_ROOT, process.env.L16_MANIFEST)
  process.on('exit', () => writeFileSync(process.env.L16_CLI_TRACE, JSON.stringify(log)))
}
