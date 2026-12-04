import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { createHash } from 'node:crypto'
import { readFile, writeFile } from 'node:fs/promises'
import { join } from 'node:path'
import { workspace } from './fixture.mjs'

// Core data/audit/action-gateway-v0.2.0-release.audit.json, npmPublication.integrity.
const integrity = 'sha512-zeaMhSOk8huIROVGA6yPOzXU1GLupxCHjqQd1rB7mgGj8BCXEJidlnoN5ElcVgW+HrKWCi29lTVYZX55xAtLCw=='
const name = '@leonardo-tales/action-gateway'
const filename = 'leonardo-tales-action-gateway-0.2.0.tgz'

export async function readPublishedArchive() {
  const path = process.env.ACTION_GATEWAY_V020_ARCHIVE
  assert.ok(path, 'Set ACTION_GATEWAY_V020_ARCHIVE to the published v0.2.0 tarball')
  const bytes = await readFile(path)
  assert.equal('sha512-' + createHash('sha512').update(bytes).digest('base64'), integrity,
    'Published v0.2.0 tarball differs from the pinned Core SHA-512')
  return bytes
}

export async function installPublishedGateway(t) {
  if (!process.env.ACTION_GATEWAY_V020_ARCHIVE) return
  const bytes = await readPublishedArchive()
  const consumer = await workspace(t)
  const archive = join(consumer, filename)
  await writeFile(archive, bytes)
  await writeFile(join(consumer, 'package.json'), JSON.stringify({ name: 'maintenance-fixture', private: true }))
  execFileSync('npm', ['install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund', archive], {
    cwd: consumer, stdio: 'pipe', env: { ...process.env, NODE_PATH: '', NODE_OPTIONS: '',
      npm_config_cache: join(consumer, 'cache'), npm_config_update_notifier: 'false' },
  })
  const installed = join(consumer, 'node_modules', name)
  const manifest = JSON.parse(await readFile(join(installed, 'package.json')))
  assert.equal(manifest.name, name)
  assert.equal(manifest.version, '0.2.0')
  const lock = JSON.parse(await readFile(join(consumer, 'package-lock.json')))
  assert.equal(lock.packages['node_modules/' + name].integrity, integrity)
  return installed
}
