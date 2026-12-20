// Regression test for DEF-P1-30: GET/PATCH /api/v1/settings must never expose plaintext proxy passwords.
import assert from 'node:assert/strict'
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const { TransferService } = require('../out-headless/headless/transferService.js')
const { setHeadlessRuntimeConfig } = require('../out-headless/main/electronRuntime.js')

const dir = mkdtempSync(join(tmpdir(), 'qa-plexo-p130-'))
setHeadlessRuntimeConfig({ userDataDir: dir, downloadsDir: dir, appVersion: '0.0.0-test' })

const svc = new TransferService()
try {
  const secret = 'Sup3rS3cretProxyPass!'
  const updated = await svc.updateSettings({
    networkPreferences: {
      eth0: {
        proxy: {
          enabled: true,
          type: 'http',
          host: '127.0.0.1',
          port: 8080,
          username: 'alice',
          password: secret
        }
      }
    }
  })
  const fetched = await svc.getSettings()
  assert.equal(updated.networkPreferences?.eth0?.proxy?.password, undefined, 'PATCH leaked proxy password')
  assert.equal(fetched.networkPreferences?.eth0?.proxy?.password, undefined, 'GET leaked proxy password')
  assert.equal(updated.networkPreferences?.eth0?.proxy?.hasPassword, true, 'PATCH lost hasPassword')
  assert.equal(fetched.networkPreferences?.eth0?.proxy?.hasPassword, true, 'GET lost hasPassword')
  console.log('DEF-P1-30_PLEXO_PROXY_MASK: PASS (PATCH & GET redact password, preserve hasPassword=true)')
} finally {
  rmSync(dir, { recursive: true, force: true })
}
