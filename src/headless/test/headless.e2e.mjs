import assert from 'node:assert/strict'
import { createHash, randomBytes } from 'node:crypto'
import { spawn } from 'node:child_process'
import { mkdtemp, readFile, rm, writeFile, mkdir } from 'node:fs/promises'
import { createServer } from 'node:http'
import { tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import test from 'node:test'
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const { Client } = require('@modelcontextprotocol/sdk/client/index.js')
const { StdioClientTransport } = require('@modelcontextprotocol/sdk/client/stdio.js')

const __dirname = dirname(fileURLToPath(import.meta.url))
const MOD_ROOT = resolve(__dirname, '..', '..', '..')
const DAEMON_JS = join(MOD_ROOT, 'out-headless', 'headless', 'daemon.js')
const MCP_JS = join(MOD_ROOT, 'out-headless', 'headless', 'mcp.js')
const CLI_JS = join(MOD_ROOT, 'out-headless', 'headless', 'cli.js')

async function getFreePort() {
  return new Promise((res, rej) => {
    const s = createServer()
    s.listen(0, '127.0.0.1', () => {
      const addr = s.address()
      s.close(() => res(addr.port))
    })
    s.on('error', rej)
  })
}

async function waitForHealth(baseUrl, timeoutMs = 15_000, getLogs = () => '') {
  const deadline = Date.now() + timeoutMs
  let lastErr = ''
  while (Date.now() < deadline) {
    try {
      const r = await fetch(`${baseUrl}/health`)
      if (r.ok) return await r.json()
      lastErr = `HTTP ${r.status}: ${await r.text()}`
    } catch (e) {
      lastErr = e instanceof Error ? e.message : String(e)
    }
    await new Promise((r) => setTimeout(r, 150))
  }
  throw new Error(`Timed out waiting for ${baseUrl}/health (lastErr=${lastErr})\nLogs:\n${getLogs()}`)
}

async function pollUntilDone(baseUrl, id, timeoutMs = 20_000) {
  const deadline = Date.now() + timeoutMs
  let last
  while (Date.now() < deadline) {
    const r = await fetch(`${baseUrl}/api/v1/transfers/${id}?includeStreams=true`)
    if (r.ok) {
      last = await r.json()
      if (['completed', 'error', 'cancelled'].includes(last.status)) return last
    }
    await new Promise((r) => setTimeout(r, 150))
  }
  throw new Error(`Timed out waiting for transfer ${id}; last=${JSON.stringify(last)}`)
}

test('headless daemon: networks, settings, range download, s3/chunked/gdrive-308 uploads, Core leases, CLI & MCP', async (t) => {
  const tmpRoot = await mkdtemp(join(tmpdir(), 'plexo-headless-test-'))
  const dataDir = join(tmpRoot, 'data')
  const dlDir = join(tmpRoot, 'downloads')
  const upDir = join(tmpRoot, 'uploads')
  await mkdir(dataDir, { recursive: true })
  await mkdir(dlDir, { recursive: true })
  await mkdir(upDir, { recursive: true })

  // 1. Mock target server for HTTP Range downloads, S3 presigned multipart, chunked-put, and GDrive 308 resumable
  const downloadPayload = randomBytes(3 * 1024 * 1024 + 12345) // ~3.01 MiB
  const downloadSha = createHash('sha256').update(downloadPayload).digest('hex')

  const s3Parts = new Map()
  let s3Completed = false
  const chunkedParts = new Map()
  let chunkedFinalized = null
  const gdriveChunks = []
  let gdriveAcked = -1

  const targetServer = createServer(async (req, res) => {
    const url = new URL(req.url, 'http://127.0.0.1')
    const chunks = []
    for await (const c of req) chunks.push(c)
    const body = Buffer.concat(chunks)

    if (req.method === 'GET' && url.pathname === '/file.bin') {
      const range = req.headers['range']
      if (!range) {
        res.writeHead(200, {
          'Content-Length': String(downloadPayload.length),
          ETag: '"v1-etag"'
        })
        res.end(downloadPayload)
        return
      }
      const m = /^bytes=(\d+)-(\d*)$/.exec(range)
      const start = Number(m[1])
      const end = m[2] ? Math.min(downloadPayload.length - 1, Number(m[2])) : downloadPayload.length - 1
      const slice = downloadPayload.subarray(start, end + 1)
      res.writeHead(206, {
        'Content-Range': `bytes ${start}-${end}/${downloadPayload.length}`,
        'Content-Length': String(slice.length),
        ETag: '"v1-etag"'
      })
      res.end(slice)
      return
    }

    // S3 Presigned multipart
    if (req.method === 'PUT' && url.pathname.startsWith('/s3-part/')) {
      const partNo = Number(url.pathname.split('/').pop())
      s3Parts.set(partNo, body)
      const etag = createHash('md5').update(body).digest('hex')
      res.writeHead(200, { ETag: `"${etag}"` })
      res.end()
      return
    }
    if (req.method === 'POST' && url.pathname === '/s3-complete') {
      s3Completed = true
      res.writeHead(200, { 'Content-Type': 'application/xml' })
      res.end('<CompleteMultipartUploadResult/>')
      return
    }

    // Chunked-put
    if (req.method === 'PUT' && url.pathname === '/chunked') {
      const cr = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(req.headers['content-range'] || '')
      chunkedParts.set(Number(cr[1]), body)
      res.writeHead(200, { ETag: '"ok"' })
      res.end()
      return
    }
    if (req.method === 'POST' && url.pathname === '/chunked-done') {
      chunkedFinalized = JSON.parse(body.toString('utf8'))
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ ok: true }))
      return
    }

    // Resumable 308 session (Google Drive / Kaggle style)
    if (req.method === 'PUT' && url.pathname === '/resumable-session') {
      const cr = req.headers['content-range'] || ''
      if (cr.startsWith('bytes */')) {
        res.writeHead(308, gdriveAcked >= 0 ? { Range: `bytes=0-${gdriveAcked}` } : {})
        res.end()
        return
      }
      const m = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(cr)
      const start = Number(m[1])
      const end = Number(m[2])
      const total = Number(m[3])
      assert.equal(start, gdriveAcked + 1, 'sequential resumable upload must stay ordered')
      gdriveChunks.push(body)
      gdriveAcked = end
      if (end + 1 < total) {
        res.writeHead(308, { Range: `bytes=0-${end}` })
        res.end()
      } else {
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ id: 'drive-file-123', size: total }))
      }
      return
    }

    res.writeHead(404)
    res.end('not found')
  })

  await new Promise((r) => targetServer.listen(0, '127.0.0.1', r))
  const targetPort = targetServer.address().port
  const targetBase = `http://127.0.0.1:${targetPort}`

  // 2. Mock Core supervisor to verify /v1/runtime/acquire, /heartbeat, /release
  const coreCalls = []
  const coreServer = createServer(async (req, res) => {
    const chunks = []
    for await (const c of req) chunks.push(c)
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {}
    coreCalls.push({ url: req.url, body })
    res.writeHead(200, { 'Content-Type': 'application/json' })
    if (req.url === '/v1/runtime/acquire') {
      res.end(JSON.stringify({ ok: true, lease_id: `lease-test-${coreCalls.length}` }))
    } else {
      res.end(JSON.stringify({ ok: true }))
    }
  })
  await new Promise((r) => coreServer.listen(0, '127.0.0.1', r))
  const corePort = coreServer.address().port

  const daemonPort = await getFreePort()
  const daemonBase = `http://127.0.0.1:${daemonPort}`
  const portFile = join(tmpRoot, 'plexo.port')
  const pidFile = join(tmpRoot, 'plexo.pid')

  const daemonProc = spawn(
    process.execPath,
    [
      DAEMON_JS,
      '--port',
      String(daemonPort),
      '--data-dir',
      dataDir,
      '--downloads-dir',
      dlDir,
      '--port-file',
      portFile,
      '--pid-file',
      pidFile,
      '--core-url',
      `http://127.0.0.1:${corePort}`
    ],
    {
      cwd: MOD_ROOT,
      env: {
        ...process.env,
        PLEXO_E2E_INTERFACES: 'loopback0=127.0.0.1=127.0.0.0/8=ethernet=lo0',
        PLEXO_E2E_BLOCK_BYTES: String(512 * 1024),
        PLEXO_E2E_STREAMS: '4'
      },
      stdio: ['ignore', 'pipe', 'pipe']
    }
  )

  let daemonLogs = ''
  daemonProc.stdout.on('data', (d) => (daemonLogs += d.toString()))
  daemonProc.stderr.on('data', (d) => (daemonLogs += d.toString()))

  t.after(async () => {
    try {
      await fetch(`${daemonBase}/api/v1/shutdown`, { method: 'POST' })
    } catch {}
    daemonProc.kill()
    targetServer.close()
    coreServer.close()
    await rm(tmpRoot, { recursive: true, force: true }).catch(() => {})
  })

  const health = await waitForHealth(daemonBase, 15_000, () => daemonLogs)
  assert.equal(health.ok, true)
  assert.equal(health.deviceBindingSupported, true)

  // Check networks & settings patch (including proxy password sealing & speedLimit)
  const netRes = await (await fetch(`${daemonBase}/api/v1/networks`)).json()
  assert.equal(netRes.interfaces[0].id, 'loopback0')

  const settingsRes = await (
    await fetch(`${daemonBase}/api/v1/settings`, {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        downloadsAtOnce: 2,
        uploadsAtOnce: 2,
        uploadSpeedLimit: 50 * 1024 * 1024,
        networkPreferences: {
          loopback0: {
            customName: 'Primary Test Link',
            proxy: { enabled: false, type: 'socks5', host: '127.0.0.1', port: 1080, password: 'secret' }
          }
        }
      })
    })
  ).json()
  assert.equal(settingsRes.networkPreferences.loopback0.proxy.hasPassword, true)

  // Test HTTP probe & multi-stream download + polling
  const probe = await (
    await fetch(`${daemonBase}/api/v1/probe/download`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ url: `${targetBase}/file.bin` })
    })
  ).json()
  assert.equal(probe.kind, 'http')
  assert.equal(probe.supportsRanges, true)
  assert.equal(probe.totalBytes, downloadPayload.length)

  const dlStart = await (
    await fetch(`${daemonBase}/api/v1/downloads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        url: `${targetBase}/file.bin`,
        destinationDir: dlDir,
        fileName: 'downloaded.bin',
        interfaceIds: ['loopback0'],
        streamsPerNetwork: 4
      })
    })
  ).json()
  assert.equal(dlStart.ok, true)

  const dlDone = await pollUntilDone(daemonBase, dlStart.id)
  assert.equal(dlDone.status, 'completed', dlDone.error)
  assert.equal(dlDone.progressPct, 100)
  const dlBytes = await readFile(join(dlDir, 'downloaded.bin'))
  assert.equal(createHash('sha256').update(dlBytes).digest('hex'), downloadSha)

  // Test S3 Presigned Multipart parallel upload + polling
  const uploadPayload = randomBytes(2 * 1024 * 1024 + 54321)
  const uploadSha = createHash('sha256').update(uploadPayload).digest('hex')
  const uploadFile = join(upDir, 'upload.bin')
  await writeFile(uploadFile, uploadPayload)

  const upProbe = await (
    await fetch(`${daemonBase}/api/v1/probe/upload`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ sourcePath: uploadFile, provider: 's3' })
    })
  ).json()
  assert.equal(upProbe.multiNicSupported, true)
  assert.equal(upProbe.multiNicMode, 'single-file-parallel')

  const s3Start = await (
    await fetch(`${daemonBase}/api/v1/uploads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        sourcePath: uploadFile,
        provider: 's3',
        partSizeBytes: 1024 * 1024,
        streamsPerNetwork: 3,
        interfaceIds: ['loopback0'],
        providerConfig: {
          partUrls: [
            `${targetBase}/s3-part/1`,
            `${targetBase}/s3-part/2`,
            `${targetBase}/s3-part/3`
          ],
          completeUrl: `${targetBase}/s3-complete`
        }
      })
    })
  ).json()
  const s3Done = await pollUntilDone(daemonBase, s3Start.id)
  assert.equal(s3Done.status, 'completed', s3Done.error)
  assert.equal(s3Completed, true)
  const reassembledS3 = Buffer.concat([s3Parts.get(1), s3Parts.get(2), s3Parts.get(3)])
  assert.equal(createHash('sha256').update(reassembledS3).digest('hex'), uploadSha)

  // Test chunked-put parallel upload
  const chunkedStart = await (
    await fetch(`${daemonBase}/api/v1/uploads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        sourcePath: uploadFile,
        provider: 'chunked-put',
        partSizeBytes: 700 * 1024,
        streamsPerNetwork: 4,
        interfaceIds: ['loopback0'],
        providerConfig: {
          url: `${targetBase}/chunked`,
          finalizeUrl: `${targetBase}/chunked-done`
        }
      })
    })
  ).json()
  const chunkedDone = await pollUntilDone(daemonBase, chunkedStart.id)
  assert.equal(chunkedDone.status, 'completed', chunkedDone.error)
  assert.ok(chunkedFinalized)
  const reassembledChunked = Buffer.concat(
    [...chunkedParts.entries()].sort((a, b) => a[0] - b[0]).map(([, b]) => b)
  )
  assert.equal(createHash('sha256').update(reassembledChunked).digest('hex'), uploadSha)

  // Test sequential 308 resumable (GCS/GDrive/Kaggle pattern)
  const resStart = await (
    await fetch(`${daemonBase}/api/v1/uploads`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        sourcePath: uploadFile,
        provider: 'gcs-resumable',
        partSizeBytes: 512 * 1024,
        interfaceIds: ['loopback0'],
        providerConfig: {
          sessionUrl: `${targetBase}/resumable-session`
        }
      })
    })
  ).json()
  const resDone = await pollUntilDone(daemonBase, resStart.id)
  assert.equal(resDone.status, 'completed', resDone.error)
  const reassembledRes = Buffer.concat(gdriveChunks)
  assert.equal(createHash('sha256').update(reassembledRes).digest('hex'), uploadSha)

  // Verify Core received managed-worker acquire & release calls for tasks
  assert.ok(coreCalls.some((c) => c.url === '/v1/runtime/acquire' && c.body.module === 'plexo'))
  assert.ok(coreCalls.some((c) => c.url === '/v1/runtime/release' && c.body.unload === false))

  // Test CLI against running daemon
  const cliOut = await new Promise((res, rej) => {
    const p = spawn(process.execPath, [CLI_JS, 'providers'], {
      env: { ...process.env, PLEXO_URL: daemonBase },
      stdio: ['ignore', 'pipe', 'pipe']
    })
    let out = ''
    p.stdout.on('data', (d) => (out += d))
    p.on('exit', (code) => (code === 0 ? res(JSON.parse(out)) : rej(new Error(`CLI exit ${code}`))))
  })
  assert.equal(cliOut.providers.length, 12)

  // Test MCP server stdio handshake & tools
  const transport = new StdioClientTransport({
    command: process.execPath,
    args: [MCP_JS],
    env: { ...process.env, PLEXO_URL: daemonBase, PLEXO_CORE_URL: `http://127.0.0.1:${corePort}` }
  })
  const mcpClient = new Client({ name: 'test-client', version: '1.0.0' })
  await mcpClient.connect(transport)
  const listedTools = await mcpClient.listTools()
  assert.ok(listedTools.tools.some((tool) => tool.name === 'start_download'))
  assert.ok(listedTools.tools.some((tool) => tool.name === 'start_upload'))
  assert.ok(listedTools.tools.some((tool) => tool.name === 'get_transfer_status'))
  assert.ok(listedTools.tools.some((tool) => tool.name === 'wait_for_transfer'))
  const mcpNetworks = await mcpClient.callTool({ name: 'list_networks', arguments: {} })
  const parsedMcpNet = JSON.parse(mcpNetworks.content[0].text)
  assert.equal(parsedMcpNet.deviceBindingSupported, true)
  await mcpClient.close()
})
