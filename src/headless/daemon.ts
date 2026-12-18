import { mkdirSync, rmSync, writeFileSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { dirname, join, resolve } from 'node:path'
import { URL } from 'node:url'
import { notifyHeadlessQuit, runtimeApp as app } from '../main/electronRuntime'
import type {
  AppSettings,
  BrowserContext,
  TelegramCredentials,
  UsenetServerInput
} from '../shared/types'
import { CoreLeaseClient } from './coreClient'
import { TransferService, type StartDownloadParams } from './transferService'
import type { StartUploadRequest, UploadProviderId } from './upload/types'

function parseArgs(argv: string[]): {
  host: string
  port: number
  dataDir?: string
  downloadsDir?: string
  portFile?: string
  pidFile?: string
  idleExitSec: number
  coreUrl?: string
} {
  const get = (flag: string): string | undefined => {
    const idx = argv.indexOf(flag)
    return idx >= 0 ? argv[idx + 1] : undefined
  }
  return {
    host: get('--host') || process.env['PLEXO_HOST'] || '127.0.0.1',
    port: Number(get('--port') || process.env['PLEXO_PORT'] || 11465),
    dataDir: get('--data-dir') || process.env['PLEXO_USER_DATA'],
    downloadsDir: get('--downloads-dir') || process.env['PLEXO_DOWNLOADS_DIR'],
    portFile: get('--port-file') || process.env['PLEXO_PORT_FILE'],
    pidFile: get('--pid-file') || process.env['PLEXO_PID_FILE'],
    idleExitSec: Number(get('--idle-exit-sec') || process.env['PLEXO_IDLE_EXIT_SEC'] || 0),
    coreUrl: get('--core-url') || process.env['PLEXO_CORE_URL']
  }
}

async function readJsonBody<T = Record<string, unknown>>(req: IncomingMessage): Promise<T> {
  const chunks: Buffer[] = []
  let total = 0
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
    total += buf.length
    if (total > 2 * 1024 * 1024) throw new Error('Request body too large')
    chunks.push(buf)
  }
  const text = Buffer.concat(chunks).toString('utf8').trim()
  if (!text) return {} as T
  return JSON.parse(text) as T
}

function sendJson(res: ServerResponse, status: number, body: unknown): void {
  if (res.writableEnded || res.destroyed) return
  res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' })
  res.end(JSON.stringify(body))
}

async function main(): Promise<void> {
  const opts = parseArgs(process.argv.slice(2))
  const startedAt = Date.now()
  const coreClient = new CoreLeaseClient(opts.coreUrl, opts.port)
  const service = new TransferService({
    dataDir: opts.dataDir,
    downloadsDir: opts.downloadsDir,
    coreClient
  })

  const sseClients = new Set<ServerResponse>()
  service.on('event', (ev) => {
    const payload = `data: ${JSON.stringify(ev)}\n\n`
    for (const client of sseClients) {
      if (!client.writableEnded && !client.destroyed) client.write(payload)
    }
  })

  let lastActivityAt = Date.now()
  const touchActivity = (): void => {
    lastActivityAt = Date.now()
    void coreClient.touchService()
  }

  let shuttingDown = false
  let server: ReturnType<typeof createServer>

  const shutdown = async (reason: string): Promise<void> => {
    if (shuttingDown) return
    shuttingDown = true
    console.error(`[plexo] shutting down (${reason})...`)
    for (const client of sseClients) client.end()
    sseClients.clear()
    await service.shutdown()
    notifyHeadlessQuit(0)
    if (opts.portFile) rmSync(resolve(opts.portFile), { force: true })
    if (opts.pidFile) rmSync(resolve(opts.pidFile), { force: true })
    await new Promise<void>((r) => server.close(() => r())).catch(() => {})
    process.exit(0)
  }

  if (opts.idleExitSec > 0) {
    setInterval(() => {
      if (
        !shuttingDown &&
        service.activeCount() === 0 &&
        coreClient.activeLeaseCount() === 0 &&
        Date.now() - lastActivityAt >= opts.idleExitSec * 1000
      ) {
        void shutdown('idle_timeout')
      }
    }, 5000).unref()
  }

  server = createServer(async (req, res) => {
    touchActivity()
    const method = (req.method ?? 'GET').toUpperCase()
    const url = new URL(req.url ?? '/', `http://${opts.host}:${opts.port}`)
    const path = url.pathname

    try {
      if (method === 'GET' && path === '/health') {
        const net = await service.listNetworks()
        return sendJson(res, 200, {
          ok: true,
          service: 'plexo',
          version: app.getVersion(),
          pid: process.pid,
          port: opts.port,
          uptime_sec: Number(((Date.now() - startedAt) / 1000).toFixed(1)),
          deviceBindingSupported: net.deviceBindingSupported,
          networksCount: net.interfaces.length,
          activeTransfers: service.activeCount(),
          activeCoreLeases: coreClient.activeLeaseCount()
        })
      }

      if (method === 'POST' && path === '/api/v1/shutdown') {
        sendJson(res, 200, { ok: true, stopping: true })
        setImmediate(() => void shutdown('api_shutdown'))
        return
      }

      if (method === 'GET' && path === '/api/v1/events') {
        res.writeHead(200, {
          'Content-Type': 'text/event-stream',
          'Cache-Control': 'no-cache',
          Connection: 'keep-alive'
        })
        res.write(`data: ${JSON.stringify({ type: 'connected', ts: Date.now() })}\n\n`)
        sseClients.add(res)
        req.on('close', () => sseClients.delete(res))
        return
      }

      if (method === 'GET' && path === '/api/v1/networks') {
        return sendJson(res, 200, await service.listNetworks())
      }

      if (method === 'GET' && path === '/api/v1/networks/usage') {
        return sendJson(res, 200, { usage: await service.getNetworkUsage() })
      }

      const resetMatch = /^\/api\/v1\/networks\/([^/]+)\/reset-usage$/.exec(path)
      if (method === 'POST' && resetMatch) {
        await service.resetNetworkUsage(decodeURIComponent(resetMatch[1]))
        return sendJson(res, 200, { ok: true })
      }

      if (method === 'GET' && path === '/api/v1/settings') {
        return sendJson(res, 200, await service.getSettings())
      }

      if (method === 'PATCH' && path === '/api/v1/settings') {
        const patch = await readJsonBody<AppSettings>(req)
        return sendJson(res, 200, await service.updateSettings(patch))
      }

      if (method === 'GET' && path === '/api/v1/fs/free-space') {
        const dir = url.searchParams.get('dir') ?? undefined
        return sendJson(res, 200, { freeBytes: await service.freeSpace(dir) })
      }

      if (method === 'GET' && path === '/api/v1/upload-providers') {
        return sendJson(res, 200, { providers: service.listUploadProviders() })
      }

      if (method === 'POST' && path === '/api/v1/probe/download') {
        const body = await readJsonBody<{ url: string; browser?: BrowserContext }>(req)
        if (!body.url) return sendJson(res, 400, { ok: false, error: 'url is required' })
        return sendJson(res, 200, await service.probeDownload(body.url, body.browser))
      }

      if (method === 'POST' && path === '/api/v1/probe/upload') {
        const body = await readJsonBody<{
          sourcePath: string
          provider: UploadProviderId
          files?: string[]
          partSizeBytes?: number
        }>(req)
        if (!body.sourcePath || !body.provider) {
          return sendJson(res, 400, { ok: false, error: 'sourcePath and provider are required' })
        }
        return sendJson(
          res,
          200,
          await service.probeUpload(body.sourcePath, body.provider, body.files, body.partSizeBytes)
        )
      }

      if (method === 'POST' && path === '/api/v1/downloads') {
        const body = await readJsonBody<StartDownloadParams>(req)
        if (!body.url) return sendJson(res, 400, { ok: false, error: 'url is required' })
        const id = await service.startDownload(body)
        const transfer = await service.getTransfer(id)
        return sendJson(res, 201, { ok: true, id, transfer })
      }

      if (method === 'POST' && path === '/api/v1/uploads') {
        const body = await readJsonBody<
          Omit<StartUploadRequest, 'interfaceIds'> & { interfaceIds?: string[] }
        >(req)
        if (!body.sourcePath || !body.provider) {
          return sendJson(res, 400, { ok: false, error: 'sourcePath and provider are required' })
        }
        const id = await service.startUpload(body)
        const transfer = await service.getTransfer(id)
        return sendJson(res, 201, { ok: true, id, transfer })
      }

      if (method === 'GET' && path === '/api/v1/transfers') {
        const direction = url.searchParams.get('direction') as 'download' | 'upload' | null
        const status = url.searchParams.get('status') ?? undefined
        const includeStreams = url.searchParams.get('includeStreams') === 'true'
        const includeUnits = url.searchParams.get('includeUnits') === 'true'
        const transfers = await service.listTransfers({
          ...(direction && { direction }),
          ...(status && { status }),
          includeStreams,
          includeUnits
        })
        return sendJson(res, 200, { count: transfers.length, transfers })
      }

      const transferIdMatch = /^\/api\/v1\/transfers\/([^/]+)$/.exec(path)
      if (transferIdMatch) {
        const id = decodeURIComponent(transferIdMatch[1])
        if (method === 'GET') {
          const includeStreams = url.searchParams.get('includeStreams') === 'true'
          const includeUnits = url.searchParams.get('includeUnits') === 'true'
          const transfer = await service.getTransfer(id, { includeStreams, includeUnits })
          if (!transfer) return sendJson(res, 404, { ok: false, error: `Transfer not found: ${id}` })
          return sendJson(res, 200, transfer)
        }
        if (method === 'DELETE') {
          const trashFile = url.searchParams.get('trashFile') === 'true'
          await service.removeTransfer(id, trashFile)
          return sendJson(res, 200, { ok: true, id })
        }
      }

      const transferActionMatch =
        /^\/api\/v1\/transfers\/([^/]+)\/(pause|resume|cancel|start-next|move|relink)$/.exec(path)
      if (method === 'POST' && transferActionMatch) {
        const id = decodeURIComponent(transferActionMatch[1])
        const action = transferActionMatch[2]
        if (action === 'pause') await service.pauseTransfer(id)
        else if (action === 'resume') await service.resumeTransfer(id)
        else if (action === 'cancel') await service.cancelTransfer(id)
        else if (action === 'start-next') await service.startNext(id)
        else if (action === 'move') {
          const body = await readJsonBody<{ by: -1 | 1 }>(req)
          await service.moveInQueue(id, body.by === -1 ? -1 : 1)
        } else if (action === 'relink') {
          const body = await readJsonBody<{ url: string; force?: boolean }>(req)
          if (!body.url) return sendJson(res, 400, { ok: false, error: 'url is required' })
          await service.relinkDownload(id, body.url, body.force === true)
        }
        return sendJson(res, 200, { ok: true, id, transfer: await service.getTransfer(id) })
      }

      const setNetMatch = /^\/api\/v1\/transfers\/([^/]+)\/networks\/([^/]+)$/.exec(path)
      if (method === 'POST' && setNetMatch) {
        const id = decodeURIComponent(setNetMatch[1])
        const networkId = decodeURIComponent(setNetMatch[2])
        const body = await readJsonBody<{ enabled: boolean }>(req)
        await service.setTransferNetwork(id, networkId, body.enabled === true)
        return sendJson(res, 200, { ok: true, id, transfer: await service.getTransfer(id) })
      }

      const torrentFilesMatch = /^\/api\/v1\/transfers\/([^/]+)\/torrent\/files$/.exec(path)
      if (torrentFilesMatch) {
        const id = decodeURIComponent(torrentFilesMatch[1])
        if (method === 'GET') return sendJson(res, 200, { files: await service.torrentFiles(id) })
        if (method === 'POST') {
          const body = await readJsonBody<{ selected: number[] }>(req)
          await service.chooseTorrentFiles(id, body.selected ?? [])
          return sendJson(res, 200, { ok: true })
        }
      }

      const torrentTrackersMatch = /^\/api\/v1\/transfers\/([^/]+)\/torrent\/trackers$/.exec(path)
      if (torrentTrackersMatch) {
        const id = decodeURIComponent(torrentTrackersMatch[1])
        if (method === 'GET') return sendJson(res, 200, await service.torrentTrackers(id))
        if (method === 'POST') {
          const body = await readJsonBody<{ trackers: string[] }>(req)
          return sendJson(res, 200, await service.addTorrentTrackers(id, body.trackers ?? []))
        }
      }

      if (path === '/api/v1/history') {
        if (method === 'GET') return sendJson(res, 200, await service.listHistory())
        if (method === 'DELETE') {
          await service.clearHistory()
          return sendJson(res, 200, { ok: true })
        }
      }

      if (path === '/api/v1/usenet/server') {
        if (method === 'GET') return sendJson(res, 200, { server: await service.getUsenetServer() })
        if (method === 'PUT') {
          const body = await readJsonBody<UsenetServerInput>(req)
          return sendJson(res, 200, await service.saveUsenetServer(body))
        }
      }
      if (path === '/api/v1/usenet/backup') {
        if (method === 'PUT') {
          const body = await readJsonBody<UsenetServerInput>(req)
          return sendJson(res, 200, await service.saveUsenetBackup(body))
        }
        if (method === 'DELETE') {
          return sendJson(res, 200, await service.saveUsenetBackup(null))
        }
      }
      if (method === 'POST' && path === '/api/v1/usenet/test') {
        const body = await readJsonBody<{ server: UsenetServerInput; backup?: boolean }>(req)
        await service.testUsenetServer(body.server, body.backup === true)
        return sendJson(res, 200, { ok: true })
      }

      if (method === 'GET' && path === '/api/v1/telegram/state') {
        return sendJson(res, 200, service.telegramState())
      }
      if (method === 'POST' && path === '/api/v1/telegram/login') {
        const body = await readJsonBody<TelegramCredentials>(req)
        await service.telegramStartLogin(body)
        return sendJson(res, 200, service.telegramState())
      }
      if (method === 'POST' && path === '/api/v1/telegram/qr-login') {
        await service.telegramStartQrLogin()
        return sendJson(res, 200, service.telegramState())
      }
      if (method === 'POST' && path === '/api/v1/telegram/code') {
        const body = await readJsonBody<{ code: string }>(req)
        await service.telegramSubmitCode(body.code)
        return sendJson(res, 200, service.telegramState())
      }
      if (method === 'POST' && path === '/api/v1/telegram/password') {
        const body = await readJsonBody<{ password: string }>(req)
        await service.telegramSubmitPassword(body.password)
        return sendJson(res, 200, service.telegramState())
      }
      if (method === 'POST' && path === '/api/v1/telegram/logout') {
        await service.telegramLogout()
        return sendJson(res, 200, service.telegramState())
      }
      if (method === 'GET' && path === '/api/v1/telegram/media') {
        const offsetId = url.searchParams.get('offsetId')
        const limit = url.searchParams.get('limit')
        return sendJson(
          res,
          200,
          await service.telegramListMedia(
            offsetId ? Number(offsetId) : undefined,
            limit ? Number(limit) : undefined
          )
        )
      }

      return sendJson(res, 404, { ok: false, error: `Not found: ${method} ${path}` })
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error)
      return sendJson(res, 400, { ok: false, error: message })
    }
  })

  await service.ready()
  await new Promise<void>((resolveListen, rejectListen) => {
    server.once('error', rejectListen)
    server.listen(opts.port, opts.host, () => resolveListen())
  })

  const portFile = opts.portFile ? resolve(opts.portFile) : join(app.getPath('userData'), 'plexo.port')
  const pidFile = opts.pidFile ? resolve(opts.pidFile) : join(app.getPath('userData'), 'plexo.pid')
  mkdirSync(dirname(portFile), { recursive: true })
  mkdirSync(dirname(pidFile), { recursive: true })
  writeFileSync(portFile, String(opts.port), 'utf8')
  writeFileSync(pidFile, String(process.pid), 'utf8')

  process.on('SIGINT', () => void shutdown('SIGINT'))
  process.on('SIGTERM', () => void shutdown('SIGTERM'))

  console.error(`[plexo] headless daemon listening on http://${opts.host}:${opts.port} (pid=${process.pid})`)
}

void main().catch((err) => {
  console.error('[plexo] fatal startup error:', err)
  process.exit(1)
})
