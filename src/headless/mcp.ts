import { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js'
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js'
import { z } from 'zod'
import { PlexoDaemonClient } from './daemonClient'
import type { TransferSnapshot } from './transferService'

const client = new PlexoDaemonClient()

function jsonResult(data: unknown) {
  return {
    content: [{ type: 'text' as const, text: JSON.stringify(data, null, 2) }]
  }
}

function errorResult(error: unknown) {
  const message = error instanceof Error ? error.message : String(error)
  return {
    isError: true,
    content: [{ type: 'text' as const, text: JSON.stringify({ ok: false, error: message }) }]
  }
}

function wrap<T extends Record<string, unknown>>(
  fn: (args: T) => Promise<unknown>
): (args: T) => Promise<ReturnType<typeof jsonResult> | ReturnType<typeof errorResult>> {
  return async (args: T) => {
    try {
      return jsonResult(await fn(args))
    } catch (err) {
      return errorResult(err)
    }
  }
}

const server = new McpServer({
  name: 'plexo',
  version: '1.0.0'
})

server.registerTool(
  'list_networks',
  {
    description:
      'List all active network interfaces (Wi-Fi, Ethernet, USB tethers, etc.), their IDs, IPv4/IPv6 addresses, OS device binding support, and same-subnet warnings.',
    inputSchema: {}
  },
  wrap(async () => client.request('GET', '/api/v1/networks'))
)

server.registerTool(
  'get_network_usage',
  {
    description: 'Get bytes transferred per network interface in its configured data-limit calendar period.',
    inputSchema: {}
  },
  wrap(async () => client.request('GET', '/api/v1/networks/usage'))
)

server.registerTool(
  'reset_network_usage',
  {
    description: 'Reset tracked usage counter for a specific network interface ID.',
    inputSchema: {
      networkId: z.string().describe('Network interface ID from list_networks')
    }
  },
  wrap(async ({ networkId }) =>
    client.request('POST', `/api/v1/networks/${encodeURIComponent(networkId)}/reset-usage`, {})
  )
)

server.registerTool(
  'get_settings',
  {
    description:
      'Read all Plexo global and per-network settings (concurrency, speed/upload limits, slow mode, schedule, destination folders, per-NIC proxies, data caps).',
    inputSchema: {}
  },
  wrap(async () => client.request('GET', '/api/v1/settings'))
)

server.registerTool(
  'update_settings',
  {
    description:
      'Update any Plexo global or per-network setting (downloadsAtOnce, uploadsAtOnce, speedLimit, uploadSpeedLimit, slowMode, slowModeSpeed, destinationDir, defaultDestinationDir, downloadSchedule, networkPreferences including proxy/dataLimit/speedLimit/off/customName).',
    inputSchema: {
      patch: z.record(z.string(), z.unknown()).describe('Partial AppSettings object to merge')
    }
  },
  wrap(async ({ patch }) => client.request('PATCH', '/api/v1/settings', patch))
)

server.registerTool(
  'free_space',
  {
    description: 'Check free disk space in bytes for a target directory.',
    inputSchema: {
      dir: z.string().optional().describe('Directory path to check; defaults to configured downloads directory')
    }
  },
  wrap(async ({ dir }) =>
    client.request('GET', `/api/v1/fs/free-space${dir ? `?dir=${encodeURIComponent(dir)}` : ''}`)
  )
)

server.registerTool(
  'probe_download',
  {
    description:
      'Probe a download target (HTTP/HTTPS URL, magnet link, .torrent path/URL, or .nzb path/URL) to inspect size, range support, suggested filename, or torrent/NZB file entries before starting.',
    inputSchema: {
      url: z.string().describe('URL, magnet link, or absolute path to .torrent / .nzb'),
      headers: z.record(z.string(), z.string()).optional(),
      referer: z.string().optional(),
      userAgent: z.string().optional(),
      cookies: z
        .array(
          z.object({
            name: z.string(),
            value: z.string(),
            domain: z.string(),
            hostOnly: z.boolean(),
            path: z.string(),
            secure: z.boolean()
          })
        )
        .optional()
    }
  },
  wrap(async ({ url, headers, referer, userAgent, cookies }) =>
    client.request('POST', '/api/v1/probe/download', {
      url,
      ...(headers || referer || userAgent || cookies
        ? {
            browser: {
              cookies: cookies ?? [],
              ...(referer && { referer }),
              ...(userAgent && { userAgent }),
              ...(headers && { headers })
            }
          }
        : {})
    })
  )
)

server.registerTool(
  'start_download',
  {
    description:
      'Start an asynchronous multi-NIC download (HTTP/HTTPS, magnet, .torrent, .nzb, or telegram:<messageId>). Returns job ID immediately; poll progress with get_transfer_status or wait_for_transfer.',
    inputSchema: {
      url: z.string().describe('Download URL, magnet link, local .torrent/.nzb path, or telegram:<messageId>'),
      destinationDir: z.string().optional().describe('Target directory; defaults to configured downloads dir'),
      fileName: z.string().optional().describe('Override destination file/folder name'),
      interfaceIds: z
        .array(z.string())
        .optional()
        .describe('Network interface IDs to combine; defaults to all enabled interfaces'),
      streamsPerNetwork: z
        .number()
        .int()
        .min(1)
        .max(32)
        .optional()
        .describe('Parallel HTTP streams per NIC (1-32). Omit for Auto adaptive scaling.'),
      headers: z.record(z.string(), z.string()).optional().describe('Custom HTTP request headers (e.g. Authorization)'),
      referer: z.string().optional(),
      userAgent: z.string().optional(),
      cookies: z
        .array(
          z.object({
            name: z.string(),
            value: z.string(),
            domain: z.string(),
            hostOnly: z.boolean(),
            path: z.string(),
            secure: z.boolean()
          })
        )
        .optional(),
      selectedFiles: z.array(z.number().int().min(0)).optional().describe('For torrents: 0-based file indexes to download'),
      customTrackers: z.array(z.string()).optional().describe('For torrents: extra tracker URLs')
    }
  },
  wrap(async (args) => client.request('POST', '/api/v1/downloads', args))
)

server.registerTool(
  'list_upload_providers',
  {
    description:
      'List all supported upload providers (s3, huggingface, azure-blob, tus, chunked-put, kaggle, gdrive, gcs-resumable, dropbox, onedrive, github-release, single-stream) and whether each supports single-file vs multi-file multi-NIC aggregation.',
    inputSchema: {}
  },
  wrap(async () => client.request('GET', '/api/v1/upload-providers'))
)

server.registerTool(
  'probe_upload',
  {
    description:
      'Inspect a local file or directory for upload, checking file counts, total bytes, whether multi-NIC aggregation applies for the chosen provider, and recommended partSizeBytes.',
    inputSchema: {
      sourcePath: z.string().describe('Absolute path to local file or directory'),
      provider: z.enum([
        's3',
        'huggingface',
        'azure-blob',
        'tus',
        'chunked-put',
        'kaggle',
        'gdrive',
        'gcs-resumable',
        'dropbox',
        'onedrive',
        'github-release',
        'single-stream'
      ]),
      files: z.array(z.string()).optional().describe('Optional subset of relative/absolute file paths if sourcePath is a directory'),
      partSizeBytes: z.number().int().positive().optional()
    }
  },
  wrap(async (args) => client.request('POST', '/api/v1/probe/upload', args))
)

server.registerTool(
  'start_upload',
  {
    description:
      'Start an asynchronous multi-NIC upload (single file or directory batch) to any supported provider (s3, huggingface, azure-blob, tus, chunked-put, kaggle, gdrive, gcs-resumable, dropbox, onedrive, github-release, single-stream). Returns job ID immediately for polling.',
    inputSchema: {
      sourcePath: z.string().describe('Absolute path to local file or directory'),
      provider: z.enum([
        's3',
        'huggingface',
        'azure-blob',
        'tus',
        'chunked-put',
        'kaggle',
        'gdrive',
        'gcs-resumable',
        'dropbox',
        'onedrive',
        'github-release',
        'single-stream'
      ]),
      providerConfig: z
        .record(z.string(), z.unknown())
        .describe('Provider-specific config (credentials/tokens, bucket/key, repoId, datasetSlug, folderId, url, etc.)'),
      files: z.array(z.string()).optional(),
      interfaceIds: z.array(z.string()).optional().describe('Network interface IDs to use; defaults to all enabled NICs'),
      streamsPerNetwork: z.number().int().min(1).max(32).optional().describe('Parallel upload streams per NIC for parallel-part providers'),
      partSizeBytes: z.number().int().positive().optional().describe('Chunk/part size in bytes'),
      concurrency: z.number().int().min(1).max(32).optional().describe('Concurrent file uploads for multi-file directory batches'),
      headers: z.record(z.string(), z.string()).optional(),
      title: z.string().optional().describe('Friendly job name')
    }
  },
  wrap(async (args) => client.request('POST', '/api/v1/uploads', args))
)

server.registerTool(
  'list_transfers',
  {
    description: 'List all active and queued downloads and uploads with live progress, speed, and per-NIC metrics.',
    inputSchema: {
      direction: z.enum(['download', 'upload']).optional(),
      status: z.string().optional(),
      includeStreams: z.boolean().optional()
    }
  },
  wrap(async ({ direction, status, includeStreams }) => {
    const qs = new URLSearchParams()
    if (direction) qs.set('direction', direction)
    if (status) qs.set('status', status)
    if (includeStreams) qs.set('includeStreams', 'true')
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return client.request('GET', `/api/v1/transfers${suffix}`)
  })
)

server.registerTool(
  'get_transfer_status',
  {
    description:
      'Poll live status, progressPct, bytesTransferred, totalBytes, speedBytesPerSec, peakSpeedBytesPerSec, ETA, Core lease ID, and per-NIC breakdown for any download or upload (active or completed).',
    inputSchema: {
      id: z.string().describe('Transfer ID returned by start_download or start_upload'),
      includeStreams: z.boolean().optional().describe('Include per-stream / per-peer breakdown'),
      includeUnits: z.boolean().optional().describe('Include per-block / per-piece map')
    }
  },
  wrap(async ({ id, includeStreams, includeUnits }) => {
    const qs = new URLSearchParams()
    if (includeStreams) qs.set('includeStreams', 'true')
    if (includeUnits) qs.set('includeUnits', 'true')
    const suffix = qs.toString() ? `?${qs.toString()}` : ''
    return client.request('GET', `/api/v1/transfers/${encodeURIComponent(id)}${suffix}`)
  })
)

server.registerTool(
  'wait_for_transfer',
  {
    description:
      'Poll a transfer internally until it reaches a terminal state (completed, error, cancelled, paused) or timeoutSeconds elapses, returning the latest TransferSnapshot.',
    inputSchema: {
      id: z.string(),
      timeoutSeconds: z.number().min(1).max(300).optional().describe('Default 30s'),
      pollIntervalMs: z.number().int().min(200).max(10_000).optional().describe('Default 1000ms')
    }
  },
  wrap(async ({ id, timeoutSeconds = 30, pollIntervalMs = 1000 }) => {
    const deadline = Date.now() + timeoutSeconds * 1000
    let latest: TransferSnapshot | undefined
    while (true) {
      latest = await client.request<TransferSnapshot>(
        'GET',
        `/api/v1/transfers/${encodeURIComponent(id)}`
      )
      if (['completed', 'error', 'cancelled', 'paused'].includes(latest.status)) {
        return { finished: true, transfer: latest }
      }
      if (Date.now() >= deadline) {
        return { finished: false, timedOut: true, transfer: latest }
      }
      await new Promise((r) => setTimeout(r, Math.min(pollIntervalMs, Math.max(50, deadline - Date.now()))))
    }
  })
)

server.registerTool(
  'pause_transfer',
  {
    description: 'Pause an active or queued download/upload cleanly (preserving resumable state).',
    inputSchema: { id: z.string() }
  },
  wrap(async ({ id }) => client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/pause`, {}))
)

server.registerTool(
  'resume_transfer',
  {
    description: 'Resume a paused or failed transfer from its saved checkpoint.',
    inputSchema: { id: z.string() }
  },
  wrap(async ({ id }) => client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/resume`, {}))
)

server.registerTool(
  'cancel_transfer',
  {
    description: 'Cancel a running or queued transfer.',
    inputSchema: { id: z.string() }
  },
  wrap(async ({ id }) => client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/cancel`, {}))
)

server.registerTool(
  'remove_transfer',
  {
    description: 'Remove a transfer from queue/history, optionally deleting the downloaded file.',
    inputSchema: {
      id: z.string(),
      trashFile: z.boolean().optional()
    }
  },
  wrap(async ({ id, trashFile }) =>
    client.request(
      'DELETE',
      `/api/v1/transfers/${encodeURIComponent(id)}${trashFile ? '?trashFile=true' : ''}`
    )
  )
)

server.registerTool(
  'set_transfer_network',
  {
    description: 'Enable or disable a specific network interface mid-transfer without stopping it.',
    inputSchema: {
      id: z.string(),
      networkId: z.string(),
      enabled: z.boolean()
    }
  },
  wrap(async ({ id, networkId, enabled }) =>
    client.request(
      'POST',
      `/api/v1/transfers/${encodeURIComponent(id)}/networks/${encodeURIComponent(networkId)}`,
      { enabled }
    )
  )
)

server.registerTool(
  'reorder_queue',
  {
    description: 'Move a queued transfer to front (start-next) or earlier/later (-1 / 1).',
    inputSchema: {
      id: z.string(),
      action: z.enum(['start-next', 'move']),
      by: z.union([z.literal(-1), z.literal(1)]).optional()
    }
  },
  wrap(async ({ id, action, by }) => {
    if (action === 'start-next') {
      return client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/start-next`, {})
    }
    return client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/move`, {
      by: by ?? -1
    })
  })
)

server.registerTool(
  'relink_download',
  {
    description: 'Replace an expired/broken HTTP download URL while keeping already-downloaded bytes.',
    inputSchema: {
      id: z.string(),
      url: z.string(),
      force: z.boolean().optional()
    }
  },
  wrap(async ({ id, url, force }) =>
    client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/relink`, { url, force })
  )
)

server.registerTool(
  'torrent_files',
  {
    description: 'List files inside a torrent download and whether each is selected.',
    inputSchema: { id: z.string() }
  },
  wrap(async ({ id }) => client.request('GET', `/api/v1/transfers/${encodeURIComponent(id)}/torrent/files`))
)

server.registerTool(
  'choose_torrent_files',
  {
    description: 'Select which file indexes of a torrent download should be fetched.',
    inputSchema: {
      id: z.string(),
      selected: z.array(z.number().int().min(0))
    }
  },
  wrap(async ({ id, selected }) =>
    client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/torrent/files`, { selected })
  )
)

server.registerTool(
  'torrent_trackers',
  {
    description: 'Get default and custom trackers for a torrent download.',
    inputSchema: { id: z.string() }
  },
  wrap(async ({ id }) =>
    client.request('GET', `/api/v1/transfers/${encodeURIComponent(id)}/torrent/trackers`)
  )
)

server.registerTool(
  'add_torrent_trackers',
  {
    description: 'Add custom tracker announce URLs to a torrent download.',
    inputSchema: {
      id: z.string(),
      trackers: z.array(z.string())
    }
  },
  wrap(async ({ id, trackers }) =>
    client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/torrent/trackers`, {
      trackers
    })
  )
)

server.registerTool(
  'list_history',
  {
    description: 'List completed download and upload history.',
    inputSchema: {}
  },
  wrap(async () => client.request('GET', '/api/v1/history'))
)

server.registerTool(
  'clear_history',
  {
    description: 'Clear saved download and upload history (files on disk remain untouched).',
    inputSchema: {}
  },
  wrap(async () => client.request('DELETE', '/api/v1/history'))
)

server.registerTool(
  'usenet_config',
  {
    description: 'Get, configure, or test Usenet primary/backup news servers for NZB downloads.',
    inputSchema: {
      action: z.enum(['get', 'save-server', 'save-backup', 'delete-backup', 'test']),
      server: z
        .object({
          enabled: z.boolean().optional(),
          host: z.string(),
          port: z.number().int().min(1).max(65535),
          tls: z.boolean(),
          username: z.string(),
          connections: z.number().int().min(1).max(100),
          password: z.string().optional()
        })
        .optional(),
      backup: z.boolean().optional()
    }
  },
  wrap(async ({ action, server: srv, backup }) => {
    if (action === 'get') return client.request('GET', '/api/v1/usenet/server')
    if (action === 'delete-backup') return client.request('DELETE', '/api/v1/usenet/backup')
    if (!srv) throw new Error('server object is required')
    if (action === 'save-server') return client.request('PUT', '/api/v1/usenet/server', srv)
    if (action === 'save-backup') return client.request('PUT', '/api/v1/usenet/backup', srv)
    return client.request('POST', '/api/v1/usenet/test', { server: srv, backup })
  })
)

server.registerTool(
  'telegram_control',
  {
    description: 'Manage Telegram Saved Messages authentication and list media items for download.',
    inputSchema: {
      action: z.enum(['state', 'login', 'qr-login', 'code', 'password', 'logout', 'list-media']),
      apiId: z.number().int().optional(),
      apiHash: z.string().optional(),
      phone: z.string().optional(),
      code: z.string().optional(),
      password: z.string().optional(),
      offsetId: z.number().int().optional(),
      limit: z.number().int().optional()
    }
  },
  wrap(async ({ action, apiId, apiHash, phone, code, password, offsetId, limit }) => {
    if (action === 'state') return client.request('GET', '/api/v1/telegram/state')
    if (action === 'login') {
      return client.request('POST', '/api/v1/telegram/login', { apiId, apiHash, phone })
    }
    if (action === 'qr-login') return client.request('POST', '/api/v1/telegram/qr-login', {})
    if (action === 'code') return client.request('POST', '/api/v1/telegram/code', { code })
    if (action === 'password') return client.request('POST', '/api/v1/telegram/password', { password })
    if (action === 'logout') return client.request('POST', '/api/v1/telegram/logout', {})
    const qs = new URLSearchParams()
    if (offsetId !== undefined) qs.set('offsetId', String(offsetId))
    if (limit !== undefined) qs.set('limit', String(limit))
    return client.request(
      'GET',
      `/api/v1/telegram/media${qs.toString() ? `?${qs.toString()}` : ''}`
    )
  })
)

server.registerTool(
  'shutdown_daemon',
  {
    description: 'Gracefully pause/checkpoint any active transfers, release Core leases, and stop the plexo daemon.',
    inputSchema: {}
  },
  wrap(async () => client.request('POST', '/api/v1/shutdown', {}, false))
)

async function main(): Promise<void> {
  const transport = new StdioServerTransport()
  await server.connect(transport)
}

void main().catch((err) => {
  console.error('[plexo-mcp] fatal error:', err)
  process.exit(1)
})
