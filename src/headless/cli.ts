import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import { PlexoDaemonClient } from './daemonClient'
import type { TransferSnapshot } from './transferService'
import type { UploadProviderId } from './upload/types'

function parseFlags(args: string[]): { positionals: string[]; flags: Record<string, string | string[] | boolean> } {
  const positionals: string[] = []
  const flags: Record<string, string | string[] | boolean> = {}
  for (let i = 0; i < args.length; i++) {
    const token = args[i]
    if (!token.startsWith('--')) {
      positionals.push(token)
      continue
    }
    const key = token.slice(2)
    const next = args[i + 1]
    if (next === undefined || next.startsWith('--')) {
      flags[key] = true
    } else {
      i++
      const prev = flags[key]
      if (typeof prev === 'string') flags[key] = [prev, next]
      else if (Array.isArray(prev)) prev.push(next)
      else flags[key] = next
    }
  }
  return { positionals, flags }
}

function strFlag(flags: Record<string, string | string[] | boolean>, key: string): string | undefined {
  const v = flags[key]
  return typeof v === 'string' ? v : Array.isArray(v) ? v[0] : undefined
}

function arrFlag(flags: Record<string, string | string[] | boolean>, key: string): string[] {
  const v = flags[key]
  if (typeof v === 'string') return [v]
  if (Array.isArray(v)) return v
  return []
}

function parseHeaders(rawList: string[]): Record<string, string> | undefined {
  if (rawList.length === 0) return undefined
  const out: Record<string, string> = {}
  for (const item of rawList) {
    const idx = item.indexOf(':')
    if (idx > 0) out[item.slice(0, idx).trim()] = item.slice(idx + 1).trim()
  }
  return Object.keys(out).length > 0 ? out : undefined
}

function printJson(data: unknown): void {
  process.stdout.write(JSON.stringify(data, null, 2) + '\n')
}

async function waitForJob(
  client: PlexoDaemonClient,
  id: string,
  pollMs: number,
  asJson: boolean
): Promise<TransferSnapshot> {
  while (true) {
    const snap = await client.request<TransferSnapshot>(
      'GET',
      `/api/v1/transfers/${encodeURIComponent(id)}`
    )
    if (!asJson) {
      const mbps = ((snap.speedBytesPerSec * 8) / 1e6).toFixed(2)
      process.stderr.write(
        `\r[${snap.direction}:${snap.status}] ${snap.fileName} ${snap.progressPct}% (${snap.bytesTransferred}/${snap.totalBytes} B) @ ${mbps} Mbps   `
      )
    }
    if (['completed', 'error', 'cancelled', 'paused'].includes(snap.status)) {
      if (!asJson) process.stderr.write('\n')
      return snap
    }
    await new Promise((r) => setTimeout(r, pollMs))
  }
}

async function main(): Promise<void> {
  const { positionals, flags } = parseFlags(process.argv.slice(2))
  const cmd = positionals[0]
  const client = new PlexoDaemonClient()
  const asJson = flags['json'] === true || true

  if (!cmd || cmd === 'help' || flags['help'] === true) {
    console.log(
      [
        'plexo CLI (headless multi-NIC downloader & uploader)',
        '',
        'Commands:',
        '  networks                                 List interfaces & device binding status',
        '  providers                                List supported upload providers',
        '  settings [get | set <json>]              Read or patch settings',
        '  probe-download <url>                     Probe HTTP/Torrent/NZB URL',
        '  probe-upload <path> --provider <p>       Check upload files & multi-NIC support',
        '  download <url> [--out dir] [--streams n] [--interfaces a,b] [--header "K: V"] [--wait]',
        '  upload <path> --provider <p> (--config <json> | --config-file <file>) [--streams n] [--part-size bytes] [--interfaces a,b] [--wait]',
        '  status <id> [--streams] [--units]        Poll transfer progress/speeds',
        '  list [--direction download|upload]       List active/queued transfers',
        '  wait <id> [--poll-ms 1000]               Poll until completion',
        '  pause|resume|cancel|remove <id>          Control transfer lifecycle',
        '  set-network <id> <networkId> --on|--off  Toggle NIC mid-transfer',
        '  relink <id> <newUrl> [--force]           Replace expired download URL',
        '  history [clear]                          View or clear history',
        '  shutdown                                 Stop plexo daemon cleanly'
      ].join('\n')
    )
    return
  }

  let result: unknown
  switch (cmd) {
    case 'networks':
      result = await client.request('GET', '/api/v1/networks')
      break
    case 'providers':
      result = await client.request('GET', '/api/v1/upload-providers')
      break
    case 'settings': {
      if (positionals[1] === 'set' && positionals[2]) {
        result = await client.request('PATCH', '/api/v1/settings', JSON.parse(positionals[2]))
      } else {
        result = await client.request('GET', '/api/v1/settings')
      }
      break
    }
    case 'probe-download': {
      const url = positionals[1]
      if (!url) throw new Error('url required')
      result = await client.request('POST', '/api/v1/probe/download', { url })
      break
    }
    case 'probe-upload': {
      const sourcePath = positionals[1]
      const provider = strFlag(flags, 'provider') as UploadProviderId | undefined
      if (!sourcePath || !provider) throw new Error('sourcePath and --provider required')
      result = await client.request('POST', '/api/v1/probe/upload', {
        sourcePath: resolve(sourcePath),
        provider,
        ...(strFlag(flags, 'part-size') && { partSizeBytes: Number(strFlag(flags, 'part-size')) })
      })
      break
    }
    case 'download': {
      const url = positionals[1]
      if (!url) throw new Error('url required')
      const ifaceRaw = strFlag(flags, 'interfaces')
      const streamsRaw = strFlag(flags, 'streams')
      const res = await client.request<{ id: string; transfer: TransferSnapshot }>(
        'POST',
        '/api/v1/downloads',
        {
          url,
          ...(strFlag(flags, 'out') && { destinationDir: resolve(strFlag(flags, 'out')!) }),
          ...(strFlag(flags, 'name') && { fileName: strFlag(flags, 'name') }),
          ...(ifaceRaw && { interfaceIds: ifaceRaw.split(',').filter(Boolean) }),
          ...(streamsRaw && streamsRaw !== 'auto' && { streamsPerNetwork: Number(streamsRaw) }),
          ...(parseHeaders(arrFlag(flags, 'header')) && {
            headers: parseHeaders(arrFlag(flags, 'header'))
          }),
          ...(strFlag(flags, 'referer') && { referer: strFlag(flags, 'referer') }),
          ...(strFlag(flags, 'user-agent') && { userAgent: strFlag(flags, 'user-agent') })
        }
      )
      if (flags['wait'] === true) {
        result = await waitForJob(client, res.id, Number(strFlag(flags, 'poll-ms') || 1000), asJson)
        if (flags['exit-after'] === true) await client.request('POST', '/api/v1/shutdown', {}, false)
      } else {
        result = res
      }
      break
    }
    case 'upload': {
      const sourcePath = positionals[1]
      const provider = strFlag(flags, 'provider') as UploadProviderId | undefined
      if (!sourcePath || !provider) throw new Error('sourcePath and --provider required')
      const cfgRaw = strFlag(flags, 'config')
      const cfgFile = strFlag(flags, 'config-file')
      const providerConfig = cfgFile
        ? (JSON.parse(readFileSync(resolve(cfgFile), 'utf8')) as Record<string, unknown>)
        : cfgRaw
          ? (JSON.parse(cfgRaw) as Record<string, unknown>)
          : {}
      const ifaceRaw = strFlag(flags, 'interfaces')
      const streamsRaw = strFlag(flags, 'streams')
      const res = await client.request<{ id: string; transfer: TransferSnapshot }>(
        'POST',
        '/api/v1/uploads',
        {
          sourcePath: resolve(sourcePath),
          provider,
          providerConfig,
          ...(ifaceRaw && { interfaceIds: ifaceRaw.split(',').filter(Boolean) }),
          ...(streamsRaw && streamsRaw !== 'auto' && { streamsPerNetwork: Number(streamsRaw) }),
          ...(strFlag(flags, 'part-size') && { partSizeBytes: Number(strFlag(flags, 'part-size')) }),
          ...(strFlag(flags, 'concurrency') && { concurrency: Number(strFlag(flags, 'concurrency')) }),
          ...(parseHeaders(arrFlag(flags, 'header')) && {
            headers: parseHeaders(arrFlag(flags, 'header'))
          }),
          ...(strFlag(flags, 'title') && { title: strFlag(flags, 'title') })
        }
      )
      if (flags['wait'] === true) {
        result = await waitForJob(client, res.id, Number(strFlag(flags, 'poll-ms') || 1000), asJson)
        if (flags['exit-after'] === true) await client.request('POST', '/api/v1/shutdown', {}, false)
      } else {
        result = res
      }
      break
    }
    case 'status': {
      const id = positionals[1]
      if (!id) throw new Error('id required')
      const qs = new URLSearchParams()
      if (flags['streams'] === true) qs.set('includeStreams', 'true')
      if (flags['units'] === true) qs.set('includeUnits', 'true')
      result = await client.request(
        'GET',
        `/api/v1/transfers/${encodeURIComponent(id)}${qs.toString() ? `?${qs.toString()}` : ''}`
      )
      break
    }
    case 'list': {
      const qs = new URLSearchParams()
      if (strFlag(flags, 'direction')) qs.set('direction', strFlag(flags, 'direction')!)
      if (strFlag(flags, 'status')) qs.set('status', strFlag(flags, 'status')!)
      result = await client.request(
        'GET',
        `/api/v1/transfers${qs.toString() ? `?${qs.toString()}` : ''}`
      )
      break
    }
    case 'wait': {
      const id = positionals[1]
      if (!id) throw new Error('id required')
      result = await waitForJob(client, id, Number(strFlag(flags, 'poll-ms') || 1000), asJson)
      break
    }
    case 'pause':
    case 'resume':
    case 'cancel':
    case 'start-next': {
      const id = positionals[1]
      if (!id) throw new Error('id required')
      result = await client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/${cmd}`, {})
      break
    }
    case 'remove': {
      const id = positionals[1]
      if (!id) throw new Error('id required')
      result = await client.request(
        'DELETE',
        `/api/v1/transfers/${encodeURIComponent(id)}${flags['trash'] === true ? '?trashFile=true' : ''}`
      )
      break
    }
    case 'set-network': {
      const [, id, netId] = positionals
      if (!id || !netId) throw new Error('id and networkId required')
      const enabled = flags['off'] === true ? false : true
      result = await client.request(
        'POST',
        `/api/v1/transfers/${encodeURIComponent(id)}/networks/${encodeURIComponent(netId)}`,
        { enabled }
      )
      break
    }
    case 'relink': {
      const [, id, url] = positionals
      if (!id || !url) throw new Error('id and url required')
      result = await client.request('POST', `/api/v1/transfers/${encodeURIComponent(id)}/relink`, {
        url,
        force: flags['force'] === true
      })
      break
    }
    case 'history':
      result =
        positionals[1] === 'clear'
          ? await client.request('DELETE', '/api/v1/history')
          : await client.request('GET', '/api/v1/history')
      break
    case 'free-space':
      result = await client.request(
        'GET',
        `/api/v1/fs/free-space${positionals[1] ? `?dir=${encodeURIComponent(resolve(positionals[1]))}` : ''}`
      )
      break
    case 'shutdown':
      result = await client.request('POST', '/api/v1/shutdown', {}, false)
      break
    default:
      throw new Error(`Unknown command: ${cmd}`)
  }

  printJson(result)
}

void main().catch((err) => {
  console.error(JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) }))
  process.exit(1)
})
