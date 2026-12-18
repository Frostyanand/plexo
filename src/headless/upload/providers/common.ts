import { createHash, createHmac } from 'node:crypto'
import { createReadStream } from 'node:fs'
import { readdir, stat } from 'node:fs/promises'
import { basename, extname, join, relative, resolve } from 'node:path'
import { URL } from 'node:url'
import { retryAfterMs } from '../../../main/download/chunkDownloader'
import type { UploadFileEntry, UploadPartState, UploadContext } from '../types'
import { HttpUploadError, isConnectionLevelError, type HttpResponseResult, type RoutedHttpPool } from '../httpClient'

export const KIB = 1024
export const MIB = 1024 * 1024

export function mimeTypeFor(filePath: string): string {
  const ext = extname(filePath).toLowerCase()
  const map: Record<string, string> = {
    '.json': 'application/json',
    '.csv': 'text/csv',
    '.txt': 'text/plain',
    '.md': 'text/markdown',
    '.parquet': 'application/vnd.apache.parquet',
    '.zip': 'application/zip',
    '.tar': 'application/x-tar',
    '.gz': 'application/gzip',
    '.png': 'image/png',
    '.jpg': 'image/jpeg',
    '.jpeg': 'image/jpeg',
    '.webp': 'image/webp',
    '.mp4': 'video/mp4',
    '.mp3': 'audio/mpeg',
    '.wav': 'audio/wav',
    '.pdf': 'application/pdf',
    '.safetensors': 'application/octet-stream',
    '.gguf': 'application/octet-stream',
    '.bin': 'application/octet-stream'
  }
  return map[ext] ?? 'application/octet-stream'
}

export async function collectUploadFiles(
  sourcePath: string,
  explicitFiles?: string[]
): Promise<{ isDirectory: boolean; files: UploadFileEntry[] }> {
  const absSource = resolve(sourcePath)
  const rootStat = await stat(absSource)
  if (rootStat.isFile()) {
    return {
      isDirectory: false,
      files: [
        {
          localPath: absSource,
          relativePath: basename(absSource),
          sizeBytes: rootStat.size,
          mimeType: mimeTypeFor(absSource)
        }
      ]
    }
  }
  if (!rootStat.isDirectory()) {
    throw new Error(`Upload source is neither a file nor a directory: ${absSource}`)
  }

  const found: UploadFileEntry[] = []
  const allowSet =
    explicitFiles && explicitFiles.length > 0
      ? new Set(explicitFiles.map((f) => f.replace(/\\/g, '/')))
      : null

  async function walk(dir: string): Promise<void> {
    const entries = await readdir(dir, { withFileTypes: true })
    entries.sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      const full = join(dir, entry.name)
      if (entry.isDirectory()) {
        await walk(full)
      } else if (entry.isFile()) {
        const rel = relative(absSource, full).replace(/\\/g, '/')
        if (allowSet && !allowSet.has(rel) && !allowSet.has(full.replace(/\\/g, '/'))) continue
        const s = await stat(full)
        found.push({
          localPath: full,
          relativePath: rel,
          sizeBytes: s.size,
          mimeType: mimeTypeFor(full)
        })
      }
    }
  }
  await walk(absSource)
  if (found.length === 0) {
    throw new Error(`No files found to upload under ${absSource}`)
  }
  return { isDirectory: true, files: found }
}

export async function sha256FileHex(filePath: string): Promise<string> {
  return new Promise((resolveHash, rejectHash) => {
    const hash = createHash('sha256')
    const stream = createReadStream(filePath)
    stream.on('data', (chunk) => hash.update(chunk))
    stream.on('end', () => resolveHash(hash.digest('hex')))
    stream.on('error', rejectHash)
  })
}

export async function sha256SliceHex(
  filePath: string,
  start: number,
  end: number
): Promise<string> {
  if (end < start) return createHash('sha256').digest('hex')
  return new Promise((resolveHash, rejectHash) => {
    const hash = createHash('sha256')
    const stream = createReadStream(filePath, { start, end })
    stream.on('data', (chunk) => hash.update(chunk))
    stream.on('end', () => resolveHash(hash.digest('hex')))
    stream.on('error', rejectHash)
  })
}

export function extractXmlTag(xml: string, tag: string): string | undefined {
  const re = new RegExp(`<(?:[\\w-]+:)?${tag}>([^<]*)</(?:[\\w-]+:)?${tag}>`, 'i')
  return re.exec(xml)?.[1]?.trim()
}

export function encodeS3Key(key: string): string {
  return key
    .split('/')
    .map((seg) => encodeURIComponent(seg))
    .join('/')
}

export function signAwsV4(params: {
  method: string
  url: string
  region: string
  service: string
  accessKeyId: string
  secretAccessKey: string
  sessionToken?: string
  headers?: Record<string, string>
  payloadHash: string
  now?: Date
}): Record<string, string> {
  const parsed = new URL(params.url)
  const now = params.now ?? new Date()
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '')
  const dateStamp = amzDate.slice(0, 8)

  const headers: Record<string, string> = {}
  for (const [k, v] of Object.entries(params.headers ?? {})) {
    headers[k.toLowerCase()] = v.trim()
  }
  headers['host'] = parsed.host
  headers['x-amz-date'] = amzDate
  headers['x-amz-content-sha256'] = params.payloadHash
  if (params.sessionToken) {
    headers['x-amz-security-token'] = params.sessionToken
  }

  const sortedHeaderKeys = Object.keys(headers).sort()
  const canonicalHeaders = sortedHeaderKeys.map((k) => `${k}:${headers[k]}\n`).join('')
  const signedHeaders = sortedHeaderKeys.join(';')

  const queryPairs = [...parsed.searchParams.entries()]
    .sort((a, b) => (a[0] === b[0] ? a[1].localeCompare(b[1]) : a[0].localeCompare(b[0])))
    .map(([k, v]) => `${awsEncode(k)}=${awsEncode(v)}`)
    .join('&')

  const canonicalPath = parsed.pathname
    .split('/')
    .map((seg) => awsEncode(decodeSafe(seg)))
    .join('/')

  const canonicalRequest = [
    params.method.toUpperCase(),
    canonicalPath || '/',
    queryPairs,
    canonicalHeaders,
    signedHeaders,
    params.payloadHash
  ].join('\n')

  const scope = `${dateStamp}/${params.region}/${params.service}/aws4_request`
  const stringToSign = [
    'AWS4-HMAC-SHA256',
    amzDate,
    scope,
    createHash('sha256').update(canonicalRequest).digest('hex')
  ].join('\n')

  const hmac = (key: Buffer | string, data: string): Buffer =>
    createHmac('sha256', key).update(data).digest()

  const kDate = hmac(`AWS4${params.secretAccessKey}`, dateStamp)
  const kRegion = hmac(kDate, params.region)
  const kService = hmac(kRegion, params.service)
  const kSigning = hmac(kService, 'aws4_request')
  const signature = createHmac('sha256', kSigning).update(stringToSign).digest('hex')

  return {
    ...headers,
    authorization: `AWS4-HMAC-SHA256 Credential=${params.accessKeyId}/${scope}, SignedHeaders=${signedHeaders}, Signature=${signature}`
  }
}

function decodeSafe(s: string): string {
  try {
    return decodeURIComponent(s)
  } catch {
    return s
  }
}

function awsEncode(str: string): string {
  return encodeURIComponent(str).replace(/[!'()*]/g, (c) =>
    `%${c.charCodeAt(0).toString(16).toUpperCase()}`
  )
}

export async function refreshOAuth2Token(
  pool: RoutedHttpPool,
  networkId: string,
  tokenUrl: string,
  params: Record<string, string>,
  signal: AbortSignal
): Promise<string> {
  const form = new URLSearchParams(params).toString()
  const res = await pool.send(networkId, tokenUrl, {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: form,
    signal
  })
  if (res.status < 200 || res.status >= 300) {
    throw new HttpUploadError(res.status, res.text)
  }
  const data = res.json<{ access_token?: string }>()
  if (!data.access_token) {
    throw new Error('OAuth2 token refresh did not return access_token')
  }
  return data.access_token
}

export function buildFileParts(
  fileIndex: number,
  sizeBytes: number,
  partSizeBytes: number,
  startGlobalIndex = 0
): UploadPartState[] {
  if (sizeBytes === 0) {
    return [
      {
        index: startGlobalIndex,
        fileIndex,
        partNumber: 1,
        rangeStart: 0,
        rangeEnd: -1,
        status: 'pending',
        bytesUploaded: 0,
        bytesByInterface: {}
      }
    ]
  }
  const count = Math.ceil(sizeBytes / partSizeBytes)
  return Array.from({ length: count }, (_, idx) => {
    const rangeStart = idx * partSizeBytes
    const rangeEnd = Math.min(rangeStart + partSizeBytes, sizeBytes) - 1
    return {
      index: startGlobalIndex + idx,
      fileIndex,
      partNumber: idx + 1,
      rangeStart,
      rangeEnd,
      status: 'pending',
      bytesUploaded: 0,
      bytesByInterface: {}
    }
  })
}

export function alignPartSize(requested: number | undefined, minBytes: number, alignmentBytes: number, fallbackBytes: number): number {
  const raw = requested && requested > 0 ? requested : fallbackBytes
  const clamped = Math.max(minBytes, raw)
  if (alignmentBytes <= 1) return clamped
  return Math.ceil(clamped / alignmentBytes) * alignmentBytes
}

/**
 * Runs a shared queue of parts across all enabled NICs concurrently.
 * Each NIC spawns `streamsPerNetwork` workers (default 4, capped at 32) and pulls pending
 * parts from the queue so faster NICs automatically carry more of the upload.
 */
export async function runParallelPartQueue(
  ctx: UploadContext,
  parts: UploadPartState[],
  uploadOnePart: (part: UploadPartState, networkId: string, streamId: number) => Promise<void>,
  defaultStreamsPerNetwork = 4
): Promise<void> {
  const enabled = ctx.getEnabledNetworks()
  if (enabled.length === 0) {
    throw new Error('Select at least one enabled network')
  }

  const picked = ctx.request.streamsPerNetwork
  const perNet = Math.min(
    32,
    Math.max(1, picked && picked > 0 ? picked : defaultStreamsPerNetwork)
  )
  const pendingCount = parts.filter((p) => p.status !== 'completed').length
  if (pendingCount === 0) return

  let nextStreamId = 1
  const workers: Promise<void>[] = []
  const streamsPerNet = Math.min(perNet, Math.max(1, Math.ceil(pendingCount / enabled.length)))

  for (let round = 0; round < streamsPerNet; round++) {
    for (const iface of enabled) {
      const streamId = nextStreamId++
      workers.push(
        partWorker(ctx, parts, iface.id, streamId, uploadOnePart)
      )
    }
  }
  await Promise.all(workers)

  const incomplete = parts.filter((p) => p.status !== 'completed')
  if (incomplete.length > 0 && !ctx.signal.aborted) {
    throw new Error(`Upload finished with ${incomplete.length} incomplete part(s)`)
  }
}

async function partWorker(
  ctx: UploadContext,
  parts: UploadPartState[],
  networkId: string,
  streamId: number,
  uploadOnePart: (part: UploadPartState, networkId: string, streamId: number) => Promise<void>
): Promise<void> {
  const MAX_RETRIES = 6
  let consecutiveFailures = 0

  while (!ctx.signal.aborted) {
    const netState = ctx.getNetworkState(networkId)
    if (!netState || !netState.enabled || netState.status === 'limit' || netState.status === 'failed') {
      break
    }

    const part = parts.find((p) => p.status === 'pending')
    if (!part) {
      if (parts.some((p) => p.status === 'uploading')) {
        await sleepAbortable(250, ctx.signal)
        continue
      }
      break
    }

    part.status = 'uploading'
    const prevBytes = part.bytesUploaded
    part.bytesUploaded = 0
    ctx.onStreamUpdate({
      id: streamId,
      interfaceId: networkId,
      fileIndex: part.fileIndex,
      partNumber: part.partNumber,
      rangeStart: part.rangeStart,
      rangeEnd: part.rangeEnd,
      bytesUploaded: 0,
      speedBytesPerSec: 0,
      status: 'uploading'
    })

    try {
      await uploadOnePart(part, networkId, streamId)
      part.status = 'completed'
      const partLen = part.rangeEnd >= part.rangeStart ? part.rangeEnd - part.rangeStart + 1 : 0
      part.bytesUploaded = partLen
      part.bytesByInterface[networkId] = partLen
      consecutiveFailures = 0
      ctx.onProgressChanged()
      await ctx.persistCheckpoint()
    } catch (error) {
      if (ctx.signal.aborted) {
        part.status = 'pending'
        part.bytesUploaded = prevBytes
        break
      }
      part.status = 'pending'
      part.bytesUploaded = prevBytes
      consecutiveFailures++
      ctx.noteRetry(networkId)

      const httpErr = error instanceof HttpUploadError ? error : null
      const connErr = isConnectionLevelError(error)
      const retryable = connErr || (httpErr ? httpErr.transient : false)
      const hasOtherNic = ctx.getEnabledNetworks().some((n) => n.id !== networkId)
      // Fail over off a dead/unreachable NIC quickly when another NIC is available.
      const limit = connErr && hasOtherNic ? 2 : MAX_RETRIES

      if (!retryable || consecutiveFailures >= limit) {
        if (httpErr && httpErr.status === 403 && hasOtherNic) {
          ctx.markNetworkFailure(
            networkId,
            new Error(
              `HTTP 403 on ${networkId} (destination may bind auth/presigned URL to a single IP)`
            )
          )
          break
        }
        if (connErr) {
          ctx.markNetworkFailure(networkId, error)
          break
        }
        throw error
      }

      ctx.onStreamUpdate({
        id: streamId,
        interfaceId: networkId,
        fileIndex: part.fileIndex,
        partNumber: part.partNumber,
        rangeStart: part.rangeStart,
        rangeEnd: part.rangeEnd,
        bytesUploaded: 0,
        speedBytesPerSec: 0,
        status: 'retrying'
      })
      const backoff = httpErr?.retryAfterMs ?? Math.min(15_000, 800 * 2 ** (consecutiveFailures - 1))
      await sleepAbortable(backoff, ctx.signal)
    }
  }

  ctx.onStreamUpdate(null, streamId)
}

export async function sleepAbortable(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted || ms <= 0) return
  await new Promise<void>((resolveWait) => {
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort)
      resolveWait()
    }, ms)
    const onAbort = (): void => {
      clearTimeout(timer)
      resolveWait()
    }
    signal.addEventListener('abort', onAbort, { once: true })
  })
}

export function throwIfBadStatus(res: HttpResponseResult): void {
  if (res.status >= 200 && res.status < 300) return
  throw new HttpUploadError(res.status, res.text, retryAfterMs(res.headers['retry-after']))
}

/**
 * Runs a single control/metadata request across currently enabled NICs, failing over on
 * connection-level errors so a dead primary interface does not stall multi-NIC transfers.
 */
export async function runWithNetworkFallback<T>(
  ctx: UploadContext,
  fn: (networkId: string) => Promise<T>,
  preferredNic?: string,
  options: { markFailedOnOtherHealthy?: boolean } = {}
): Promise<{ result: T; networkId: string }> {
  const enabled = ctx.getEnabledNetworks().map((n) => n.id)
  if (enabled.length === 0) throw new Error('No enabled network available')
  const order =
    preferredNic && enabled.includes(preferredNic)
      ? [preferredNic, ...enabled.filter((id) => id !== preferredNic)]
      : enabled
  let lastErr: unknown
  for (let i = 0; i < order.length; i++) {
    const nicId = order[i]
    try {
      const result = await fn(nicId)
      return { result, networkId: nicId }
    } catch (err) {
      lastErr = err
      if (ctx.signal.aborted || !isConnectionLevelError(err) || i === order.length - 1) {
        throw err
      }
      ctx.noteRetry(nicId)
      if (options.markFailedOnOtherHealthy) {
        ctx.markNetworkFailure(nicId, err)
      }
    }
  }
  throw lastErr
}

/**
 * Runs multiple files concurrently across enabled NICs (least-loaded NIC assigned per file).
 * Used for sequential-per-file providers (Kaggle, GDrive, Dropbox, OneDrive, GitHub Release, batch).
 */
export async function runFilesAcrossNetworks(
  ctx: UploadContext,
  fileIndices: number[],
  uploadFile: (fileIndex: number, networkId: string, streamId: number) => Promise<void>
): Promise<void> {
  const enabled = ctx.getEnabledNetworks()
  if (enabled.length === 0) throw new Error('Select at least one enabled network')
  const requestedConcurrency = ctx.request.concurrency
  const slots =
    requestedConcurrency && requestedConcurrency > 0
      ? Math.min(requestedConcurrency, fileIndices.length)
      : Math.min(fileIndices.length, Math.max(enabled.length, enabled.length * 2))

  let cursor = 0
  let streamSeq = 1
  const workers = Array.from({ length: slots }, async (_, slotIdx) => {
    const streamId = streamSeq++
    let nicCursor = slotIdx % enabled.length
    while (!ctx.signal.aborted) {
      const idx = cursor++
      if (idx >= fileIndices.length) break
      const fileIndex = fileIndices[idx]
      const currentEnabled = ctx.getEnabledNetworks()
      if (currentEnabled.length === 0) throw new Error('All networks failed or were disabled')
      const preferred = currentEnabled[nicCursor % currentEnabled.length].id
      nicCursor++
      await runWithNetworkFallback(
        ctx,
        (nicId) => uploadFile(fileIndex, nicId, streamId),
        preferred,
        { markFailedOnOtherHealthy: true }
      )
    }
  })
  await Promise.all(workers)
}

/**
 * Sequential 256 KiB / 320 KiB chunked PUT uploader with `308 Resume Incomplete` offset recovery
 * and automatic failover across enabled NICs (used by Google Drive, Kaggle GCS, GCS Resumable, OneDrive).
 */
export async function uploadSequentialResumablePut(params: {
  ctx: UploadContext
  pool: RoutedHttpPool
  file: UploadFileEntry
  fileIndex: number
  part: UploadPartState
  sessionUrl: string
  preferredNetworkId: string
  streamId: number
  chunkSizeBytes: number
  headersForChunk?: (start: number, end: number, total: number) => Record<string, string>
}): Promise<HttpResponseResult> {
  const { ctx, pool, file, fileIndex, part, sessionUrl, streamId, chunkSizeBytes } = params
  let activeNic = params.preferredNetworkId
  let offset = part.bytesUploaded

  const chooseNextNic = (failedNic: string): string | null => {
    const candidates = ctx.getEnabledNetworks().filter((n) => n.id !== failedNic)
    return candidates[0]?.id ?? null
  }

  // Handle 0-byte empty file
  if (file.sizeBytes === 0) {
    const res = await pool.send(activeNic, sessionUrl, {
      method: 'PUT',
      headers: {
        'Content-Length': '0',
        'Content-Range': 'bytes */0',
        ...(params.headersForChunk?.(0, -1, 0) ?? {})
      },
      body: Buffer.alloc(0),
      signal: ctx.signal
    })
    if (res.status < 200 || res.status >= 300) throw new HttpUploadError(res.status, res.text)
    part.status = 'completed'
    ctx.onProgressChanged()
    return res
  }

  let retries = 0
  while (offset < file.sizeBytes) {
    ctx.signal.throwIfAborted?.()
    const end = Math.min(offset + chunkSizeBytes, file.sizeBytes) - 1
    const chunkLen = end - offset + 1

    ctx.onStreamUpdate({
      id: streamId,
      interfaceId: activeNic,
      fileIndex,
      partNumber: Math.floor(offset / chunkSizeBytes) + 1,
      rangeStart: offset,
      rangeEnd: end,
      bytesUploaded: 0,
      speedBytesPerSec: 0,
      status: 'uploading'
    })

    let inChunkWritten = 0
    try {
      const res = await pool.sendFileSlice(activeNic, sessionUrl, file.localPath, offset, end, {
        method: 'PUT',
        headers: {
          'Content-Range': `bytes ${offset}-${end}/${file.sizeBytes}`,
          ...(params.headersForChunk?.(offset, end, file.sizeBytes) ?? {})
        },
        signal: ctx.signal,
        throttle: (bytes) => ctx.throttleUpload(activeNic, bytes),
        onBytesWritten: (delta) => {
          inChunkWritten += delta
          part.bytesUploaded = offset + inChunkWritten
          ctx.onBytesUploaded(streamId, activeNic, delta)
        }
      })

      if (res.status === 200 || res.status === 201) {
        part.bytesUploaded = file.sizeBytes
        part.bytesByInterface[activeNic] = (part.bytesByInterface[activeNic] ?? 0) + chunkLen
        part.status = 'completed'
        ctx.onStreamUpdate(null, streamId)
        ctx.onProgressChanged()
        await ctx.persistCheckpoint()
        return res
      }

      if (res.status === 308) {
        const acked = parseAckedUpperBound(res.headers['range'])
        offset = acked !== null ? acked + 1 : end + 1
        part.bytesUploaded = offset
        part.bytesByInterface[activeNic] = (part.bytesByInterface[activeNic] ?? 0) + chunkLen
        retries = 0
        ctx.onProgressChanged()
        await ctx.persistCheckpoint()
        continue
      }

      throw new HttpUploadError(res.status, res.text, retryAfterMs(res.headers['retry-after']))
    } catch (error) {
      if (ctx.signal.aborted) throw error
      part.bytesUploaded = offset
      retries++
      ctx.noteRetry(activeNic)

      if (retries > 6) throw error
      const backupNic = chooseNextNic(activeNic)
      if (isConnectionLevelError(error) && backupNic) {
        ctx.markNetworkFailure(activeNic, error)
        activeNic = backupNic
      } else {
        const waitMs =
          error instanceof HttpUploadError && error.retryAfterMs
            ? error.retryAfterMs
            : Math.min(15_000, 1000 * 2 ** (retries - 1))
        await sleepAbortable(waitMs, ctx.signal)
      }

      // Query server for authoritative committed offset before retrying
      const probe = await pool
        .send(activeNic, sessionUrl, {
          method: 'PUT',
          headers: {
            'Content-Length': '0',
            'Content-Range': `bytes */${file.sizeBytes}`,
            ...(params.headersForChunk?.(0, -1, file.sizeBytes) ?? {})
          },
          body: Buffer.alloc(0),
          signal: ctx.signal
        })
        .catch(() => null)
      if (probe?.status === 200 || probe?.status === 201) {
        part.bytesUploaded = file.sizeBytes
        part.status = 'completed'
        ctx.onStreamUpdate(null, streamId)
        ctx.onProgressChanged()
        return probe
      }
      if (probe?.status === 308) {
        const acked = parseAckedUpperBound(probe.headers['range'])
        if (acked !== null) {
          offset = acked + 1
          part.bytesUploaded = offset
        }
      }
    }
  }

  throw new Error('Sequential resumable upload ended without completion status')
}

function parseAckedUpperBound(rangeHeader: string | undefined): number | null {
  if (!rangeHeader) return null
  const m = /bytes=\d+-(\d+)/i.exec(rangeHeader)
  return m ? Number(m[1]) : null
}
