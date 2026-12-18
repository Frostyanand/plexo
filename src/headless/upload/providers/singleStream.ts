import { randomBytes } from 'node:crypto'
import { createReadStream } from 'node:fs'
import { Readable } from 'node:stream'
import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext } from '../types'
import { runFilesAcrossNetworks, throwIfBadStatus } from './common'

export const singleStreamCapability: ProviderCapability = {
  id: 'single-stream',
  name: 'Generic HTTP PUT/POST/Multipart Form',
  singleFileMultiNic: false,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 0,
  minPartSizeBytes: 0,
  alignmentBytes: 1,
  idempotentParts: false,
  description:
    'Standard monolithic HTTP PUT, POST, or multipart/form-data upload. A single file cannot be split across NICs over standard HTTP without server support; multi-file batches fan out across all enabled NICs.'
}

export async function runSingleStreamUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const url = String(cfg['url'] ?? '').trim()
  if (!url) throw new Error('single-stream requires url')

  const method = String(cfg['method'] ?? (cfg['formFieldName'] ? 'POST' : 'PUT')).toUpperCase()
  const formField = cfg['formFieldName'] ? String(cfg['formFieldName']) : undefined
  const extraFields = (cfg['extraFields'] as Record<string, string> | undefined) ?? {}
  const baseHeaders = {
    ...(ctx.request.headers ?? {}),
    ...((cfg['headers'] as Record<string, string> | undefined) ?? {})
  }

  if (ctx.checkpoint.parts.length === 0) {
    ctx.checkpoint.parts = ctx.files.map((f, idx) => ({
      index: idx,
      fileIndex: idx,
      partNumber: 1,
      rangeStart: 0,
      rangeEnd: Math.max(0, f.sizeBytes - 1),
      status: 'pending',
      bytesUploaded: 0,
      bytesByInterface: {}
    }))
  }

  const results: Array<{ file: string; status: number; body: string }> = []

  await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex, nic, streamId) => {
    const file = ctx.files[fileIndex]
    const part = ctx.checkpoint.parts[fileIndex]
    if (part.status === 'completed') return

    part.bytesUploaded = 0
    ctx.onStreamUpdate({
      id: streamId,
      interfaceId: nic,
      fileIndex,
      partNumber: 1,
      rangeStart: 0,
      rangeEnd: Math.max(0, file.sizeBytes - 1),
      bytesUploaded: 0,
      speedBytesPerSec: 0,
      status: 'uploading'
    })

    let res
    if (formField) {
      const boundary = `----PlexoForm${randomBytes(12).toString('hex')}`
      const fieldPrefix = Object.entries(extraFields)
        .map(
          ([k, v]) =>
            `--${boundary}\r\nContent-Disposition: form-data; name="${k}"\r\n\r\n${v}\r\n`
        )
        .join('')
      const fileHeader = Buffer.from(
        `${fieldPrefix}--${boundary}\r\nContent-Disposition: form-data; name="${formField}"; filename="${file.relativePath}"\r\nContent-Type: ${file.mimeType}\r\n\r\n`,
        'utf8'
      )
      const fileFooter = Buffer.from(`\r\n--${boundary}--\r\n`, 'utf8')
      const totalLength = fileHeader.length + file.sizeBytes + fileFooter.length
      res = await pool.send(nic, url, {
        method,
        headers: {
          ...baseHeaders,
          'Content-Type': `multipart/form-data; boundary=${boundary}`,
          'Content-Length': String(totalLength)
        },
        body: () =>
          Readable.from(
            (async function* () {
              yield fileHeader
              if (file.sizeBytes > 0) {
                for await (const chunk of createReadStream(file.localPath)) {
                  yield chunk
                }
              }
              yield fileFooter
            })()
          ),
        signal: ctx.signal,
        throttle: (b) => ctx.throttleUpload(nic, b),
        onBytesWritten: (delta) => {
          part.bytesUploaded = Math.min(file.sizeBytes, part.bytesUploaded + delta)
          ctx.onBytesUploaded(streamId, nic, delta)
        }
      })
    } else {
      res = await pool.sendFileSlice(
        nic,
        url,
        file.localPath,
        0,
        Math.max(0, file.sizeBytes - 1),
        {
          method,
          headers: {
            'Content-Type': String(cfg['contentType'] ?? file.mimeType),
            ...baseHeaders
          },
          signal: ctx.signal,
          throttle: (b) => ctx.throttleUpload(nic, b),
          onBytesWritten: (delta) => {
            part.bytesUploaded += delta
            ctx.onBytesUploaded(streamId, nic, delta)
          }
        }
      )
    }

    ctx.onStreamUpdate(null, streamId)
    throwIfBadStatus(res)
    part.status = 'completed'
    part.bytesUploaded = file.sizeBytes
    part.bytesByInterface[nic] = file.sizeBytes
    ctx.onProgressChanged()
    await ctx.persistCheckpoint()
    results.push({ file: file.relativePath, status: res.status, body: res.text.slice(0, 1000) })
  })

  return { files: results }
}
