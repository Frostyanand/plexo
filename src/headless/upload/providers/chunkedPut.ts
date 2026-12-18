import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext } from '../types'
import {
  alignPartSize,
  buildFileParts,
  MIB,
  runFilesAcrossNetworks,
  runParallelPartQueue,
  throwIfBadStatus
} from './common'

export const chunkedPutCapability: ProviderCapability = {
  id: 'chunked-put',
  name: 'Generic Chunked HTTP (Content-Range / Part URL Template)',
  singleFileMultiNic: true,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 1,
  alignmentBytes: 1,
  idempotentParts: true,
  description:
    'Uploads byte-range slices concurrently across all enabled NICs via PUT/POST/PATCH with Content-Range or templated part URLs, plus an optional finalize webhook.'
}

function interpolateTemplate(
  template: string,
  vars: Record<string, string | number>
): string {
  let out = template
  for (const [k, v] of Object.entries(vars)) {
    out = out.replaceAll(`{${k}}`, encodeURIComponent(String(v)))
  }
  return out
}

export async function runChunkedPutUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const baseUrl = String(cfg['url'] ?? '').trim()
  const partUrlTemplate = String(cfg['partUrlTemplate'] ?? baseUrl).trim()
  const method = String(cfg['method'] ?? 'PUT').toUpperCase()
  const sendContentRange = cfg['sendContentRange'] !== false
  if (!partUrlTemplate) {
    throw new Error('chunked-put requires url or partUrlTemplate')
  }

  const partSize = alignPartSize(ctx.request.partSizeBytes, 1, 1, 8 * MIB)
  const extraHeaders = {
    ...(ctx.request.headers ?? {}),
    ...((cfg['headers'] as Record<string, string> | undefined) ?? {})
  }
  const uploaded: Array<{ file: string; parts: number; finalizeResponse?: unknown }> = []

  const uploadOne = async (fileIndex: number): Promise<void> => {
    const file = ctx.files[fileIndex]
    let parts = ctx.checkpoint.parts.filter((p) => p.fileIndex === fileIndex)
    if (parts.length === 0) {
      parts = buildFileParts(fileIndex, file.sizeBytes, partSize, ctx.checkpoint.parts.length)
      ctx.checkpoint.parts.push(...parts)
    }

    await runParallelPartQueue(ctx, parts, async (part, nic, streamId) => {
      const targetUrl = interpolateTemplate(partUrlTemplate, {
        partNumber: part.partNumber,
        partIndex: part.partNumber - 1,
        start: part.rangeStart,
        end: part.rangeEnd,
        total: file.sizeBytes,
        fileName: file.relativePath
      })
      const headers: Record<string, string> = {
        ...extraHeaders,
        'X-Part-Number': String(part.partNumber),
        'X-Total-Parts': String(parts.length),
        'X-File-Name': file.relativePath
      }
      if (sendContentRange && file.sizeBytes > 0) {
        headers['Content-Range'] = `bytes ${part.rangeStart}-${part.rangeEnd}/${file.sizeBytes}`
      }
      const res = await pool.sendFileSlice(nic, targetUrl, file.localPath, part.rangeStart, part.rangeEnd, {
        method,
        headers,
        signal: ctx.signal,
        throttle: (b) => ctx.throttleUpload(nic, b),
        onBytesWritten: (delta) => {
          part.bytesUploaded += delta
          ctx.onBytesUploaded(streamId, nic, delta)
        }
      })
      throwIfBadStatus(res)
      part.etag = res.headers['etag']?.replace(/^"|"$/g, '')
    })

    let finalizeResponse: unknown
    if (typeof cfg['finalizeUrl'] === 'string' && cfg['finalizeUrl']) {
      const nic = ctx.getEnabledNetworks()[0]?.id
      if (!nic) throw new Error('No enabled network to finalize chunked upload')
      const fUrl = interpolateTemplate(String(cfg['finalizeUrl']), {
        fileName: file.relativePath,
        total: file.sizeBytes,
        parts: parts.length
      })
      const fBody = cfg['finalizeBody']
        ? JSON.stringify(cfg['finalizeBody'])
        : JSON.stringify({
            fileName: file.relativePath,
            totalBytes: file.sizeBytes,
            parts: parts.map((p) => ({
              partNumber: p.partNumber,
              rangeStart: p.rangeStart,
              rangeEnd: p.rangeEnd,
              etag: p.etag
            }))
          })
      const fRes = await pool.send(nic, fUrl, {
        method: String(cfg['finalizeMethod'] ?? 'POST'),
        headers: { 'Content-Type': 'application/json', ...extraHeaders },
        body: fBody,
        signal: ctx.signal
      })
      throwIfBadStatus(fRes)
      try {
        finalizeResponse = fRes.json()
      } catch {
        finalizeResponse = fRes.text
      }
    }

    uploaded.push({ file: file.relativePath, parts: parts.length, finalizeResponse })
  }

  if (ctx.files.length === 1) {
    await uploadOne(0)
  } else {
    await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), uploadOne)
  }
  return { files: uploaded }
}
