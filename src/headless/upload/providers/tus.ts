import { URL } from 'node:url'
import type { RoutedHttpPool } from '../httpClient'
import { HttpUploadError } from '../httpClient'
import type { ProviderCapability, UploadContext } from '../types'
import {
  alignPartSize,
  buildFileParts,
  MIB,
  runFilesAcrossNetworks,
  runParallelPartQueue,
  runWithNetworkFallback,
  throwIfBadStatus
} from './common'

export const tusCapability: ProviderCapability = {
  id: 'tus',
  name: 'tus Resumable Upload (v1.0.0 + Parallel Concatenation)',
  singleFileMultiNic: true,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 1,
  alignmentBytes: 1,
  idempotentParts: true,
  description:
    'Auto-probes server Tus-Extension header: uses parallel Upload-Concat across all NICs when supported, or falls back to resumable PATCH with NIC failover.'
}

function encodeTusMetadata(meta: Record<string, string>): string {
  return Object.entries(meta)
    .map(([k, v]) => `${k} ${Buffer.from(v, 'utf8').toString('base64')}`)
    .join(',')
}

export async function runTusUpload(ctx: UploadContext, pool: RoutedHttpPool): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const endpoint = String(cfg['endpoint'] ?? cfg['url'] ?? '').trim()
  if (!endpoint) throw new Error('tus requires endpoint URL')
  const baseHeaders: Record<string, string> = {
    'Tus-Resumable': '1.0.0',
    ...(ctx.request.headers ?? {}),
    ...((cfg['headers'] as Record<string, string> | undefined) ?? {})
  }

  const metaNic = (): string => {
    const id = ctx.getEnabledNetworks()[0]?.id
    if (!id) throw new Error('No enabled network available')
    return id
  }

  let supportsConcat = cfg['parallelConcat'] === true
  let healthyControlNic: string | undefined
  if (cfg['parallelConcat'] !== false) {
    try {
      const probed = await runWithNetworkFallback(ctx, (nicId) =>
        pool.send(nicId, endpoint, {
          method: 'OPTIONS',
          headers: baseHeaders,
          signal: ctx.signal
        })
      )
      healthyControlNic = probed.networkId
      const ext = probed.result.headers['tus-extension'] ?? ''
      if (/\bconcatenation\b/i.test(ext)) supportsConcat = true
    } catch {
      // Proceed with sequential PATCH fallback
    }
  }

  const partSize = alignPartSize(ctx.request.partSizeBytes, 1, 1, 8 * MIB)
  const results: Array<{ file: string; uploadUrl: string; mode: string }> = []

  const uploadOne = async (fileIndex: number, preferredNic?: string): Promise<void> => {
    const file = ctx.files[fileIndex]
    const nic = preferredNic ?? healthyControlNic ?? metaNic()

    if (supportsConcat && file.sizeBytes > partSize && ctx.getEnabledNetworks().length >= 1) {
      let parts = ctx.checkpoint.parts.filter((p) => p.fileIndex === fileIndex)
      if (parts.length === 0) {
        parts = buildFileParts(fileIndex, file.sizeBytes, partSize, ctx.checkpoint.parts.length)
        ctx.checkpoint.parts.push(...parts)
      }

      await runParallelPartQueue(ctx, parts, async (part, workerNic, streamId) => {
        const len = part.rangeEnd - part.rangeStart + 1
        let partialUrl = part.partialUrl
        if (!partialUrl) {
          const createRes = await pool.send(workerNic, endpoint, {
            method: 'POST',
            headers: {
              ...baseHeaders,
              'Upload-Length': String(len),
              'Upload-Concat': 'partial',
              'Content-Length': '0'
            },
            body: Buffer.alloc(0),
            signal: ctx.signal
          })
          throwIfBadStatus(createRes)
          const loc = createRes.headers['location']
          if (!loc) throw new Error('tus partial creation did not return Location')
          partialUrl = new URL(loc, endpoint).toString()
          part.partialUrl = partialUrl
        }
        const patchRes = await pool.sendFileSlice(
          workerNic,
          partialUrl,
          file.localPath,
          part.rangeStart,
          part.rangeEnd,
          {
            method: 'PATCH',
            headers: {
              ...baseHeaders,
              'Upload-Offset': '0',
              'Content-Type': 'application/offset+octet-stream'
            },
            signal: ctx.signal,
            throttle: (b) => ctx.throttleUpload(workerNic, b),
            onBytesWritten: (delta) => {
              part.bytesUploaded += delta
              ctx.onBytesUploaded(streamId, workerNic, delta)
            }
          }
        )
        throwIfBadStatus(patchRes)
      })

      const finalMeta = encodeTusMetadata({
        filename: file.relativePath,
        filetype: file.mimeType,
        ...((cfg['metadata'] as Record<string, string> | undefined) ?? {})
      })
      const concatList = parts
        .sort((a, b) => a.partNumber - b.partNumber)
        .map((p) => p.partialUrl!)
        .join(' ')
      const { result: finalRes } = await runWithNetworkFallback(
        ctx,
        (nicId) =>
          pool.send(nicId, endpoint, {
            method: 'POST',
            headers: {
              ...baseHeaders,
              'Upload-Concat': `final;${concatList}`,
              'Upload-Metadata': finalMeta,
              'Content-Length': '0'
            },
            body: Buffer.alloc(0),
            signal: ctx.signal
          }),
        healthyControlNic
      )
      throwIfBadStatus(finalRes)
      const finalLoc = finalRes.headers['location']
        ? new URL(finalRes.headers['location'], endpoint).toString()
        : endpoint
      results.push({ file: file.relativePath, uploadUrl: finalLoc, mode: 'parallel-concat' })
      return
    }

    // Sequential resumable PATCH mode
    const metaHeader = encodeTusMetadata({
      filename: file.relativePath,
      filetype: file.mimeType,
      ...((cfg['metadata'] as Record<string, string> | undefined) ?? {})
    })
    const createRes = await pool.send(nic, endpoint, {
      method: 'POST',
      headers: {
        ...baseHeaders,
        'Upload-Length': String(file.sizeBytes),
        'Upload-Metadata': metaHeader,
        'Content-Length': '0'
      },
      body: Buffer.alloc(0),
      signal: ctx.signal
    })
    throwIfBadStatus(createRes)
    const loc = createRes.headers['location']
    if (!loc) throw new Error('tus creation did not return Location header')
    const uploadUrl = new URL(loc, endpoint).toString()

    let offset = 0
    let activeNic = nic
    while (offset < file.sizeBytes) {
      const end = Math.min(offset + partSize, file.sizeBytes) - 1
      const streamId = fileIndex + 1
      try {
        const res = await pool.sendFileSlice(activeNic, uploadUrl, file.localPath, offset, end, {
          method: 'PATCH',
          headers: {
            ...baseHeaders,
            'Upload-Offset': String(offset),
            'Content-Type': 'application/offset+octet-stream'
          },
          signal: ctx.signal,
          throttle: (b) => ctx.throttleUpload(activeNic, b),
          onBytesWritten: (delta) => ctx.onBytesUploaded(streamId, activeNic, delta)
        })
        throwIfBadStatus(res)
        offset = Number(res.headers['upload-offset'] ?? end + 1)
      } catch (err) {
        if (ctx.signal.aborted) throw err
        ctx.noteRetry(activeNic)
        const nextNic = ctx.getEnabledNetworks().find((n) => n.id !== activeNic)?.id ?? activeNic
        activeNic = nextNic
        const headRes = await pool.send(activeNic, uploadUrl, {
          method: 'HEAD',
          headers: baseHeaders,
          signal: ctx.signal
        })
        if (headRes.status < 200 || headRes.status >= 300) {
          throw err instanceof HttpUploadError ? err : new Error(String(err))
        }
        offset = Number(headRes.headers['upload-offset'] ?? offset)
      }
    }
    results.push({ file: file.relativePath, uploadUrl, mode: 'sequential-patch' })
  }

  if (ctx.files.length === 1) {
    await uploadOne(0)
  } else {
    await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), (idx, nic) => uploadOne(idx, nic))
  }
  return { files: results }
}
