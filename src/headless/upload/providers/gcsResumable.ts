import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext } from '../types'
import {
  alignPartSize,
  KIB,
  MIB,
  runFilesAcrossNetworks,
  throwIfBadStatus,
  uploadSequentialResumablePut
} from './common'

export const gcsResumableCapability: ProviderCapability = {
  id: 'gcs-resumable',
  name: 'Google Cloud Storage (JSON Resumable)',
  singleFileMultiNic: false,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 256 * KIB,
  alignmentBytes: 256 * KIB,
  idempotentParts: false,
  description:
    'GCS JSON resumable upload (sequential 256 KiB chunks with 308 resume & NIC failover; multi-file batches fan out across NICs). For single-file parallel GCS uploads, use provider "s3" with GCS HMAC keys.'
}

export async function runGcsResumableUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const directSessionUrl = cfg['sessionUrl'] ? String(cfg['sessionUrl']).trim() : ''
  const bucket = String(cfg['bucket'] ?? '').trim()
  const prefix = String(cfg['objectName'] ?? cfg['prefix'] ?? '').trim()
  const accessToken = String(cfg['accessToken'] ?? '').trim()

  if (!directSessionUrl && (!bucket || !accessToken)) {
    throw new Error('gcs-resumable requires sessionUrl OR bucket + accessToken')
  }

  const chunkSizeBytes = alignPartSize(ctx.request.partSizeBytes, 256 * KIB, 256 * KIB, 8 * MIB)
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

  const sessions = (ctx.checkpoint.providerState['gcsSessions'] ??= {}) as Record<number, string>
  const results: unknown[] = []

  await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex, nic, streamId) => {
    const file = ctx.files[fileIndex]
    const part = ctx.checkpoint.parts[fileIndex]
    if (part.status === 'completed') return

    let sessionUrl = sessions[fileIndex] ?? (directSessionUrl && ctx.files.length === 1 ? directSessionUrl : '')
    if (!sessionUrl) {
      const objectName =
        ctx.files.length === 1 && prefix && !prefix.endsWith('/')
          ? prefix
          : `${prefix ? prefix.replace(/\/+$/, '') + '/' : ''}${file.relativePath}`
      const initUrl = `https://storage.googleapis.com/upload/storage/v1/b/${encodeURIComponent(bucket)}/o?uploadType=resumable&name=${encodeURIComponent(objectName)}`
      const initRes = await pool.send(nic, initUrl, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${accessToken}`,
          'Content-Type': 'application/json; charset=UTF-8',
          'X-Upload-Content-Type': String(cfg['mimeType'] ?? file.mimeType),
          'X-Upload-Content-Length': String(file.sizeBytes)
        },
        body: JSON.stringify({ contentType: String(cfg['mimeType'] ?? file.mimeType) }),
        signal: ctx.signal
      })
      throwIfBadStatus(initRes)
      const loc = initRes.headers['location']
      if (!loc) throw new Error('GCS resumable init did not return Location')
      sessionUrl = loc
      sessions[fileIndex] = sessionUrl
      await ctx.persistCheckpoint()
    }

    const finRes = await uploadSequentialResumablePut({
      ctx,
      pool,
      file,
      fileIndex,
      part,
      sessionUrl,
      preferredNetworkId: nic,
      streamId,
      chunkSizeBytes
    })
    try {
      results.push(finRes.json())
    } catch {
      results.push({ file: file.relativePath, status: finRes.status })
    }
  })

  return { files: results }
}
