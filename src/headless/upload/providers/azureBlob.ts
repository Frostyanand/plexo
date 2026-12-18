import { URL } from 'node:url'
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

export const azureBlobCapability: ProviderCapability = {
  id: 'azure-blob',
  name: 'Azure Blob Storage (Put Block + Put Block List)',
  singleFileMultiNic: true,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 1,
  alignmentBytes: 1,
  idempotentParts: true,
  description:
    'Splits files into blocks and uploads them in parallel across all enabled NICs via Azure Put Block + Put Block List.'
}

function appendQuery(baseUrl: string, extra: Record<string, string>): string {
  const u = new URL(baseUrl)
  for (const [k, v] of Object.entries(extra)) u.searchParams.set(k, v)
  return u.toString()
}

function blockIdFor(partNumber: number): string {
  return Buffer.from(String(partNumber).padStart(8, '0'), 'utf8').toString('base64')
}

export async function runAzureBlobUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const sasUrl = cfg['sasUrl'] ? String(cfg['sasUrl']).trim() : ''
  const accountName = String(cfg['accountName'] ?? '').trim()
  const container = String(cfg['container'] ?? '').trim()
  const blobPrefix = String(cfg['blobName'] ?? cfg['prefix'] ?? '').trim()
  const sasToken = String(cfg['sasToken'] ?? '').replace(/^\?/, '').trim()

  if (!sasUrl && (!accountName || !container || !sasToken)) {
    throw new Error('azure-blob requires sasUrl OR accountName + container + sasToken')
  }

  const blobUrlFor = (relPath: string): string => {
    if (sasUrl && ctx.files.length === 1) return sasUrl
    const name =
      ctx.files.length === 1 && blobPrefix && !blobPrefix.endsWith('/')
        ? blobPrefix
        : `${blobPrefix ? blobPrefix.replace(/\/+$/, '') + '/' : ''}${relPath}`
    const encoded = name.split('/').map(encodeURIComponent).join('/')
    return `https://${accountName}.blob.core.windows.net/${encodeURIComponent(container)}/${encoded}?${sasToken}`
  }

  const partSize = alignPartSize(ctx.request.partSizeBytes, 1, 1, 8 * MIB)
  const uploaded: Array<{ blobUrl: string; blocks: number }> = []

  const uploadOne = async (fileIndex: number): Promise<void> => {
    const file = ctx.files[fileIndex]
    const blobUrl = blobUrlFor(file.relativePath)
    let parts = ctx.checkpoint.parts.filter((p) => p.fileIndex === fileIndex)
    if (parts.length === 0) {
      parts = buildFileParts(fileIndex, file.sizeBytes, partSize, ctx.checkpoint.parts.length)
      for (const p of parts) p.blockId = blockIdFor(p.partNumber)
      ctx.checkpoint.parts.push(...parts)
    }

    await runParallelPartQueue(ctx, parts, async (part, nic, streamId) => {
      const blockId = part.blockId ?? blockIdFor(part.partNumber)
      part.blockId = blockId
      const url = appendQuery(blobUrl, { comp: 'block', blockid: blockId })
      const res = await pool.sendFileSlice(nic, url, file.localPath, part.rangeStart, part.rangeEnd, {
        method: 'PUT',
        headers: {
          'x-ms-blob-type': 'BlockBlob',
          ...(ctx.request.headers ?? {})
        },
        signal: ctx.signal,
        throttle: (b) => ctx.throttleUpload(nic, b),
        onBytesWritten: (delta) => {
          part.bytesUploaded += delta
          ctx.onBytesUploaded(streamId, nic, delta)
        }
      })
      throwIfBadStatus(res)
    })

    const nic = ctx.getEnabledNetworks()[0]?.id
    if (!nic) throw new Error('No enabled network to commit block list')
    const xml =
      '<?xml version="1.0" encoding="utf-8"?><BlockList>' +
      parts
        .sort((a, b) => a.partNumber - b.partNumber)
        .map((p) => `<Latest>${p.blockId}</Latest>`)
        .join('') +
      '</BlockList>'
    const commitRes = await pool.send(nic, appendQuery(blobUrl, { comp: 'blocklist' }), {
      method: 'PUT',
      headers: {
        'Content-Type': 'application/xml',
        'x-ms-blob-content-type': file.mimeType,
        ...(ctx.request.headers ?? {})
      },
      body: xml,
      signal: ctx.signal
    })
    throwIfBadStatus(commitRes)
    uploaded.push({ blobUrl: blobUrl.split('?')[0], blocks: parts.length })
  }

  if (ctx.files.length === 1) {
    await uploadOne(0)
  } else {
    await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), uploadOne)
  }
  return { files: uploaded }
}
