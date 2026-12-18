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

export const onedriveCapability: ProviderCapability = {
  id: 'onedrive',
  name: 'Microsoft OneDrive / SharePoint (Graph Upload Session)',
  singleFileMultiNic: false,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 10 * MIB,
  minPartSizeBytes: 320 * KIB,
  alignmentBytes: 320 * KIB,
  idempotentParts: false,
  description:
    'Uses MS Graph createUploadSession (320 KiB-aligned sequential chunks with NIC failover). Multi-file folder uploads fan out files concurrently across all enabled NICs.'
}

export async function runOneDriveUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const accessToken = String(cfg['accessToken'] ?? process.env['ONEDRIVE_ACCESS_TOKEN'] ?? '').trim()
  if (!accessToken) throw new Error('onedrive requires accessToken')

  const drivePrefix = String(cfg['drivePath'] ?? 'https://graph.microsoft.com/v1.0/me/drive').replace(/\/+$/, '')
  const baseItemPath = String(cfg['itemPath'] ?? '').replace(/^\/+|\/+$/g, '')
  const conflictBehavior = String(cfg['conflictBehavior'] ?? 'rename')
  const chunkSizeBytes = alignPartSize(ctx.request.partSizeBytes, 320 * KIB, 320 * KIB, 10 * MIB)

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

  const sessions = (ctx.checkpoint.providerState['onedriveSessions'] ??= {}) as Record<
    number,
    string
  >
  const results: unknown[] = []

  await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex, nic, streamId) => {
    const file = ctx.files[fileIndex]
    const part = ctx.checkpoint.parts[fileIndex]
    if (part.status === 'completed') return

    let uploadUrl = sessions[fileIndex]
    if (!uploadUrl) {
      const itemPath =
        ctx.files.length === 1 && baseItemPath
          ? baseItemPath
          : baseItemPath
            ? `${baseItemPath}/${file.relativePath}`
            : file.relativePath
      const encoded = itemPath.split('/').map(encodeURIComponent).join('/')
      const initRes = await pool.send(nic, `${drivePrefix}/root:/${encoded}:/createUploadSession`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${accessToken}`,
          'Content-Type': 'application/json'
        },
        body: JSON.stringify({
          item: { '@microsoft.graph.conflictBehavior': conflictBehavior }
        }),
        signal: ctx.signal
      })
      throwIfBadStatus(initRes)
      const data = initRes.json<{ uploadUrl?: string }>()
      if (!data.uploadUrl) throw new Error('OneDrive createUploadSession returned no uploadUrl')
      uploadUrl = data.uploadUrl
      sessions[fileIndex] = uploadUrl
      await ctx.persistCheckpoint()
    }

    const finRes = await uploadSequentialResumablePut({
      ctx,
      pool,
      file,
      fileIndex,
      part,
      sessionUrl: uploadUrl,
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
