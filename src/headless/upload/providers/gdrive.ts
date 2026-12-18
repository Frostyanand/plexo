import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext } from '../types'
import {
  alignPartSize,
  KIB,
  MIB,
  refreshOAuth2Token,
  runFilesAcrossNetworks,
  throwIfBadStatus,
  uploadSequentialResumablePut
} from './common'

export const gdriveCapability: ProviderCapability = {
  id: 'gdrive',
  name: 'Google Drive API v3 (Resumable Upload)',
  singleFileMultiNic: false,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 256 * KIB,
  alignmentBytes: 256 * KIB,
  idempotentParts: false,
  description:
    'Uses Google Drive v3 resumable sessions (256 KiB-aligned sequential chunks with 308 resume & NIC failover). Uploading a folder/batch fans out files across all enabled NICs concurrently.'
}

export async function runGDriveUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  let accessToken = String(cfg['accessToken'] ?? process.env['GDRIVE_ACCESS_TOKEN'] ?? '').trim()
  const refreshToken = String(cfg['refreshToken'] ?? '').trim()
  const clientId = String(cfg['clientId'] ?? '').trim()
  const clientSecret = String(cfg['clientSecret'] ?? '').trim()

  const metaNic = (): string => {
    const id = ctx.getEnabledNetworks()[0]?.id
    if (!id) throw new Error('No enabled network available')
    return id
  }

  if (!accessToken && refreshToken && clientId && clientSecret) {
    accessToken = await refreshOAuth2Token(
      pool,
      metaNic(),
      'https://oauth2.googleapis.com/token',
      {
        client_id: clientId,
        client_secret: clientSecret,
        refresh_token: refreshToken,
        grant_type: 'refresh_token'
      },
      ctx.signal
    )
  }
  if (!accessToken) {
    throw new Error('gdrive requires accessToken (or refreshToken + clientId + clientSecret)')
  }

  const folderId = cfg['folderId'] ? String(cfg['folderId']).trim() : undefined
  const supportsAllDrives = cfg['supportsAllDrives'] !== false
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

  const sessions = (ctx.checkpoint.providerState['gdriveSessions'] ??= {}) as Record<
    number,
    string
  >
  const uploadedFiles: unknown[] = []

  await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex, nic, streamId) => {
    const file = ctx.files[fileIndex]
    const part = ctx.checkpoint.parts[fileIndex]
    if (part.status === 'completed') return

    let sessionUrl = sessions[fileIndex]
    if (!sessionUrl) {
      const targetName =
        ctx.files.length === 1 && typeof cfg['fileName'] === 'string' && cfg['fileName']
          ? String(cfg['fileName'])
          : file.relativePath
      const mimeType =
        ctx.files.length === 1 && typeof cfg['mimeType'] === 'string' && cfg['mimeType']
          ? String(cfg['mimeType'])
          : file.mimeType

      const initUrl = `https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=${supportsAllDrives}&fields=id,name,size,webViewLink`
      const initRes = await pool.send(nic, initUrl, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${accessToken}`,
          'Content-Type': 'application/json; charset=UTF-8',
          'X-Upload-Content-Type': mimeType,
          'X-Upload-Content-Length': String(file.sizeBytes)
        },
        body: JSON.stringify({
          name: targetName,
          ...(folderId ? { parents: [folderId] } : {})
        }),
        signal: ctx.signal
      })
      throwIfBadStatus(initRes)
      const loc = initRes.headers['location']
      if (!loc) throw new Error('Google Drive did not return resumable Location header')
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
      uploadedFiles.push(finRes.json())
    } catch {
      uploadedFiles.push({ file: file.relativePath, status: finRes.status })
    }
  })

  return { files: uploadedFiles }
}
