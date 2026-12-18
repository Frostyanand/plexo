import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext } from '../types'
import {
  alignPartSize,
  MIB,
  refreshOAuth2Token,
  runFilesAcrossNetworks,
  throwIfBadStatus
} from './common'

export const dropboxCapability: ProviderCapability = {
  id: 'dropbox',
  name: 'Dropbox API v2 (Upload Session)',
  singleFileMultiNic: false,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 1,
  alignmentBytes: 1,
  idempotentParts: false,
  description:
    'Uses Dropbox upload_session/start -> append_v2 -> finish (sequential chunks per file with NIC failover; multi-file batches fan out across all enabled NICs).'
}

export async function runDropboxUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  let accessToken = String(cfg['accessToken'] ?? process.env['DROPBOX_ACCESS_TOKEN'] ?? '').trim()
  const refreshToken = String(cfg['refreshToken'] ?? '').trim()
  const appKey = String(cfg['appKey'] ?? '').trim()
  const appSecret = String(cfg['appSecret'] ?? '').trim()

  const metaNic = (): string => {
    const id = ctx.getEnabledNetworks()[0]?.id
    if (!id) throw new Error('No enabled network available')
    return id
  }

  if (!accessToken && refreshToken && appKey && appSecret) {
    accessToken = await refreshOAuth2Token(
      pool,
      metaNic(),
      'https://api.dropbox.com/oauth2/token',
      {
        grant_type: 'refresh_token',
        refresh_token: refreshToken,
        client_id: appKey,
        client_secret: appSecret
      },
      ctx.signal
    )
  }
  if (!accessToken) {
    throw new Error('dropbox requires accessToken (or refreshToken + appKey + appSecret)')
  }

  const targetPath = String(cfg['targetPath'] ?? '/').trim()
  const mode = String(cfg['mode'] ?? 'add')
  const autorename = cfg['autorename'] !== false
  const chunkSize = Math.min(140 * MIB, alignPartSize(ctx.request.partSizeBytes, 1, 1, 8 * MIB))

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

  const uploaded: unknown[] = []
  await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex, nic, streamId) => {
    const file = ctx.files[fileIndex]
    const part = ctx.checkpoint.parts[fileIndex]
    if (part.status === 'completed') return

    const destPath =
      ctx.files.length === 1 && targetPath !== '/' && !targetPath.endsWith('/')
        ? targetPath.startsWith('/') ? targetPath : `/${targetPath}`
        : `${targetPath.startsWith('/') ? targetPath.replace(/\/+$/, '') : '/' + targetPath.replace(/\/+$/, '')}/${file.relativePath}`

    const startRes = await pool.send(nic, 'https://content.dropboxapi.com/2/files/upload_session/start', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${accessToken}`,
        'Content-Type': 'application/octet-stream',
        'Dropbox-API-Arg': JSON.stringify({ close: false })
      },
      body: Buffer.alloc(0),
      signal: ctx.signal
    })
    throwIfBadStatus(startRes)
    const { session_id } = startRes.json<{ session_id: string }>()

    let offset = 0
    while (offset < file.sizeBytes) {
      const end = Math.min(offset + chunkSize, file.sizeBytes) - 1
      const close = end + 1 >= file.sizeBytes
      ctx.onStreamUpdate({
        id: streamId,
        interfaceId: nic,
        fileIndex,
        partNumber: Math.floor(offset / chunkSize) + 1,
        rangeStart: offset,
        rangeEnd: end,
        bytesUploaded: 0,
        speedBytesPerSec: 0,
        status: 'uploading'
      })
      const appRes = await pool.sendFileSlice(
        nic,
        'https://content.dropboxapi.com/2/files/upload_session/append_v2',
        file.localPath,
        offset,
        end,
        {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${accessToken}`,
            'Content-Type': 'application/octet-stream',
            'Dropbox-API-Arg': JSON.stringify({
              cursor: { session_id, offset },
              close
            })
          },
          signal: ctx.signal,
          throttle: (b) => ctx.throttleUpload(nic, b),
          onBytesWritten: (delta) => ctx.onBytesUploaded(streamId, nic, delta)
        }
      )
      throwIfBadStatus(appRes)
      offset = end + 1
      part.bytesUploaded = offset
      ctx.onProgressChanged()
    }

    const finRes = await pool.send(nic, 'https://content.dropboxapi.com/2/files/upload_session/finish', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${accessToken}`,
        'Content-Type': 'application/octet-stream',
        'Dropbox-API-Arg': JSON.stringify({
          cursor: { session_id, offset: file.sizeBytes },
          commit: { path: destPath, mode, autorename }
        })
      },
      body: Buffer.alloc(0),
      signal: ctx.signal
    })
    throwIfBadStatus(finRes)
    part.status = 'completed'
    ctx.onStreamUpdate(null, streamId)
    ctx.onProgressChanged()
    await ctx.persistCheckpoint()
    uploaded.push(finRes.json())
  })

  return { files: uploaded }
}
