import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext } from '../types'
import { runFilesAcrossNetworks, throwIfBadStatus } from './common'

export const githubReleaseCapability: ProviderCapability = {
  id: 'github-release',
  name: 'GitHub Release Assets',
  singleFileMultiNic: false,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 0,
  minPartSizeBytes: 0,
  alignmentBytes: 1,
  idempotentParts: false,
  description:
    'Uploads binary assets to a GitHub Release via uploads.github.com. Single assets stream over one NIC; multiple release assets upload in parallel across all enabled NICs.'
}

export async function runGitHubReleaseUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const owner = String(cfg['owner'] ?? '').trim()
  const repo = String(cfg['repo'] ?? '').trim()
  const token = String(cfg['token'] ?? process.env['GITHUB_TOKEN'] ?? '').trim()
  let releaseId = cfg['releaseId'] ? String(cfg['releaseId']).trim() : ''
  const tag = cfg['tag'] ? String(cfg['tag']).trim() : ''

  if (!owner || !repo || !token || (!releaseId && !tag)) {
    throw new Error('github-release requires owner, repo, token, and releaseId or tag')
  }

  const metaNic = (): string => {
    const id = ctx.getEnabledNetworks()[0]?.id
    if (!id) throw new Error('No enabled network available')
    return id
  }

  if (!releaseId && tag) {
    const relRes = await pool.send(
      metaNic(),
      `https://api.github.com/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/releases/tags/${encodeURIComponent(tag)}`,
      {
        method: 'GET',
        headers: {
          Authorization: `Bearer ${token}`,
          Accept: 'application/vnd.github+json',
          'User-Agent': 'plexo-upload'
        },
        signal: ctx.signal
      }
    )
    throwIfBadStatus(relRes)
    const rel = relRes.json<{ id?: number }>()
    if (!rel.id) throw new Error(`Release not found for tag ${tag}`)
    releaseId = String(rel.id)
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

  const uploaded: unknown[] = []
  await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex, nic, streamId) => {
    const file = ctx.files[fileIndex]
    const part = ctx.checkpoint.parts[fileIndex]
    if (part.status === 'completed') return

    const assetName =
      ctx.files.length === 1 && typeof cfg['assetName'] === 'string' && cfg['assetName']
        ? String(cfg['assetName'])
        : file.relativePath.replace(/\//g, '_')
    const url = `https://uploads.github.com/repos/${encodeURIComponent(owner)}/${encodeURIComponent(repo)}/releases/${encodeURIComponent(releaseId)}/assets?name=${encodeURIComponent(assetName)}`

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

    const res = await pool.sendFileSlice(
      nic,
      url,
      file.localPath,
      0,
      Math.max(0, file.sizeBytes - 1),
      {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${token}`,
          Accept: 'application/vnd.github+json',
          'Content-Type': String(cfg['contentType'] ?? file.mimeType),
          'User-Agent': 'plexo-upload'
        },
        signal: ctx.signal,
        throttle: (b) => ctx.throttleUpload(nic, b),
        onBytesWritten: (delta) => {
          part.bytesUploaded += delta
          ctx.onBytesUploaded(streamId, nic, delta)
        }
      }
    )
    ctx.onStreamUpdate(null, streamId)
    throwIfBadStatus(res)
    part.status = 'completed'
    part.bytesByInterface[nic] = file.sizeBytes
    ctx.onProgressChanged()
    await ctx.persistCheckpoint()
    uploaded.push(res.json())
  })

  return { releaseId, assets: uploaded }
}
