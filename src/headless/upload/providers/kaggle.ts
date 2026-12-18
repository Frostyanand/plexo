import { readFile } from 'node:fs/promises'
import { homedir } from 'node:os'
import { join } from 'node:path'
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

export const kaggleCapability: ProviderCapability = {
  id: 'kaggle',
  name: 'Kaggle Datasets & Models (Blobs API -> GCS Resumable)',
  singleFileMultiNic: false,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 256 * KIB,
  alignmentBytes: 256 * KIB,
  idempotentParts: false,
  description:
    'Uploads via Kaggle /api/v1/blobs/upload -> GCS resumable session (256 KiB-aligned chunks). Single files stream sequentially with NIC failover; dataset/folder batches fan out files concurrently across all NICs.'
}

async function resolveKaggleCreds(cfg: Record<string, unknown>): Promise<{ username: string; key: string }> {
  let username = String(cfg['username'] ?? process.env['KAGGLE_USERNAME'] ?? '').trim()
  let key = String(cfg['key'] ?? process.env['KAGGLE_KEY'] ?? '').trim()
  if (!username || !key) {
    const kaggleJsonPath = String(
      cfg['credentialsPath'] ?? join(homedir(), '.kaggle', 'kaggle.json')
    )
    try {
      const parsed = JSON.parse(await readFile(kaggleJsonPath, 'utf8')) as {
        username?: string
        key?: string
      }
      username ||= parsed.username?.trim() ?? ''
      key ||= parsed.key?.trim() ?? ''
    } catch {
      // Missing kaggle.json
    }
  }
  if (!username || !key) {
    throw new Error(
      'kaggle requires username + key (providerConfig, KAGGLE_USERNAME/KAGGLE_KEY env, or ~/.kaggle/kaggle.json)'
    )
  }
  return { username, key }
}

export async function runKaggleUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const { username, key } = await resolveKaggleCreds(cfg)
  const basicAuth = `Basic ${Buffer.from(`${username}:${key}`, 'utf8').toString('base64')}`
  const apiBase = String(cfg['apiBase'] ?? 'https://www.kaggle.com/api/v1').replace(/\/+$/, '')
  const blobType = String(cfg['blobType'] ?? (cfg['modelSlug'] ? 'model' : 'dataset'))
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

  const sessions = (ctx.checkpoint.providerState['kaggleBlobs'] ??= {}) as Record<
    number,
    { createUrl: string; token: string }
  >
  const tokens: Array<{ file: string; token: string }> = []

  await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex, nic, streamId) => {
    const file = ctx.files[fileIndex]
    const part = ctx.checkpoint.parts[fileIndex]
    if (part.status === 'completed' && sessions[fileIndex]?.token) {
      tokens.push({ file: file.relativePath, token: sessions[fileIndex].token })
      return
    }

    let blob = sessions[fileIndex]
    if (!blob) {
      const startRes = await pool.send(nic, `${apiBase}/blobs/upload`, {
        method: 'POST',
        headers: {
          Authorization: basicAuth,
          'Content-Type': 'application/json'
        },
        body: JSON.stringify({
          type: blobType,
          name: file.relativePath,
          contentLength: file.sizeBytes,
          contentType: file.mimeType,
          lastModifiedEpochSeconds: Math.floor(Date.now() / 1000)
        }),
        signal: ctx.signal
      })
      throwIfBadStatus(startRes)
      const data = startRes.json<{
        token?: string
        createUrl?: string
        create_url?: string
      }>()
      const createUrl = data.createUrl ?? data.create_url
      if (!createUrl || !data.token) {
        throw new Error(`Kaggle /blobs/upload returned incomplete payload: ${startRes.text}`)
      }
      blob = { createUrl, token: data.token }
      sessions[fileIndex] = blob
      await ctx.persistCheckpoint()
    }

    await uploadSequentialResumablePut({
      ctx,
      pool,
      file,
      fileIndex,
      part,
      sessionUrl: blob.createUrl,
      preferredNetworkId: nic,
      streamId,
      chunkSizeBytes
    })

    tokens.push({ file: file.relativePath, token: blob.token })
  })

  const metaNic = ctx.getEnabledNetworks()[0]?.id
  if (!metaNic) throw new Error('No enabled network to finalize Kaggle upload')

  const datasetSlug = cfg['datasetSlug'] ? String(cfg['datasetSlug']).trim() : ''
  const modelSlug = cfg['modelSlug'] ? String(cfg['modelSlug']).trim() : ''
  const ownerSlug = String(cfg['ownerSlug'] ?? username).trim()

  if (datasetSlug) {
    const createNew = cfg['createNew'] === true
    const endpoint = createNew
      ? `${apiBase}/datasets/create/new`
      : `${apiBase}/datasets/create/version/${encodeURIComponent(ownerSlug)}/${encodeURIComponent(datasetSlug)}`
    const body = createNew
      ? {
          title: String(cfg['title'] ?? datasetSlug),
          slug: datasetSlug,
          ownerSlug,
          licenseName: String(cfg['licenseName'] ?? 'CC0-1.0'),
          isPrivate: cfg['isPrivate'] !== false,
          convertToCsv: cfg['convertToCsv'] === true,
          files: tokens.map((t) => ({ token: t.token }))
        }
      : {
          versionNotes: String(cfg['versionNotes'] ?? 'Uploaded via plexo'),
          convertToCsv: cfg['convertToCsv'] === true,
          deleteOldVersions: cfg['deleteOldVersions'] === true,
          files: tokens.map((t) => ({ token: t.token }))
        }

    const finRes = await pool.send(metaNic, endpoint, {
      method: 'POST',
      headers: { Authorization: basicAuth, 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal: ctx.signal
    })
    throwIfBadStatus(finRes)
    return { blobs: tokens, kaggleResult: finRes.json() }
  }

  if (modelSlug) {
    const framework = String(cfg['framework'] ?? 'other')
    const instanceSlug = String(cfg['instanceSlug'] ?? 'default')
    const endpoint = `${apiBase}/models/${encodeURIComponent(ownerSlug)}/${encodeURIComponent(modelSlug)}/instances/${encodeURIComponent(framework)}/${encodeURIComponent(instanceSlug)}/versions/create`
    const finRes = await pool.send(metaNic, endpoint, {
      method: 'POST',
      headers: { Authorization: basicAuth, 'Content-Type': 'application/json' },
      body: JSON.stringify({
        versionNotes: String(cfg['versionNotes'] ?? 'Uploaded via plexo'),
        files: tokens.map((t) => ({ token: t.token }))
      }),
      signal: ctx.signal
    })
    throwIfBadStatus(finRes)
    return { blobs: tokens, kaggleResult: finRes.json() }
  }

  return { blobs: tokens }
}
