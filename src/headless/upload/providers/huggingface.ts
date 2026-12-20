import { open, readFile } from 'node:fs/promises'
import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext, UploadPartState } from '../types'
import {
  alignPartSize,
  buildFileParts,
  MIB,
  runParallelPartQueue,
  sha256FileHex,
  throwIfBadStatus
} from './common'

async function readFirst512Bytes(localPath: string): Promise<Buffer> {
  const fh = await open(localPath, 'r')
  try {
    const buf = Buffer.alloc(512)
    const { bytesRead } = await fh.read(buf, 0, 512, 0)
    return buf.subarray(0, bytesRead)
  } finally {
    await fh.close()
  }
}

export const huggingfaceCapability: ProviderCapability = {
  id: 'huggingface',
  name: 'Hugging Face Hub (LFS Multipart + Commit API)',
  singleFileMultiNic: true,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 16 * MIB,
  minPartSizeBytes: 5 * MIB,
  alignmentBytes: 1,
  idempotentParts: true,
  description:
    'Uploads large model/dataset files to Hugging Face Hub using LFS presigned S3 multipart parts distributed concurrently across all enabled NICs.'
}

interface LfsAction {
  href: string
  header?: Record<string, string>
}

interface LfsBatchObject {
  oid: string
  size: number
  actions?: {
    upload?: LfsAction & {
      header?: Record<string, string> & { chunk_size?: string }
    }
    verify?: LfsAction
  }
}

export async function runHuggingFaceUpload(
  ctx: UploadContext,
  pool: RoutedHttpPool
): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const endpoint = String(cfg['endpoint'] ?? 'https://huggingface.co').replace(/\/+$/, '')
  const repoId = String(cfg['repoId'] ?? '').trim()
  const repoType = String(cfg['repoType'] ?? 'model').trim()
  const revision = encodeURIComponent(String(cfg['revision'] ?? 'main'))
  const basePathInRepo = String(cfg['pathInRepo'] ?? '').replace(/^\/+|\/+$/g, '')
  const token = String(cfg['token'] ?? process.env['HF_TOKEN'] ?? '').trim()
  const commitMessage = String(cfg['commitMessage'] ?? `Upload via plexo`)

  if (!repoId || !token) {
    throw new Error('huggingface requires repoId and token (or HF_TOKEN env)')
  }

  const repoPrefix = repoType === 'model' ? repoId : `${repoType}s/${repoId}`
  const apiBase = `${endpoint}/api/${repoType}s/${repoId}`
  const metaNic = (): string => {
    const id = ctx.getEnabledNetworks()[0]?.id
    if (!id) throw new Error('No enabled network available')
    return id
  }
  const authHeaders = { Authorization: `Bearer ${token}` }

  // 1. Preupload to determine LFS vs regular commit files
  const preFiles = await Promise.all(
    ctx.files.map(async (f) => {
      const pathInRepo =
        ctx.files.length === 1 && basePathInRepo
          ? basePathInRepo
          : basePathInRepo
            ? `${basePathInRepo}/${f.relativePath}`
            : f.relativePath
      const sampleBuf =
        f.sizeBytes > 0
          ? await readFirst512Bytes(f.localPath).catch(() => Buffer.alloc(0))
          : Buffer.alloc(0)
      return {
        path: pathInRepo,
        size: f.sizeBytes,
        sample: sampleBuf.toString('base64')
      }
    })
  )

  const preRes = await pool.send(metaNic(), `${apiBase}/preupload/${revision}`, {
    method: 'POST',
    headers: { ...authHeaders, 'Content-Type': 'application/json' },
    body: JSON.stringify({ files: preFiles }),
    signal: ctx.signal
  })
  throwIfBadStatus(preRes)
  const preJson = preRes.json<{ files: Array<{ path: string; uploadMode: 'lfs' | 'regular'; shouldIgnore?: boolean }> }>()

  const lfsItems: Array<{ fileIndex: number; path: string; oid: string; size: number }> = []
  const regularItems: Array<{ fileIndex: number; path: string }> = []

  for (let i = 0; i < ctx.files.length; i++) {
    const info = preJson.files[i]
    if (!info || info.shouldIgnore) continue
    if (info.uploadMode === 'lfs') {
      const oid = await sha256FileHex(ctx.files[i].localPath)
      lfsItems.push({ fileIndex: i, path: info.path, oid, size: ctx.files[i].sizeBytes })
    } else {
      regularItems.push({ fileIndex: i, path: info.path })
    }
  }

  // 2. Request LFS batch upload actions
  if (lfsItems.length > 0) {
    const batchRes = await pool.send(metaNic(), `${endpoint}/${repoPrefix}.git/info/lfs/objects/batch`, {
      method: 'POST',
      headers: {
        ...authHeaders,
        Accept: 'application/vnd.git-lfs+json',
        'Content-Type': 'application/vnd.git-lfs+json'
      },
      body: JSON.stringify({
        operation: 'upload',
        transfers: ['multipart', 'basic'],
        objects: lfsItems.map((o) => ({ oid: o.oid, size: o.size })),
        hash_algo: 'sha256'
      }),
      signal: ctx.signal
    })
    throwIfBadStatus(batchRes)
    const batchJson = batchRes.json<{ transfer?: string; objects: LfsBatchObject[] }>()

    for (let idx = 0; idx < batchJson.objects.length; idx++) {
      const obj = batchJson.objects[idx]
      const item = lfsItems[idx]
      const file = ctx.files[item.fileIndex]
      const uploadAction = obj.actions?.upload
      if (!uploadAction) continue // already present on HF Hub

      const headersMap = uploadAction.header ?? {}
      const partKeys = Object.keys(headersMap)
        .filter((k) => /^\d+$/.test(k))
        .sort((a, b) => Number(a) - Number(b))

      if (partKeys.length > 0) {
        const chunkSize = Number(headersMap['chunk_size']) || alignPartSize(ctx.request.partSizeBytes, 5 * MIB, 1, 16 * MIB)
        let parts: UploadPartState[] = ctx.checkpoint.parts.filter((p) => p.fileIndex === item.fileIndex)
        if (parts.length === 0) {
          parts = buildFileParts(item.fileIndex, file.sizeBytes, chunkSize, ctx.checkpoint.parts.length)
          ctx.checkpoint.parts.push(...parts)
        }
        await runParallelPartQueue(ctx, parts, async (part, nic, streamId) => {
          const partUrl = headersMap[String(part.partNumber)]
          if (!partUrl) throw new Error(`Missing HF multipart URL for part ${part.partNumber}`)
          const res = await pool.sendFileSlice(nic, partUrl, file.localPath, part.rangeStart, part.rangeEnd, {
            method: 'PUT',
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

        // Complete multipart upload with HF
        const compRes = await pool.send(metaNic(), uploadAction.href, {
          method: 'POST',
          headers: {
            Accept: 'application/vnd.git-lfs+json',
            'Content-Type': 'application/vnd.git-lfs+json'
          },
          body: JSON.stringify({
            oid: item.oid,
            parts: parts
              .sort((a, b) => a.partNumber - b.partNumber)
              .map((p) => ({ partNumber: p.partNumber, etag: p.etag ?? '' }))
          }),
          signal: ctx.signal
        })
        throwIfBadStatus(compRes)
      } else {
        // Basic single PUT LFS upload
        const nic = metaNic()
        const streamId = item.fileIndex + 1
        const res = await pool.sendFileSlice(
          nic,
          uploadAction.href,
          file.localPath,
          0,
          Math.max(0, file.sizeBytes - 1),
          {
            method: 'PUT',
            headers: uploadAction.header,
            signal: ctx.signal,
            throttle: (b) => ctx.throttleUpload(nic, b),
            onBytesWritten: (delta) => ctx.onBytesUploaded(streamId, nic, delta)
          }
        )
        throwIfBadStatus(res)
      }

      if (obj.actions?.verify) {
        const verRes = await pool.send(metaNic(), obj.actions.verify.href, {
          method: 'POST',
          headers: {
            ...(obj.actions.verify.header ?? {}),
            'Content-Type': 'application/vnd.git-lfs+json'
          },
          body: JSON.stringify({ oid: item.oid, size: item.size }),
          signal: ctx.signal
        })
        throwIfBadStatus(verRes)
      }
    }
  }

  // 3. Commit all files (ndjson format)
  const ndjsonLines: string[] = [
    JSON.stringify({ key: 'header', value: { summary: commitMessage } })
  ]
  for (const item of lfsItems) {
    ndjsonLines.push(
      JSON.stringify({
        key: 'lfsFile',
        value: { path: item.path, algo: 'sha256', oid: item.oid, size: item.size }
      })
    )
  }
  for (const item of regularItems) {
    const content = await readFile(ctx.files[item.fileIndex].localPath)
    ndjsonLines.push(
      JSON.stringify({
        key: 'file',
        value: { content: content.toString('base64'), path: item.path, encoding: 'base64' }
      })
    )
  }

  const commitRes = await pool.send(metaNic(), `${apiBase}/commit/${revision}`, {
    method: 'POST',
    headers: { ...authHeaders, 'Content-Type': 'application/x-ndjson' },
    body: ndjsonLines.join('\n') + '\n',
    signal: ctx.signal
  })
  throwIfBadStatus(commitRes)

  return commitRes.json()
}
