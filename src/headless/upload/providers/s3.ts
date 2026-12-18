import { createHash } from 'node:crypto'
import { URL } from 'node:url'
import type { RoutedHttpPool } from '../httpClient'
import type { ProviderCapability, UploadContext, UploadPartState } from '../types'
import {
  alignPartSize,
  buildFileParts,
  encodeS3Key,
  extractXmlTag,
  MIB,
  runFilesAcrossNetworks,
  runParallelPartQueue,
  sha256SliceHex,
  signAwsV4,
  throwIfBadStatus
} from './common'

export const s3Capability: ProviderCapability = {
  id: 's3',
  name: 'S3-Compatible Multipart (AWS S3, R2, MinIO, B2, GCS XML)',
  singleFileMultiNic: true,
  multiFileBatchMultiNic: true,
  defaultPartSizeBytes: 8 * MIB,
  minPartSizeBytes: 5 * MIB,
  alignmentBytes: 1,
  idempotentParts: true,
  description:
    'Splits files into >=5 MiB parts and uploads them concurrently across all enabled NICs via S3 Multipart Upload (direct SigV4 or presigned part URLs).'
}

function s3ObjectUrl(cfg: Record<string, unknown>, key: string): string {
  const endpoint = String(cfg['endpoint'] ?? '').trim().replace(/\/+$/, '')
  const bucket = String(cfg['bucket'] ?? '').trim()
  const region = String(cfg['region'] ?? 'us-east-1').trim()
  const forcePathStyle = cfg['forcePathStyle'] === true || Boolean(endpoint)
  const encodedKey = encodeS3Key(key.replace(/^\/+/, ''))

  if (endpoint) {
    if (forcePathStyle) return `${endpoint}/${encodeURIComponent(bucket)}/${encodedKey}`
    const u = new URL(endpoint)
    return `${u.protocol}//${bucket}.${u.host}/${encodedKey}`
  }
  return `https://${bucket}.s3.${region}.amazonaws.com/${encodedKey}`
}

export async function runS3Upload(ctx: UploadContext, pool: RoutedHttpPool): Promise<unknown> {
  const cfg = ctx.request.providerConfig
  const presignedPartUrls = Array.isArray(cfg['partUrls'])
    ? (cfg['partUrls'] as string[])
    : undefined

  // Presigned part URLs mode (single file)
  if (presignedPartUrls && presignedPartUrls.length > 0) {
    if (ctx.files.length !== 1) {
      throw new Error('s3 presigned partUrls mode expects a single file')
    }
    const file = ctx.files[0]
    const partSize = alignPartSize(
      ctx.request.partSizeBytes,
      1,
      1,
      Math.max(1, Math.ceil(file.sizeBytes / presignedPartUrls.length))
    )
    if (ctx.checkpoint.parts.length === 0) {
      ctx.checkpoint.parts = buildFileParts(0, file.sizeBytes, partSize)
    }
    const parts = ctx.checkpoint.parts
    if (parts.length !== presignedPartUrls.length) {
      throw new Error(
        `partUrls count (${presignedPartUrls.length}) does not match planned part count (${parts.length}) for partSize=${partSize}`
      )
    }

    await runParallelPartQueue(ctx, parts, async (part, nic, streamId) => {
      const url = presignedPartUrls[part.partNumber - 1]
      const res = await pool.sendFileSlice(nic, url, file.localPath, part.rangeStart, part.rangeEnd, {
        method: 'PUT',
        headers: ctx.request.headers,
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

    const etags = parts.map((p) => ({ partNumber: p.partNumber, etag: p.etag }))
    if (typeof cfg['completeUrl'] === 'string' && cfg['completeUrl']) {
      const nic = ctx.getEnabledNetworks()[0]?.id
      if (!nic) throw new Error('No enabled network to complete upload')
      const xml =
        '<CompleteMultipartUpload>' +
        parts.map((p) => `<Part><PartNumber>${p.partNumber}</PartNumber><ETag>"${p.etag ?? ''}"</ETag></Part>`).join('') +
        '</CompleteMultipartUpload>'
      const compRes = await pool.send(nic, String(cfg['completeUrl']), {
        method: String(cfg['completeMethod'] ?? 'POST'),
        headers: { 'Content-Type': 'application/xml', ...(ctx.request.headers ?? {}) },
        body: xml,
        signal: ctx.signal
      })
      throwIfBadStatus(compRes)
    }
    return { mode: 'presigned-multipart', parts: etags }
  }

  // Direct SigV4 Multipart mode (single file or directory/batch)
  const accessKeyId = String(cfg['accessKeyId'] ?? process.env['AWS_ACCESS_KEY_ID'] ?? '').trim()
  const secretAccessKey = String(cfg['secretAccessKey'] ?? process.env['AWS_SECRET_ACCESS_KEY'] ?? '').trim()
  const sessionToken = cfg['sessionToken']
    ? String(cfg['sessionToken'])
    : process.env['AWS_SESSION_TOKEN']
  const region = String(cfg['region'] ?? process.env['AWS_REGION'] ?? 'us-east-1').trim()
  const bucket = String(cfg['bucket'] ?? '').trim()
  const baseKey = String(cfg['key'] ?? cfg['prefix'] ?? '').trim()

  if (!accessKeyId || !secretAccessKey || !bucket) {
    throw new Error('s3 requires either partUrls[] OR bucket + accessKeyId + secretAccessKey')
  }

  const partSize = alignPartSize(ctx.request.partSizeBytes, 5 * MIB, 1, 8 * MIB)
  const results: Array<{ key: string; etag?: string; uploadId?: string }> = []

  // For single large file, run parallel parts across all NICs.
  // For multi-file batch, run files across NICs and parallelize each large file's parts.
  const uploadOneS3File = async (fileIndex: number): Promise<void> => {
    const file = ctx.files[fileIndex]
    const key =
      ctx.files.length === 1 && baseKey && !baseKey.endsWith('/')
        ? baseKey
        : `${baseKey ? baseKey.replace(/\/+$/, '') + '/' : ''}${file.relativePath}`
    const objUrl = s3ObjectUrl(cfg, key)
    const metaNic = (): string => {
      const id = ctx.getEnabledNetworks()[0]?.id
      if (!id) throw new Error('No enabled network available')
      return id
    }

    // Files <= partSize can use single PUT directly
    if (file.sizeBytes <= partSize) {
      const nic = ctx.getEnabledNetworks()[fileIndex % ctx.getEnabledNetworks().length].id
      const hash = await sha256SliceHex(file.localPath, 0, file.sizeBytes - 1)
      const headers = signAwsV4({
        method: 'PUT',
        url: objUrl,
        region,
        service: 's3',
        accessKeyId,
        secretAccessKey,
        sessionToken,
        headers: {
          'content-type': String(cfg['contentType'] ?? file.mimeType),
          ...(ctx.request.headers ?? {})
        },
        payloadHash: hash
      })
      const streamId = fileIndex + 1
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
      const res = await pool.sendFileSlice(nic, objUrl, file.localPath, 0, file.sizeBytes - 1, {
        method: 'PUT',
        headers,
        signal: ctx.signal,
        throttle: (b) => ctx.throttleUpload(nic, b),
        onBytesWritten: (delta) => ctx.onBytesUploaded(streamId, nic, delta)
      })
      ctx.onStreamUpdate(null, streamId)
      throwIfBadStatus(res)
      results.push({ key, etag: res.headers['etag']?.replace(/^"|"$/g, '') })
      return
    }

    const stateMap = (ctx.checkpoint.providerState['s3Uploads'] ??= {}) as Record<
      string,
      { uploadId: string }
    >
    let uploadId: string | undefined = stateMap[key]?.uploadId
    if (!uploadId) {
      const initUrl = `${objUrl}?uploads`
      const emptyHash = createHash('sha256').update('').digest('hex')
      const extraInitHeaders: Record<string, string> = {
        'content-type': String(cfg['contentType'] ?? file.mimeType)
      }
      if (cfg['storageClass']) extraInitHeaders['x-amz-storage-class'] = String(cfg['storageClass'])
      if (cfg['acl']) extraInitHeaders['x-amz-acl'] = String(cfg['acl'])
      const initHeaders = signAwsV4({
        method: 'POST',
        url: initUrl,
        region,
        service: 's3',
        accessKeyId,
        secretAccessKey,
        sessionToken,
        headers: extraInitHeaders,
        payloadHash: emptyHash
      })
      const initRes = await pool.send(metaNic(), initUrl, {
        method: 'POST',
        headers: initHeaders,
        body: Buffer.alloc(0),
        signal: ctx.signal
      })
      throwIfBadStatus(initRes)
      uploadId = extractXmlTag(initRes.text, 'UploadId')
      if (!uploadId) throw new Error('S3 CreateMultipartUpload did not return UploadId')
      stateMap[key] = { uploadId }
      await ctx.persistCheckpoint()
    }

    let fileParts: UploadPartState[] = ctx.checkpoint.parts.filter((p) => p.fileIndex === fileIndex)
    if (fileParts.length === 0) {
      fileParts = buildFileParts(fileIndex, file.sizeBytes, partSize, ctx.checkpoint.parts.length)
      ctx.checkpoint.parts.push(...fileParts)
      await ctx.persistCheckpoint()
    }

    await runParallelPartQueue(ctx, fileParts, async (part, nic, streamId) => {
      const partUrl = `${objUrl}?partNumber=${part.partNumber}&uploadId=${encodeURIComponent(uploadId!)}`
      const payloadHash = await sha256SliceHex(file.localPath, part.rangeStart, part.rangeEnd)
      const headers = signAwsV4({
        method: 'PUT',
        url: partUrl,
        region,
        service: 's3',
        accessKeyId,
        secretAccessKey,
        sessionToken,
        payloadHash
      })
      const res = await pool.sendFileSlice(nic, partUrl, file.localPath, part.rangeStart, part.rangeEnd, {
        method: 'PUT',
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

    const completeUrl = `${objUrl}?uploadId=${encodeURIComponent(uploadId)}`
    const completeXml =
      '<CompleteMultipartUpload>' +
      fileParts
        .sort((a, b) => a.partNumber - b.partNumber)
        .map((p) => `<Part><PartNumber>${p.partNumber}</PartNumber><ETag>"${p.etag ?? ''}"</ETag></Part>`)
        .join('') +
      '</CompleteMultipartUpload>'
    const completeHash = createHash('sha256').update(completeXml).digest('hex')
    const completeHeaders = signAwsV4({
      method: 'POST',
      url: completeUrl,
      region,
      service: 's3',
      accessKeyId,
      secretAccessKey,
      sessionToken,
      headers: { 'content-type': 'application/xml' },
      payloadHash: completeHash
    })
    const compRes = await pool.send(metaNic(), completeUrl, {
      method: 'POST',
      headers: completeHeaders,
      body: completeXml,
      signal: ctx.signal
    })
    throwIfBadStatus(compRes)
    results.push({
      key,
      uploadId,
      etag: extractXmlTag(compRes.text, 'ETag')?.replace(/^"|"$/g, '')
    })
  }

  if (ctx.files.length === 1) {
    await uploadOneS3File(0)
  } else {
    await runFilesAcrossNetworks(ctx, ctx.files.map((_, i) => i), async (fileIndex) => {
      await uploadOneS3File(fileIndex)
    })
  }

  return { mode: 'sigv4-multipart', bucket, files: results }
}
