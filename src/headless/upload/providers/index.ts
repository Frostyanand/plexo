import type { RoutedHttpPool } from '../httpClient'
import type {
  ProviderCapability,
  UploadContext,
  UploadMultiNicMode,
  UploadProbeResult,
  UploadProviderId
} from '../types'
import { azureBlobCapability, runAzureBlobUpload } from './azureBlob'
import { chunkedPutCapability, runChunkedPutUpload } from './chunkedPut'
import { alignPartSize, collectUploadFiles } from './common'
import { dropboxCapability, runDropboxUpload } from './dropbox'
import { gcsResumableCapability, runGcsResumableUpload } from './gcsResumable'
import { gdriveCapability, runGDriveUpload } from './gdrive'
import { githubReleaseCapability, runGitHubReleaseUpload } from './githubRelease'
import { huggingfaceCapability, runHuggingFaceUpload } from './huggingface'
import { kaggleCapability, runKaggleUpload } from './kaggle'
import { onedriveCapability, runOneDriveUpload } from './onedrive'
import { runS3Upload, s3Capability } from './s3'
import { runSingleStreamUpload, singleStreamCapability } from './singleStream'
import { runTusUpload, tusCapability } from './tus'

export interface ProviderEntry {
  capability: ProviderCapability
  run: (ctx: UploadContext, pool: RoutedHttpPool) => Promise<unknown>
}

export const UPLOAD_PROVIDERS: Record<UploadProviderId, ProviderEntry> = {
  s3: { capability: s3Capability, run: runS3Upload },
  huggingface: { capability: huggingfaceCapability, run: runHuggingFaceUpload },
  'azure-blob': { capability: azureBlobCapability, run: runAzureBlobUpload },
  tus: { capability: tusCapability, run: runTusUpload },
  'chunked-put': { capability: chunkedPutCapability, run: runChunkedPutUpload },
  kaggle: { capability: kaggleCapability, run: runKaggleUpload },
  gdrive: { capability: gdriveCapability, run: runGDriveUpload },
  'gcs-resumable': { capability: gcsResumableCapability, run: runGcsResumableUpload },
  dropbox: { capability: dropboxCapability, run: runDropboxUpload },
  onedrive: { capability: onedriveCapability, run: runOneDriveUpload },
  'github-release': { capability: githubReleaseCapability, run: runGitHubReleaseUpload },
  'single-stream': { capability: singleStreamCapability, run: runSingleStreamUpload }
}

export function listUploadProviders(): ProviderCapability[] {
  return Object.values(UPLOAD_PROVIDERS).map((p) => p.capability)
}

export function evaluateMultiNicForUpload(
  provider: UploadProviderId,
  fileCount: number
): {
  mode: UploadMultiNicMode
  supported: boolean
  explanation: string
} {
  const cap = UPLOAD_PROVIDERS[provider]?.capability
  if (!cap) throw new Error(`Unknown upload provider: ${provider}`)

  if (cap.singleFileMultiNic) {
    return {
      mode: 'single-file-parallel',
      supported: true,
      explanation: `${cap.name} supports parallel chunk/part uploads across all enabled NICs even for a single file.`
    }
  }

  if (fileCount > 1 && cap.multiFileBatchMultiNic) {
    return {
      mode: 'multi-file-batch',
      supported: true,
      explanation: `${cap.name} requires sequential chunks per file, so this ${fileCount}-file batch distributes separate files concurrently across all enabled NICs.`
    }
  }

  return {
    mode: 'single-nic-failover',
    supported: false,
    explanation: `${cap.name} does not allow out-of-order parallel chunks on a single file. Plexo uses one NIC at a time with automatic NIC failover/resume; multi-NIC speed aggregation applies when uploading multiple files/datasets.`
  }
}

export async function probeUpload(
  sourcePath: string,
  provider: UploadProviderId,
  explicitFiles?: string[],
  requestedPartSizeBytes?: number
): Promise<UploadProbeResult> {
  const entry = UPLOAD_PROVIDERS[provider]
  if (!entry) throw new Error(`Unknown upload provider: ${provider}`)
  const { isDirectory, files } = await collectUploadFiles(sourcePath, explicitFiles)
  const totalBytes = files.reduce((sum, f) => sum + f.sizeBytes, 0)
  const multi = evaluateMultiNicForUpload(provider, files.length)
  const cap = entry.capability
  const recommendedPartSizeBytes =
    cap.defaultPartSizeBytes > 0
      ? alignPartSize(
          requestedPartSizeBytes,
          cap.minPartSizeBytes,
          cap.alignmentBytes,
          cap.defaultPartSizeBytes
        )
      : 0

  return {
    sourcePath,
    isDirectory,
    files,
    totalBytes,
    provider,
    multiNicMode: multi.mode,
    multiNicSupported: multi.supported,
    explanation: multi.explanation,
    recommendedPartSizeBytes,
    ...(cap.minPartSizeBytes > 0 && { minPartSizeBytes: cap.minPartSizeBytes }),
    ...(cap.alignmentBytes > 1 && { alignmentBytes: cap.alignmentBytes })
  }
}
