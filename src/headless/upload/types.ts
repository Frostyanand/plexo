import type { NetworkInterfaceInfo, NetworkInterfaceKind, NetworkStatus, ProxyConfig } from '../../shared/types'

export type UploadProviderId =
  | 's3'
  | 'huggingface'
  | 'azure-blob'
  | 'tus'
  | 'chunked-put'
  | 'kaggle'
  | 'gdrive'
  | 'gcs-resumable'
  | 'dropbox'
  | 'onedrive'
  | 'github-release'
  | 'single-stream'

export type UploadMultiNicMode =
  | 'single-file-parallel'
  | 'multi-file-batch'
  | 'single-nic-failover'

export type UploadStatus =
  | 'queued'
  | 'uploading'
  | 'paused'
  | 'completed'
  | 'error'
  | 'cancelled'

export type UploadStreamStatus =
  | 'pending'
  | 'uploading'
  | 'retrying'
  | 'paused'
  | 'completed'
  | 'cancelled'

export interface UploadFileEntry {
  localPath: string
  relativePath: string
  sizeBytes: number
  mimeType: string
}

export interface UploadProbeResult {
  sourcePath: string
  isDirectory: boolean
  files: UploadFileEntry[]
  totalBytes: number
  provider: UploadProviderId
  multiNicMode: UploadMultiNicMode
  multiNicSupported: boolean
  explanation: string
  recommendedPartSizeBytes: number
  minPartSizeBytes?: number
  alignmentBytes?: number
}

export interface StartUploadRequest {
  sourcePath: string
  /** Optional explicit subset of files (relative or absolute paths) when sourcePath is a directory. */
  files?: string[]
  provider: UploadProviderId
  providerConfig: Record<string, unknown>
  interfaceIds: string[]
  /** Streams per network ('auto' when omitted, or 1..32). */
  streamsPerNetwork?: number
  partSizeBytes?: number
  /** Concurrent file sessions for multi-file batch uploads (default: auto by network count). */
  concurrency?: number
  headers?: Record<string, string>
  title?: string
}

export interface UploadNetworkState {
  transfer: 'upload'
  id: string
  label: string
  kind: NetworkInterfaceKind
  enabled: boolean
  status: NetworkStatus
  error?: string
  bytesUploaded: number
  speedBytesPerSec: number
  retries: number
}

export interface UploadStreamState {
  id: number
  interfaceId: string
  fileIndex: number
  partNumber: number
  rangeStart: number
  rangeEnd: number
  bytesUploaded: number
  speedBytesPerSec: number
  status: UploadStreamStatus
}

export interface UploadPartState {
  index: number
  fileIndex: number
  partNumber: number
  rangeStart: number
  rangeEnd: number
  status: 'pending' | 'uploading' | 'completed'
  bytesUploaded: number
  bytesByInterface: Record<string, number>
  etag?: string
  blockId?: string
  partialUrl?: string
}

export interface UploadState {
  id: string
  direction: 'upload'
  kind: 'upload'
  provider: UploadProviderId
  sourcePath: string
  fileName: string
  totalBytes: number
  bytesUploaded: number
  speedBytesPerSec: number
  peakSpeedBytesPerSec?: number
  timeLeftSeconds?: number
  status: UploadStatus
  error?: string
  resumable: boolean
  multiNicMode: UploadMultiNicMode
  multiNicAggregated: boolean
  explanation: string
  startedAt: number
  scheduled?: boolean
  queuedAt?: number
  pausedAt?: number
  totalPausedMs?: number
  completedAt?: number
  speedHistory?: Record<string, number[]>
  networks: UploadNetworkState[]
  streams: UploadStreamState[]
  peakStreams: number
  partsTotal: number
  partsCompleted: number
  filesTotal: number
  filesCompleted: number
  result?: unknown
  seq?: number
}

export interface FinishedUpload
  extends Omit<UploadState, 'streams'> {
  partsSummary?: { completed: number; total: number }
}

export interface UploadCheckpoint {
  version: 1
  request: StartUploadRequest
  state: UploadState
  files: UploadFileEntry[]
  parts: UploadPartState[]
  providerState: Record<string, unknown>
  savedAt: number
}

export interface ProviderCapability {
  id: UploadProviderId
  name: string
  singleFileMultiNic: boolean
  multiFileBatchMultiNic: boolean
  defaultPartSizeBytes: number
  minPartSizeBytes: number
  alignmentBytes: number
  idempotentParts: boolean
  description: string
}

export interface UploadContext {
  jobId: string
  request: StartUploadRequest
  files: UploadFileEntry[]
  checkpoint: UploadCheckpoint
  signal: AbortSignal
  getEnabledNetworks: () => NetworkInterfaceInfo[]
  getNetworkState: (networkId: string) => UploadNetworkState | undefined
  getProxy: (networkId: string) => ProxyConfig | undefined
  throttleUpload: (networkId: string, bytes: number) => number
  onBytesUploaded: (streamId: number, networkId: string, deltaBytes: number) => void
  onStreamUpdate: (stream: UploadStreamState | null, removeId?: number) => void
  onProgressChanged: () => void
  persistCheckpoint: () => Promise<void>
  markNetworkFailure: (networkId: string, error: unknown) => void
  noteRetry: (networkId: string) => void
}
