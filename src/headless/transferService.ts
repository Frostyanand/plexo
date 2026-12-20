import { statfs } from 'node:fs/promises'
import { EventEmitter } from 'node:events'
import { basename, isAbsolute } from 'node:path'
import { IpcChannels } from '../shared/ipc-channels'
import type {
  AppSettings,
  BrowserContext,
  DownloadState,
  DownloadUpdate,
  FinishedDownload,
  NetworkInterfaceInfo,
  ProbeResult,
  StartDownloadRequest,
  TelegramAuthState,
  TelegramCredentials,
  TelegramMediaPage,
  TorrentFileEntry,
  TorrentTrackersResult,
  UsenetServer,
  UsenetServerInput
} from '../shared/types'
import { setHeadlessRuntimeConfig } from '../main/electronRuntime'
import { initMainI18n } from '../main/i18nRuntime'
import { deviceBindingSupported } from '../main/network/deviceBinding'
import { NetworkMonitor } from '../main/network/interfaces'
import {
  carryOverNetworkPreferences,
  loadLanguage,
  loadSettings,
  networkPreferencesForWindow,
  saveSettings
} from '../main/settings'
import { DownloadManager } from '../main/download/downloadManager'
import { listHistory } from '../main/download/history'
import { probeUrl } from '../main/download/probe'
import { getDefaultDownloadsDir } from '../main/download/paths'
import { testUsenetServer } from '../main/download/nzb/nntp'
import {
  loadUsenetServer,
  saveUsenetBackup,
  saveUsenetServer,
  serverFromInput,
  viewOf
} from '../main/download/nzb/usenetServer'
import { FakeTelegramService } from '../main/telegram/fake'
import { TelegramService, type TelegramServiceApi } from '../main/telegram/service'
import { testKnobs } from '../main/testKnobs'
import type { CoreLeaseClient } from './coreClient'
import { listUploadProviders, probeUpload } from './upload/providers'
import type {
  FinishedUpload,
  ProviderCapability,
  StartUploadRequest,
  UploadProbeResult,
  UploadProviderId,
  UploadState
} from './upload/types'
import { UploadManager } from './upload/uploadManager'

export interface TransferSnapshot {
  id: string
  direction: 'download' | 'upload'
  kind: string
  provider?: UploadProviderId
  fileName: string
  urlOrSource: string
  destinationPath?: string
  status: string
  progressPct: number
  bytesTransferred: number
  totalBytes: number
  speedBytesPerSec: number
  peakSpeedBytesPerSec?: number
  timeLeftSeconds?: number
  resumable?: boolean
  diskLimited?: boolean
  multiNicAggregated?: boolean
  multiNicMode?: string
  explanation?: string
  error?: string
  coreLeaseId?: string
  startedAt: number
  completedAt?: number
  networks: unknown[]
  streams?: unknown[]
  units?: unknown[]
  speedHistory?: Record<string, number[]>
  result?: unknown
  raw: unknown
}

export interface StartDownloadParams {
  url: string
  destinationDir?: string
  fileName?: string
  interfaceIds?: string[]
  streamsPerNetwork?: number
  headers?: Record<string, string>
  cookies?: BrowserContext['cookies']
  referer?: string
  userAgent?: string
  selectedFiles?: number[]
  customTrackers?: string[]
}

export class TransferService extends EventEmitter {
  readonly networks: NetworkMonitor
  readonly downloads: DownloadManager
  readonly uploads: UploadManager
  readonly telegram: TelegramServiceApi
  private bindingSupportedCache: Promise<boolean> | null = null
  private initialized: Promise<void>
  private readonly activeDownloadLeased = new Set<string>()

  constructor(
    private readonly options: {
      dataDir?: string
      downloadsDir?: string
      coreClient?: CoreLeaseClient
    } = {}
  ) {
    super()
    setHeadlessRuntimeConfig({
      dataDir: options.dataDir,
      downloadsDir: options.downloadsDir,
      onEvent: (channel, ...args) => this.handleInternalEvent(channel, ...args)
    })

    this.networks = new NetworkMonitor(async (list) => {
      try {
        if (await carryOverNetworkPreferences(list)) {
          const applied = await loadSettings()
          await this.downloads.applySettings(applied)
          await this.uploads.applySettings(applied)
        }
      } catch {
        // Ignore carryover error
      }
      this.downloads.networksChanged()
      this.uploads.networksChanged()
      this.emit('event', { type: 'networks:changed', data: list })
    })

    this.telegram = testKnobs.telegramFake ? new FakeTelegramService() : new TelegramService()
    this.telegram.onChange = (state) => {
      this.emit('event', { type: 'telegram:auth-changed', data: state })
    }

    this.downloads = new DownloadManager(() => null, this.networks, this.telegram)
    this.uploads = new UploadManager(this.networks, this.downloads.limits)

    this.uploads.onTaskLifecycle = (event, state) => {
      if (event === 'started') {
        void this.options.coreClient?.acquireJobLease({
          jobId: state.id,
          direction: 'upload',
          kind: state.provider
        })
      } else {
        void this.options.coreClient?.releaseJobLease(state.id)
      }
    }

    this.initialized = this.boot()
  }

  private async boot(): Promise<void> {
    await initMainI18n(await loadLanguage().catch(() => 'en')).catch(() => {})
    void this.telegram.restore().catch(() => {})
    this.bindingSupportedCache = deviceBindingSupported()
    await this.networks.refresh().catch(() => [])
  }

  async ready(): Promise<void> {
    await this.initialized
  }

  private handleInternalEvent(channel: string, ...args: unknown[]): void {
    if (channel === IpcChannels.downloadUpdated) {
      const update = args[0] as DownloadUpdate | undefined
      if (update?.state) {
        const st = update.state
        if (st.status === 'downloading' && !this.activeDownloadLeased.has(st.id)) {
          this.activeDownloadLeased.add(st.id)
          void this.options.coreClient?.acquireJobLease({
            jobId: st.id,
            direction: 'download',
            kind: st.kind
          })
        } else if (
          (st.status === 'paused' ||
            st.status === 'completed' ||
            st.status === 'error' ||
            st.status === 'cancelled') &&
          this.activeDownloadLeased.has(st.id)
        ) {
          this.activeDownloadLeased.delete(st.id)
          void this.options.coreClient?.releaseJobLease(st.id)
        }
        this.emit('event', { type: 'download:updated', data: update })
      }
      return
    }
    if (channel === 'upload:updated') {
      this.emit('event', { type: 'upload:updated', data: args[0] })
      return
    }
    this.emit('event', { type: channel, data: args[0] })
  }

  async listNetworks(): Promise<{
    deviceBindingSupported: boolean
    interfaces: NetworkInterfaceInfo[]
    sameSubnetWarnings: string[]
  }> {
    await this.ready()
    const [supported, interfaces] = await Promise.all([
      this.bindingSupportedCache ?? deviceBindingSupported(),
      this.networks.refresh()
    ])
    const subnets = new Map<string, string[]>()
    for (const iface of interfaces) {
      for (const addr of iface.addresses) {
        if (addr.subnet) {
          const arr = subnets.get(addr.subnet) ?? []
          arr.push(iface.displayName)
          subnets.set(addr.subnet, arr)
        }
      }
    }
    const sameSubnetWarnings = [...subnets.entries()]
      .filter(([, names]) => names.length > 1)
      .map(
        ([subnet, names]) =>
          `Adapters (${names.join(', ')}) share subnet ${subnet}; if they share the same router/ISP uplink, combining them will not add bandwidth.`
      )
    return { deviceBindingSupported: supported, interfaces, sameSubnetWarnings }
  }

  private redactSettings(settings: AppSettings): AppSettings {
    if (!settings.networkPreferences) return settings
    return {
      ...settings,
      networkPreferences: networkPreferencesForWindow(settings.networkPreferences)
    }
  }

  async getSettings(): Promise<AppSettings> {
    await this.ready()
    return this.redactSettings(await loadSettings())
  }

  async updateSettings(patch: AppSettings): Promise<AppSettings> {
    await this.ready()
    await saveSettings(patch)
    const applied = await loadSettings()
    await Promise.all([
      this.downloads.applySettings(applied),
      this.uploads.applySettings(applied)
    ])
    return this.redactSettings(applied)
  }

  async getNetworkUsage(): Promise<Record<string, number>> {
    await this.ready()
    await this.downloads.limits.loaded
    return this.downloads.limits.usedByPeriod()
  }

  async resetNetworkUsage(networkId: string): Promise<void> {
    await this.ready()
    await this.downloads.resetNetworkUsage(networkId)
  }

  async freeSpace(dir?: string): Promise<number | null> {
    const target = dir || (await loadSettings()).defaultDestinationDir || getDefaultDownloadsDir()
    try {
      const stats = await statfs(target)
      return stats.bavail * stats.bsize
    } catch {
      return null
    }
  }

  async probeDownload(url: string, browser?: BrowserContext): Promise<ProbeResult> {
    await this.ready()
    return probeUrl(url, browser)
  }

  listUploadProviders(): ProviderCapability[] {
    return listUploadProviders()
  }

  async probeUpload(
    sourcePath: string,
    provider: UploadProviderId,
    files?: string[],
    partSizeBytes?: number
  ): Promise<UploadProbeResult> {
    await this.ready()
    return probeUpload(sourcePath, provider, files, partSizeBytes)
  }

  private async resolveDefaultInterfaces(requested?: string[]): Promise<string[]> {
    const available = await this.networks.refresh()
    if (requested && requested.length > 0) return requested
    const prefs = (await loadSettings()).networkPreferences ?? {}
    const enabled = available.filter((iface) => prefs[iface.id]?.off !== true).map((i) => i.id)
    if (enabled.length > 0) return enabled
    return available.map((i) => i.id)
  }

  async startDownload(params: StartDownloadParams): Promise<string> {
    await this.ready()
    const settings = await loadSettings()
    const destinationDir =
      params.destinationDir ||
      settings.defaultDestinationDir ||
      settings.destinationDir ||
      getDefaultDownloadsDir()
    const interfaceIds = await this.resolveDefaultInterfaces(params.interfaceIds)
    if (interfaceIds.length === 0) throw new Error('No active network interfaces available')

    const browser: BrowserContext | undefined =
      params.cookies || params.referer || params.userAgent || params.headers
        ? {
            cookies: params.cookies ?? [],
            ...(params.referer && { referer: params.referer }),
            ...(params.userAgent && { userAgent: params.userAgent }),
            ...(params.headers && { headers: params.headers })
          }
        : undefined

    // Telegram Saved Messages shorthand: telegram:<messageId>
    if (/^telegram:\d+$/i.test(params.url)) {
      const messageId = Number(params.url.split(':')[1])
      const info = await this.telegram.mediaInfo(messageId)
      const req: StartDownloadRequest = {
        kind: 'telegram',
        url: params.url,
        destinationDir,
        suggestedFileName: params.fileName ?? info.fileName,
        totalBytes: info.totalBytes,
        supportsRanges: true,
        interfaceIds,
        etag: null,
        lastModified: null,
        messageId,
        mediaType: info.mediaType
      }
      return this.downloads.start(req)
    }

    const probe = await probeUrl(params.url, browser)
    let request: StartDownloadRequest
    if (probe.kind === 'http') {
      request = {
        kind: 'http',
        url: probe.finalUrl,
        requestedUrl: probe.requestedUrl !== probe.finalUrl ? probe.requestedUrl : undefined,
        destinationDir,
        suggestedFileName: params.fileName ?? probe.suggestedFileName,
        totalBytes: probe.totalBytes ?? 0,
        supportsRanges: probe.supportsRanges,
        interfaceIds,
        etag: probe.etag,
        lastModified: probe.lastModified,
        ...(params.streamsPerNetwork !== undefined && {
          streamsPerNetwork: params.streamsPerNetwork
        }),
        ...(browser && { browser })
      }
    } else if (probe.kind === 'torrent') {
      request = {
        kind: 'torrent',
        url: probe.finalUrl,
        destinationDir,
        suggestedFileName: params.fileName ?? probe.suggestedFileName,
        totalBytes: probe.totalBytes ?? 0,
        supportsRanges: true,
        interfaceIds,
        etag: null,
        lastModified: null,
        infoHash: probe.torrent.infoHash,
        ...(params.selectedFiles && { selectedFiles: params.selectedFiles })
      }
    } else {
      request = {
        kind: 'nzb',
        url: probe.finalUrl,
        destinationDir,
        suggestedFileName: params.fileName ?? probe.suggestedFileName,
        totalBytes: probe.totalBytes ?? 0,
        supportsRanges: true,
        interfaceIds,
        etag: null,
        lastModified: null,
        nzbHash: probe.nzb.hash
      }
    }

    const id = await this.downloads.start(request)
    if (probe.kind === 'torrent' && params.customTrackers && params.customTrackers.length > 0) {
      await this.downloads.addTorrentTrackers(id, params.customTrackers).catch(() => {})
    }
    return id
  }

  async startUpload(params: Omit<StartUploadRequest, 'interfaceIds'> & { interfaceIds?: string[] }): Promise<string> {
    await this.ready()
    if (!isAbsolute(params.sourcePath)) {
      throw new Error(`sourcePath must be an absolute path: ${params.sourcePath}`)
    }
    const interfaceIds = await this.resolveDefaultInterfaces(params.interfaceIds)
    return this.uploads.start({ ...params, interfaceIds })
  }

  activeCount(): number {
    return this.downloads.activeDownloadCount() + this.uploads.activeUploadCount()
  }

  async listTransfers(filter?: {
    direction?: 'download' | 'upload'
    status?: string
    includeStreams?: boolean
    includeUnits?: boolean
  }): Promise<TransferSnapshot[]> {
    await this.ready()
    const out: TransferSnapshot[] = []
    if (!filter?.direction || filter.direction === 'download') {
      const updates = await this.downloads.listDownloads()
      for (const u of updates) {
        const snap = this.downloadToSnapshot(u, filter?.includeStreams, filter?.includeUnits)
        if (!filter?.status || snap.status === filter.status) out.push(snap)
      }
    }
    if (!filter?.direction || filter.direction === 'upload') {
      const ups = await this.uploads.listUploads()
      for (const u of ups) {
        const snap = this.uploadToSnapshot(u, filter?.includeStreams)
        if (!filter?.status || snap.status === filter.status) out.push(snap)
      }
    }
    return out.sort((a, b) => a.startedAt - b.startedAt)
  }

  async getTransfer(
    id: string,
    opts?: { includeStreams?: boolean; includeUnits?: boolean }
  ): Promise<TransferSnapshot | undefined> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    const activeDl = updates.find((u) => u.state.id === id)
    if (activeDl) return this.downloadToSnapshot(activeDl, opts?.includeStreams, opts?.includeUnits)

    const activeUp = await this.uploads.getUpload(id)
    if (activeUp) return this.uploadToSnapshot(activeUp, opts?.includeStreams)

    const dlHist = await listHistory()
    const doneDl = dlHist.find((h) => h.id === id)
    if (doneDl) return this.finishedDownloadToSnapshot(doneDl)

    return undefined
  }

  async pauseTransfer(id: string): Promise<void> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    if (updates.some((u) => u.state.id === id)) {
      await this.downloads.pause(id)
      return
    }
    await this.uploads.pause(id)
  }

  async resumeTransfer(id: string): Promise<void> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    if (updates.some((u) => u.state.id === id)) {
      this.downloads.resume(id)
      return
    }
    await this.uploads.resume(id)
  }

  async cancelTransfer(id: string): Promise<void> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    if (updates.some((u) => u.state.id === id)) {
      await this.downloads.cancel(id)
      return
    }
    await this.uploads.cancel(id)
  }

  async removeTransfer(id: string, trashFile = false): Promise<void> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    const dlHist = await listHistory()
    if (updates.some((u) => u.state.id === id) || dlHist.some((h) => h.id === id)) {
      await this.downloads.remove(id, trashFile)
      return
    }
    await this.uploads.remove(id)
  }

  async startNext(id: string): Promise<void> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    if (updates.some((u) => u.state.id === id)) {
      await this.downloads.startNext(id)
      return
    }
    await this.uploads.startNext(id)
  }

  async moveInQueue(id: string, by: -1 | 1): Promise<void> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    if (updates.some((u) => u.state.id === id)) {
      await this.downloads.moveInQueue(id, by)
      return
    }
    await this.uploads.moveInQueue(id, by)
  }

  async setTransferNetwork(id: string, networkId: string, enabled: boolean): Promise<void> {
    await this.ready()
    const updates = await this.downloads.listDownloads()
    if (updates.some((u) => u.state.id === id)) {
      await this.downloads.setNetworkEnabled(id, networkId, enabled)
      return
    }
    await this.uploads.setNetworkEnabled(id, networkId, enabled)
  }

  async relinkDownload(id: string, url: string, force = false): Promise<void> {
    await this.ready()
    await this.downloads.relink(id, url, force ? { force: true } : undefined)
  }

  async torrentFiles(id: string): Promise<TorrentFileEntry[]> {
    await this.ready()
    return this.downloads.torrentFiles(id)
  }

  async chooseTorrentFiles(id: string, selected: number[]): Promise<void> {
    await this.ready()
    return this.downloads.chooseTorrentFiles(id, selected)
  }

  async torrentTrackers(id: string): Promise<TorrentTrackersResult> {
    await this.ready()
    return this.downloads.torrentTrackers(id)
  }

  async addTorrentTrackers(id: string, trackers: string[]): Promise<TorrentTrackersResult> {
    await this.ready()
    return this.downloads.addTorrentTrackers(id, trackers)
  }

  async listHistory(): Promise<{ downloads: FinishedDownload[]; uploads: FinishedUpload[] }> {
    await this.ready()
    const [downloads, uploads] = await Promise.all([listHistory(), this.uploads.listHistory()])
    return { downloads, uploads }
  }

  async clearHistory(): Promise<void> {
    await this.ready()
    await Promise.all([this.downloads.clearHistory(), this.uploads.clearHistory()])
  }

  async getUsenetServer(): Promise<UsenetServer | null> {
    await this.ready()
    const s = await loadUsenetServer()
    return s && viewOf(s)
  }

  async saveUsenetServer(input: UsenetServerInput): Promise<UsenetServer> {
    await this.ready()
    const saved = await saveUsenetServer(input)
    this.downloads.usenetSwitched(saved.enabled)
    return saved
  }

  async saveUsenetBackup(input: UsenetServerInput | null): Promise<UsenetServer> {
    await this.ready()
    return saveUsenetBackup(input)
  }

  async testUsenetServer(input: UsenetServerInput, backup = false): Promise<void> {
    await this.ready()
    const server = await serverFromInput(input, backup)
    const preferences = (await loadSettings()).networkPreferences ?? {}
    await testUsenetServer(server, await this.networks.refresh(), preferences)
  }

  telegramState(): TelegramAuthState {
    return this.telegram.authState()
  }

  async telegramStartLogin(creds: TelegramCredentials): Promise<void> {
    await this.telegram.startLogin(creds)
  }

  async telegramStartQrLogin(): Promise<void> {
    await this.telegram.startQrLogin()
  }

  async telegramSubmitCode(code: string): Promise<void> {
    await this.telegram.submitCode(code)
  }

  async telegramSubmitPassword(password: string): Promise<void> {
    await this.telegram.submitPassword(password)
  }

  async telegramLogout(): Promise<void> {
    await this.telegram.logout()
  }

  async telegramListMedia(offsetId?: number, limit?: number): Promise<TelegramMediaPage> {
    return this.telegram.listMediaPage(offsetId, limit)
  }

  async shutdown(): Promise<void> {
    await Promise.allSettled([
      this.downloads.suspendAll(),
      this.uploads.suspendAll(),
      this.downloads.limits.save(),
      this.options.coreClient?.releaseAll() ?? Promise.resolve()
    ])
  }

  private downloadToSnapshot(
    u: DownloadUpdate,
    includeStreams = false,
    includeUnits = false
  ): TransferSnapshot {
    const st = u.state as Omit<DownloadState, 'blocks' | 'pieces'> & {
      streams?: unknown[]
      peers?: unknown[]
      readers?: unknown[]
      diskLimited?: boolean
    }
    const total = st.totalBytes || 0
    const pct =
      st.status === 'completed'
        ? 100
        : total > 0
          ? Math.min(100, Number(((st.bytesDownloaded / total) * 100).toFixed(2)))
          : 0
    const streams = st.streams ?? st.peers ?? st.readers ?? []
    const units = 'blocks' in u ? u.blocks : u.pieces
    const enabledCount = st.networks.filter((n) => n.enabled && n.status === 'on').length
    return {
      id: st.id,
      direction: 'download',
      kind: st.kind,
      fileName: st.fileName,
      urlOrSource: st.url,
      destinationPath: st.destinationPath,
      status: st.status,
      progressPct: pct,
      bytesTransferred: st.bytesDownloaded,
      totalBytes: total,
      speedBytesPerSec: st.speedBytesPerSec,
      peakSpeedBytesPerSec: st.peakSpeedBytesPerSec,
      timeLeftSeconds: st.timeLeftSeconds,
      resumable: st.resumable,
      diskLimited: st.diskLimited,
      multiNicAggregated: enabledCount > 1,
      error: st.error,
      coreLeaseId: this.options.coreClient?.getLeaseId(st.id),
      startedAt: st.startedAt,
      completedAt: st.completedAt,
      networks: st.networks,
      ...(includeStreams && { streams }),
      ...(includeUnits && { units }),
      speedHistory: st.speedHistory,
      raw: st
    }
  }

  private finishedDownloadToSnapshot(st: FinishedDownload): TransferSnapshot {
    const total = st.totalBytes || st.bytesDownloaded || 0
    return {
      id: st.id,
      direction: 'download',
      kind: st.kind,
      fileName: st.fileName || basename(st.destinationPath),
      urlOrSource: st.url,
      destinationPath: st.destinationPath,
      status: st.status,
      progressPct: st.status === 'completed' ? 100 : 0,
      bytesTransferred: st.bytesDownloaded,
      totalBytes: total,
      speedBytesPerSec: 0,
      peakSpeedBytesPerSec: st.peakSpeedBytesPerSec,
      resumable: st.resumable,
      error: st.error,
      startedAt: st.startedAt,
      completedAt: st.completedAt,
      networks: st.networks,
      speedHistory: st.speedHistory,
      raw: st
    }
  }

  private uploadToSnapshot(st: UploadState, includeStreams = false): TransferSnapshot {
    const pct =
      st.status === 'completed'
        ? 100
        : st.totalBytes > 0
          ? Math.min(100, Number(((st.bytesUploaded / st.totalBytes) * 100).toFixed(2)))
          : 0
    return {
      id: st.id,
      direction: 'upload',
      kind: 'upload',
      provider: st.provider,
      fileName: st.fileName,
      urlOrSource: st.sourcePath,
      status: st.status,
      progressPct: pct,
      bytesTransferred: st.bytesUploaded,
      totalBytes: st.totalBytes,
      speedBytesPerSec: st.speedBytesPerSec,
      peakSpeedBytesPerSec: st.peakSpeedBytesPerSec,
      timeLeftSeconds: st.timeLeftSeconds,
      resumable: st.resumable,
      multiNicAggregated: st.multiNicAggregated,
      multiNicMode: st.multiNicMode,
      explanation: st.explanation,
      error: st.error,
      coreLeaseId: this.options.coreClient?.getLeaseId(st.id),
      startedAt: st.startedAt,
      completedAt: st.completedAt,
      networks: st.networks,
      ...(includeStreams && { streams: st.streams }),
      speedHistory: st.speedHistory,
      result: st.result,
      raw: st
    }
  }
}
