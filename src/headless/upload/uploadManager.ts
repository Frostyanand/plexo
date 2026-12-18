import { randomUUID } from 'node:crypto'
import { mkdir, readdir, rm } from 'node:fs/promises'
import { basename, join } from 'node:path'
import { scheduleWindow } from '../../shared/downloadSchedule'
import {
  DOWNLOADS_AT_ONCE,
  SPEED_HISTORY_SECONDS,
  type AppSettings,
  type NetworkInterfaceInfo,
  type NetworkPreferences
} from '../../shared/types'
import { emitHeadlessEvent, runtimeApp as app } from '../../main/electronRuntime'
import { readJson, updateJson } from '../../main/jsonFile'
import type { NetworkMonitor } from '../../main/network/interfaces'
import type { Limits } from '../../main/network/limits'
import { loadSettings } from '../../main/settings'
import { Meters, smoothTimeLeft } from '../../main/download/transfer'
import { RoutedHttpPool } from './httpClient'
import { collectUploadFiles } from './providers/common'
import { evaluateMultiNicForUpload, UPLOAD_PROVIDERS } from './providers'
import type {
  FinishedUpload,
  StartUploadRequest,
  UploadCheckpoint,
  UploadContext,
  UploadNetworkState,
  UploadState,
  UploadStreamState
} from './types'

const TICK_MS = 1000
const MAX_HISTORY = 500

interface UploadRuntime {
  checkpoint: UploadCheckpoint
  meters: Meters
  pool: RoutedHttpPool
  stop?: AbortController
  runPromise?: Promise<void>
  tickTimer?: NodeJS.Timeout
  lastTickAt: number
  lastPeakAt: number
  peakReadings: { bytes: number; time: number }[]
  persisting: Promise<void>
}

export class UploadManager {
  private readonly runtimes = new Map<string, UploadRuntime>()
  private readonly initialization: Promise<void>
  private networkPreferences: NetworkPreferences = {}
  private uploadsAtOnce = DOWNLOADS_AT_ONCE.default
  private schedule?: AppSettings['downloadSchedule']
  private suspending = false
  onTaskLifecycle?: (event: 'started' | 'finished', state: UploadState) => void

  constructor(
    private readonly networks: NetworkMonitor,
    private readonly limits: Limits
  ) {
    this.initialization = this.restorePersistedUploads().then(async () => {
      await this.configureSettings(await loadSettings())
    })
  }

  private uploadsRoot(): string {
    return join(app.getPath('userData'), 'uploads')
  }

  private uploadDir(id: string): string {
    return join(this.uploadsRoot(), id)
  }

  private checkpointPath(id: string): string {
    return join(this.uploadDir(id), 'checkpoint.json')
  }

  private historyPath(): string {
    return join(app.getPath('userData'), 'upload-history.json')
  }

  async applySettings(settings: AppSettings): Promise<void> {
    await this.initialization
    await this.configureSettings(settings)
  }

  private async configureSettings(settings: AppSettings): Promise<void> {
    const prev = this.networkPreferences
    this.networkPreferences = settings.networkPreferences ?? {}
    this.uploadsAtOnce = settings.uploadsAtOnce ?? DOWNLOADS_AT_ONCE.default
    this.schedule = settings.downloadSchedule

    for (const [id, pref] of Object.entries(this.networkPreferences)) {
      if (JSON.stringify(prev[id]?.proxy) !== JSON.stringify(pref.proxy)) {
        for (const runtime of this.runtimes.values()) runtime.pool.reconnect(id)
      }
    }
    this.pumpQueue()
  }

  activeUploadCount(): number {
    let count = 0
    for (const rt of this.runtimes.values()) {
      if (rt.checkpoint.state.status === 'uploading' || rt.checkpoint.state.status === 'queued') {
        count++
      }
    }
    return count
  }

  async listUploads(): Promise<UploadState[]> {
    await this.initialization
    return [...this.runtimes.values()]
      .sort((a, b) => a.checkpoint.state.startedAt - b.checkpoint.state.startedAt)
      .map((rt) => structuredClone(rt.checkpoint.state))
  }

  async getUpload(id: string): Promise<UploadState | undefined> {
    await this.initialization
    const rt = this.runtimes.get(id)
    if (rt) return structuredClone(rt.checkpoint.state)
    const hist = await this.listHistory()
    const done = hist.find((h) => h.id === id)
    if (!done) return undefined
    return { ...done, streams: [] }
  }

  async listHistory(): Promise<FinishedUpload[]> {
    const raw = await readJson(this.historyPath()).catch(() => [])
    return Array.isArray(raw) ? (raw as FinishedUpload[]) : []
  }

  async clearHistory(): Promise<void> {
    await updateJson(this.historyPath(), () => [])
  }

  async start(request: StartUploadRequest): Promise<string> {
    await this.initialization
    const providerEntry = UPLOAD_PROVIDERS[request.provider]
    if (!providerEntry) throw new Error(`Unknown upload provider: ${request.provider}`)

    const available = await this.networks.refresh()
    const selected = available.filter((iface) => request.interfaceIds.includes(iface.id))
    if (selected.length === 0) throw new Error('Select at least one network')

    const { files } = await collectUploadFiles(request.sourcePath, request.files)
    const totalBytes = files.reduce((sum, f) => sum + f.sizeBytes, 0)
    const multi = evaluateMultiNicForUpload(request.provider, files.length)

    const id = randomUUID()
    const now = Date.now()
    const state: UploadState = {
      id,
      direction: 'upload',
      kind: 'upload',
      provider: request.provider,
      sourcePath: request.sourcePath,
      fileName: request.title ?? basename(request.sourcePath),
      totalBytes,
      bytesUploaded: 0,
      speedBytesPerSec: 0,
      status: 'queued',
      resumable: true,
      multiNicMode: multi.mode,
      multiNicAggregated: multi.supported && selected.length > 1,
      explanation: multi.explanation,
      startedAt: now,
      queuedAt: now,
      ...(this.schedule?.enabled && { scheduled: true }),
      networks: available.map((iface) => this.buildNetworkState(iface, selected.includes(iface))),
      streams: [],
      peakStreams: 0,
      partsTotal: 0,
      partsCompleted: 0,
      filesTotal: files.length,
      filesCompleted: 0,
      seq: 0
    }

    const checkpoint: UploadCheckpoint = {
      version: 1,
      request,
      state,
      files,
      parts: [],
      providerState: {},
      savedAt: now
    }

    const runtime = this.createRuntime(checkpoint)
    this.runtimes.set(id, runtime)
    await this.persist(runtime)
    this.pumpQueue()
    return id
  }

  async pause(id: string): Promise<void> {
    await this.initialization
    const rt = this.runtimes.get(id)
    if (!rt) throw new Error(`Upload not found: ${id}`)
    const { state } = rt.checkpoint
    if (state.status !== 'uploading' && state.status !== 'queued') return
    state.status = 'paused'
    state.pausedAt = Date.now()
    state.queuedAt = undefined
    state.speedBytesPerSec = 0
    for (const n of state.networks) n.speedBytesPerSec = 0
    state.streams = []
    rt.stop?.abort()
    await rt.runPromise?.catch(() => {})
    await this.persist(rt)
    this.emit(rt)
  }

  async resume(id: string): Promise<void> {
    await this.initialization
    const rt = this.runtimes.get(id)
    if (!rt) throw new Error(`Upload not found: ${id}`)
    const { state } = rt.checkpoint
    if (state.status !== 'paused' && state.status !== 'error') return
    state.error = undefined
    state.status = 'queued'
    state.queuedAt = Date.now()
    await this.persist(rt)
    this.emit(rt)
    this.pumpQueue()
  }

  async cancel(id: string): Promise<void> {
    await this.initialization
    const rt = this.runtimes.get(id)
    if (!rt) throw new Error(`Upload not found: ${id}`)
    const { state } = rt.checkpoint
    if (state.status === 'completed' || state.status === 'cancelled') return
    state.status = 'cancelled'
    state.speedBytesPerSec = 0
    for (const n of state.networks) n.speedBytesPerSec = 0
    state.streams = []
    rt.stop?.abort()
    await rt.runPromise?.catch(() => {})
    await this.persist(rt)
    this.emit(rt)
    this.onTaskLifecycle?.('finished', structuredClone(state))
  }

  async remove(id: string): Promise<void> {
    await this.initialization
    const rt = this.runtimes.get(id)
    if (rt) {
      if (rt.checkpoint.state.status === 'uploading') await this.cancel(id)
      rt.pool.close()
      this.runtimes.delete(id)
      await rm(this.uploadDir(id), { recursive: true, force: true }).catch(() => {})
      return
    }
    await updateJson(this.historyPath(), (curr) =>
      Array.isArray(curr) ? curr.filter((e: { id?: string }) => e.id !== id) : []
    )
  }

  async startNext(id: string): Promise<void> {
    await this.initialization
    const rt = this.runtimes.get(id)
    if (!rt || rt.checkpoint.state.status !== 'queued') return
    const minQueue = Math.min(
      ...[...this.runtimes.values()]
        .filter((r) => r.checkpoint.state.status === 'queued')
        .map((r) => r.checkpoint.state.queuedAt ?? Date.now())
    )
    rt.checkpoint.state.queuedAt = minQueue - 1
    await this.persist(rt)
  }

  async moveInQueue(id: string, by: -1 | 1): Promise<void> {
    await this.initialization
    const queued = [...this.runtimes.values()]
      .filter((r) => r.checkpoint.state.status === 'queued')
      .sort((a, b) => (a.checkpoint.state.queuedAt ?? 0) - (b.checkpoint.state.queuedAt ?? 0))
    const idx = queued.findIndex((r) => r.checkpoint.state.id === id)
    const targetIdx = idx + by
    if (idx < 0 || targetIdx < 0 || targetIdx >= queued.length) return
    const a = queued[idx].checkpoint.state
    const b = queued[targetIdx].checkpoint.state
    const tmp = a.queuedAt
    a.queuedAt = b.queuedAt
    b.queuedAt = tmp
    await Promise.all([this.persist(queued[idx]), this.persist(queued[targetIdx])])
  }

  async setNetworkEnabled(id: string, networkId: string, enabled: boolean): Promise<void> {
    await this.initialization
    const rt = this.runtimes.get(id)
    if (!rt) throw new Error(`Upload not found: ${id}`)
    const net = rt.checkpoint.state.networks.find((n) => n.id === networkId)
    if (!net) throw new Error(`Network ${networkId} not found on upload ${id}`)
    net.enabled = enabled
    if (!enabled) {
      net.status = 'off'
      net.speedBytesPerSec = 0
    } else {
      const online = Boolean(this.networks.find(networkId))
      net.status = !online ? 'offline' : this.limits.limitReached(networkId) ? 'limit' : 'on'
      net.error = undefined
    }
    const enabledCount = rt.checkpoint.state.networks.filter(
      (n) => n.enabled && n.status === 'on'
    ).length
    const multi = evaluateMultiNicForUpload(rt.checkpoint.state.provider, rt.checkpoint.files.length)
    rt.checkpoint.state.multiNicAggregated = multi.supported && enabledCount > 1
    await this.persist(rt)
    this.emit(rt)
  }

  networksChanged(): void {
    const live = this.networks.current ?? []
    for (const rt of this.runtimes.values()) {
      const { state } = rt.checkpoint
      for (const iface of live) {
        if (!state.networks.some((n) => n.id === iface.id)) {
          state.networks.push(this.buildNetworkState(iface, false))
        }
      }
      for (const net of state.networks) {
        const info = this.networks.find(net.id)
        if (info) net.label = info.displayName
        if (!net.enabled) net.status = 'off'
        else if (!info) net.status = 'offline'
        else if (this.limits.limitReached(net.id)) net.status = 'limit'
        else if (net.status === 'offline' || net.status === 'limit') net.status = 'on'
      }
      this.emit(rt)
    }
  }

  async suspendAll(): Promise<void> {
    await this.initialization
    this.suspending = true
    for (const rt of this.runtimes.values()) {
      if (rt.checkpoint.state.status === 'uploading') {
        rt.checkpoint.state.status = 'paused'
        rt.checkpoint.state.pausedAt = Date.now()
        rt.stop?.abort()
        await rt.runPromise?.catch(() => {})
        await this.persist(rt)
      }
      rt.pool.close()
    }
  }

  private buildNetworkState(iface: NetworkInterfaceInfo, enabled: boolean): UploadNetworkState {
    return {
      transfer: 'upload',
      id: iface.id,
      label: iface.displayName,
      kind: iface.kind,
      enabled,
      status: !enabled ? 'off' : this.limits.limitReached(iface.id) ? 'limit' : 'on',
      bytesUploaded: 0,
      speedBytesPerSec: 0,
      retries: 0
    }
  }

  private createRuntime(checkpoint: UploadCheckpoint): UploadRuntime {
    const pool = new RoutedHttpPool(
      (id) => this.networks.find(id),
      (id) => this.networkPreferences[id]?.proxy
    )
    return {
      checkpoint,
      meters: new Meters(),
      pool,
      lastTickAt: Date.now(),
      lastPeakAt: Date.now(),
      peakReadings: [],
      persisting: Promise.resolve()
    }
  }

  private pumpQueue(): void {
    if (this.suspending) return
    const windowAllowed = !this.schedule?.enabled || scheduleWindow(this.schedule, Date.now()).allowed
    if (!windowAllowed) return

    const active = [...this.runtimes.values()].filter(
      (rt) => rt.checkpoint.state.status === 'uploading'
    ).length
    if (active >= this.uploadsAtOnce) return

    const queued = [...this.runtimes.values()]
      .filter((rt) => rt.checkpoint.state.status === 'queued')
      .sort((a, b) => (a.checkpoint.state.queuedAt ?? 0) - (b.checkpoint.state.queuedAt ?? 0))

    for (const rt of queued.slice(0, this.uploadsAtOnce - active)) {
      this.launchRuntime(rt)
    }
  }

  private launchRuntime(rt: UploadRuntime): void {
    const { state } = rt.checkpoint
    if (state.pausedAt) {
      state.totalPausedMs = (state.totalPausedMs ?? 0) + Math.max(0, Date.now() - state.pausedAt)
      state.pausedAt = undefined
    }
    state.status = 'uploading'
    state.queuedAt = undefined
    state.error = undefined
    rt.stop = new AbortController()
    rt.meters.clear()
    rt.lastTickAt = Date.now()
    rt.lastPeakAt = Date.now()
    rt.peakReadings = []

    this.onTaskLifecycle?.('started', structuredClone(state))

    rt.tickTimer = setInterval(() => this.onTick(rt), TICK_MS)
    this.emit(rt)

    const ctx: UploadContext = {
      jobId: state.id,
      request: rt.checkpoint.request,
      files: rt.checkpoint.files,
      checkpoint: rt.checkpoint,
      signal: rt.stop.signal,
      getEnabledNetworks: () =>
        state.networks
          .filter((n) => n.enabled && n.status === 'on')
          .map((n) => this.networks.find(n.id))
          .filter((iface): iface is NetworkInterfaceInfo => Boolean(iface)),
      getNetworkState: (networkId) => state.networks.find((n) => n.id === networkId),
      getProxy: (networkId) => this.networkPreferences[networkId]?.proxy,
      throttleUpload: (networkId, bytes) => this.limits.takeUpload(networkId, bytes),
      onBytesUploaded: (streamId, networkId, deltaBytes) => {
        rt.meters.add(streamId, networkId, deltaBytes)
        const net = state.networks.find((n) => n.id === networkId)
        if (net) net.bytesUploaded += deltaBytes
        const stream = state.streams.find((s) => s.id === streamId)
        if (stream) stream.bytesUploaded += deltaBytes
        this.recomputeProgress(rt)
      },
      onStreamUpdate: (stream, removeId) => {
        if (removeId !== undefined) {
          state.streams = state.streams.filter((s) => s.id !== removeId)
        } else if (stream) {
          const idx = state.streams.findIndex((s) => s.id === stream.id)
          if (idx >= 0) state.streams[idx] = stream
          else state.streams.push(stream)
          state.peakStreams = Math.max(state.peakStreams, state.streams.length)
        }
      },
      onProgressChanged: () => {
        this.recomputeProgress(rt)
      },
      persistCheckpoint: () => this.persist(rt),
      markNetworkFailure: (networkId, error) => {
        const net = state.networks.find((n) => n.id === networkId)
        if (net) {
          net.status = 'failed'
          net.speedBytesPerSec = 0
          net.error = error instanceof Error ? error.message : String(error)
        }
      },
      noteRetry: (networkId) => {
        const net = state.networks.find((n) => n.id === networkId)
        if (net) net.retries += 1
      }
    }

    const runner = UPLOAD_PROVIDERS[state.provider].run(ctx, rt.pool)
    rt.runPromise = runner
      .then(async (result) => {
        if (rt.stop?.signal.aborted) return
        state.status = 'completed'
        state.completedAt = Date.now()
        state.bytesUploaded = state.totalBytes
        state.speedBytesPerSec = 0
        state.timeLeftSeconds = 0
        state.streams = []
        state.partsCompleted = state.partsTotal
        state.filesCompleted = state.filesTotal
        state.result = result
        for (const n of state.networks) n.speedBytesPerSec = 0
        await this.moveToHistory(rt)
        this.onTaskLifecycle?.('finished', structuredClone(state))
      })
      .catch(async (error) => {
        if (this.suspending || state.status === 'paused' || state.status === 'cancelled') return
        state.status = 'error'
        state.error = error instanceof Error ? error.message : String(error)
        state.speedBytesPerSec = 0
        state.streams = []
        for (const n of state.networks) n.speedBytesPerSec = 0
        await this.persist(rt)
        this.emit(rt)
        this.onTaskLifecycle?.('finished', structuredClone(state))
      })
      .finally(() => {
        if (rt.tickTimer) {
          clearInterval(rt.tickTimer)
          rt.tickTimer = undefined
        }
        this.pumpQueue()
      })
  }

  private recomputeProgress(rt: UploadRuntime): void {
    const { state, parts, files } = rt.checkpoint
    state.partsTotal = parts.length
    state.partsCompleted = parts.filter((p) => p.status === 'completed').length

    if (parts.length > 0) {
      let uploaded = 0
      for (const p of parts) {
        if (p.status === 'completed') {
          uploaded += p.rangeEnd >= p.rangeStart ? p.rangeEnd - p.rangeStart + 1 : 0
        } else {
          uploaded += p.bytesUploaded
        }
      }
      state.bytesUploaded = Math.min(state.totalBytes, uploaded)
      const doneFiles = new Set<number>()
      for (let i = 0; i < files.length; i++) {
        const fileParts = parts.filter((p) => p.fileIndex === i)
        if (fileParts.length > 0 && fileParts.every((p) => p.status === 'completed')) {
          doneFiles.add(i)
        }
      }
      state.filesCompleted = doneFiles.size
    }
  }

  private onTick(rt: UploadRuntime): void {
    const now = Date.now()
    const { state } = rt.checkpoint
    if (state.status !== 'uploading') return

    for (const stream of state.streams) {
      const speed = rt.meters.connections.get(stream.id)?.read(now) ?? 0
      stream.speedBytesPerSec = stream.status === 'uploading' ? speed : 0
    }
    let totalSpeed = 0
    for (const net of state.networks) {
      const speed = rt.meters.networks.get(net.id)?.read(now) ?? 0
      net.speedBytesPerSec = speed
      totalSpeed += speed
    }
    state.speedBytesPerSec = totalSpeed

    // Speed history (last 60s per NIC)
    state.speedHistory ??= {}
    for (const net of state.networks) {
      const arr = (state.speedHistory[net.id] ??= [])
      arr.push(net.speedBytesPerSec)
      if (arr.length > SPEED_HISTORY_SECONDS) arr.shift()
    }

    // Peak speed over 3s sustained window
    rt.peakReadings.push({ bytes: state.bytesUploaded, time: now })
    while (rt.peakReadings.length > 2 && rt.peakReadings[1].time <= now - 3000) {
      rt.peakReadings.shift()
    }
    if (rt.peakReadings.length >= 2) {
      const first = rt.peakReadings[0]
      const dt = (now - first.time) / 1000
      if (dt >= 2.5) {
        const sustained = (state.bytesUploaded - first.bytes) / dt
        state.peakSpeedBytesPerSec = Math.max(state.peakSpeedBytesPerSec ?? 0, sustained)
      }
    }

    const elapsedSec = Math.max(0.1, (now - rt.lastTickAt) / 1000)
    rt.lastTickAt = now
    const remaining = Math.max(0, state.totalBytes - state.bytesUploaded)
    if (totalSpeed > 0 && remaining > 0) {
      state.timeLeftSeconds = smoothTimeLeft(state.timeLeftSeconds, elapsedSec, remaining / totalSpeed)
    } else if (remaining === 0) {
      state.timeLeftSeconds = 0
    } else {
      state.timeLeftSeconds = undefined
    }

    this.emit(rt)
  }

  private emit(rt: UploadRuntime): void {
    rt.checkpoint.state.seq = (rt.checkpoint.state.seq ?? 0) + 1
    emitHeadlessEvent('upload:updated', structuredClone(rt.checkpoint.state))
  }

  private persist(rt: UploadRuntime): Promise<void> {
    rt.persisting = rt.persisting
      .catch(() => {})
      .then(async () => {
        rt.checkpoint.savedAt = Date.now()
        await mkdir(this.uploadDir(rt.checkpoint.state.id), { recursive: true })
        await updateJson(this.checkpointPath(rt.checkpoint.state.id), () =>
          structuredClone(rt.checkpoint)
        )
      })
    return rt.persisting
  }

  private async moveToHistory(rt: UploadRuntime): Promise<void> {
    const { streams: omitted, ...rest } = rt.checkpoint.state
    void omitted
    const entry: FinishedUpload = {
      ...rest,
      partsSummary: {
        completed: rt.checkpoint.state.partsCompleted,
        total: rt.checkpoint.state.partsTotal
      }
    }
    await updateJson(this.historyPath(), (curr) => {
      const list = Array.isArray(curr) ? (curr as FinishedUpload[]) : []
      return [entry, ...list.filter((e) => e.id !== entry.id)].slice(0, MAX_HISTORY)
    })
    this.emit(rt)
    this.runtimes.delete(rt.checkpoint.state.id)
    rt.pool.close()
    await rm(this.uploadDir(rt.checkpoint.state.id), { recursive: true, force: true }).catch(() => {})
    emitHeadlessEvent('upload:history-changed')
  }

  private async restorePersistedUploads(): Promise<void> {
    const dir = this.uploadsRoot()
    const entries = await readdir(dir, { withFileTypes: true }).catch(() => [])
    for (const entry of entries) {
      if (!entry.isDirectory()) continue
      const cp = (await readJson(this.checkpointPath(entry.name)).catch(() => null)) as
        | UploadCheckpoint
        | null
      if (!cp || cp.version !== 1 || !cp.state?.id) continue
      if (cp.state.status === 'uploading' || cp.state.status === 'queued') {
        cp.state.status = 'paused'
        cp.state.pausedAt = cp.savedAt || Date.now()
        cp.state.queuedAt = undefined
      }
      cp.state.speedBytesPerSec = 0
      cp.state.streams = []
      for (const n of cp.state.networks) n.speedBytesPerSec = 0
      for (const p of cp.parts) {
        if (p.status === 'uploading') p.status = 'pending'
      }
      this.runtimes.set(cp.state.id, this.createRuntime(cp))
    }
  }
}
