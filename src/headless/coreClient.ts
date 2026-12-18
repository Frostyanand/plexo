/**
 * Lightweight client for the local Jarvis-Core supervisor (`127.0.0.1:11440`).
 * Registers each active download/upload job as a `managed-worker` lease so Core
 * and any master agent can monitor active transfers, prevent premature idle eviction,
 * and kill dead/stuck tasks cleanly. Gracefully no-ops if Core is not running.
 */
export class CoreLeaseClient {
  private readonly leasesByJob = new Map<string, string>()
  private readonly pendingAcquires = new Map<string, Promise<string | undefined>>()
  private readonly cancelledBeforeAcquire = new Set<string>()
  private readonly lastAcquireAttemptAt = new Map<string, number>()
  private heartbeatTimer: NodeJS.Timeout | null = null
  private coreReachable: boolean | null = null
  private lastTouchAt = 0

  constructor(
    private readonly coreUrl = process.env['PLEXO_CORE_URL'] || 'http://127.0.0.1:11440',
    private readonly modulePort: number
  ) {}

  getLeaseId(jobId: string): string | undefined {
    return this.leasesByJob.get(jobId)
  }

  activeLeaseCount(): number {
    return this.leasesByJob.size + this.pendingAcquires.size
  }

  private async requestJson(
    method: 'GET' | 'POST',
    path: string,
    body?: unknown,
    timeoutMs = 15_000
  ): Promise<Record<string, unknown> | null> {
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), timeoutMs)
    try {
      const res = await fetch(`${this.coreUrl}${path}`, {
        method,
        headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
        body: body !== undefined ? JSON.stringify(body) : undefined,
        signal: controller.signal
      })
      this.coreReachable = true
      if (!res.ok) return null
      return (await res.json()) as Record<string, unknown>
    } catch {
      this.coreReachable = false
      return null
    } finally {
      clearTimeout(timer)
    }
  }

  private postJson(path: string, body: unknown, timeoutMs = 15_000): Promise<Record<string, unknown> | null> {
    return this.requestJson('POST', path, body, timeoutMs)
  }

  private async findExistingCoreLease(modelName: string): Promise<string | undefined> {
    const res = await this.requestJson('GET', '/v1/leases', undefined, 5000)
    const leases = Array.isArray(res?.['leases'])
      ? (res['leases'] as Array<{ module?: string; model?: string; lease_id?: string }>)
      : []
    return leases.find((l) => l.module === 'plexo' && l.model === modelName)?.lease_id
  }

  async acquireJobLease(params: {
    jobId: string
    direction: 'download' | 'upload'
    kind: string
  }): Promise<string | undefined> {
    const existing = this.leasesByJob.get(params.jobId)
    if (existing) return existing
    const inFlight = this.pendingAcquires.get(params.jobId)
    if (inFlight) return inFlight

    const lastAttempt = this.lastAcquireAttemptAt.get(params.jobId) ?? 0
    if (Date.now() - lastAttempt < 5000) return undefined
    this.lastAcquireAttemptAt.set(params.jobId, Date.now())

    this.cancelledBeforeAcquire.delete(params.jobId)
    const modelName = `transfer:${params.direction}:${params.kind}:${params.jobId}`
    const promise = (async () => {
      try {
        let leaseId = await this.findExistingCoreLease(modelName)
        if (!leaseId) {
          const res = await this.postJson('/v1/runtime/acquire', {
            module: 'plexo',
            engine: 'managed-worker',
            model: modelName,
            domain: 'network-transfer',
            port: this.modulePort,
            endpoint_url: `http://127.0.0.1:${this.modulePort}/api/v1/transfers/${params.jobId}`,
            unload_url: `http://127.0.0.1:${this.modulePort}/api/v1/transfers/${params.jobId}/cancel`,
            worker_pid: process.pid,
            ram_est_mb: 0,
            min_ram_mb: 0,
            vram_est_mb: 0,
            restorable: false,
            ttl_sec: 300
          })
          leaseId = typeof res?.['lease_id'] === 'string' ? res['lease_id'] : undefined
        }
        if (leaseId) {
          if (this.cancelledBeforeAcquire.has(params.jobId)) {
            this.cancelledBeforeAcquire.delete(params.jobId)
            await this.postJson('/v1/runtime/release', { lease_id: leaseId, unload: false })
            return undefined
          }
          this.leasesByJob.set(params.jobId, leaseId)
          this.ensureHeartbeatLoop()
        }
        return leaseId
      } finally {
        this.pendingAcquires.delete(params.jobId)
      }
    })()

    this.pendingAcquires.set(params.jobId, promise)
    return promise
  }

  async releaseJobLease(jobId: string): Promise<void> {
    this.cancelledBeforeAcquire.add(jobId)
    const inFlight = this.pendingAcquires.get(jobId)
    if (inFlight) {
      await inFlight.catch(() => {})
    }
    const leaseId = this.leasesByJob.get(jobId)
    if (!leaseId) return
    this.leasesByJob.delete(jobId)
    if (this.leasesByJob.size === 0 && this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer)
      this.heartbeatTimer = null
    }
    // unload: false prevents Core from killing the shared daemon PID when a single task ends.
    await this.postJson('/v1/runtime/release', {
      lease_id: leaseId,
      unload: false
    })
  }

  async touchService(): Promise<void> {
    if (this.coreReachable === false) return
    const now = Date.now()
    if (now - this.lastTouchAt < 10_000) return
    this.lastTouchAt = now
    await this.postJson('/v1/services/plexo/touch', {})
  }

  async releaseAll(): Promise<void> {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer)
      this.heartbeatTimer = null
    }
    const entries = [...this.leasesByJob.entries()]
    this.leasesByJob.clear()
    await Promise.allSettled(
      entries.map(([, leaseId]) =>
        this.postJson('/v1/runtime/release', { lease_id: leaseId, unload: false })
      )
    )
  }

  private ensureHeartbeatLoop(): void {
    if (this.heartbeatTimer) return
    this.heartbeatTimer = setInterval(() => {
      void this.sendHeartbeats()
    }, 25_000)
    this.heartbeatTimer.unref()
  }

  private async sendHeartbeats(): Promise<void> {
    if (this.leasesByJob.size === 0) return
    await Promise.allSettled([
      this.postJson('/v1/services/plexo/touch', {}),
      ...[...this.leasesByJob.values()].map((leaseId) =>
        this.postJson('/v1/runtime/heartbeat', { lease_id: leaseId })
      )
    ])
  }
}
