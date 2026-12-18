/**
 * Lightweight client for the local Jarvis-Core supervisor (`127.0.0.1:11440`).
 * Registers each active download/upload job as a `managed-worker` lease so Core
 * and any master agent can monitor active transfers, prevent premature idle eviction,
 * and kill dead/stuck tasks cleanly. Gracefully no-ops if Core is not running.
 */
export class CoreLeaseClient {
  private readonly leasesByJob = new Map<string, string>()
  private heartbeatTimer: NodeJS.Timeout | null = null
  private coreReachable: boolean | null = null

  constructor(
    private readonly coreUrl = process.env['PLEXO_CORE_URL'] || 'http://127.0.0.1:11440',
    private readonly modulePort: number
  ) {}

  getLeaseId(jobId: string): string | undefined {
    return this.leasesByJob.get(jobId)
  }

  activeLeaseCount(): number {
    return this.leasesByJob.size
  }

  private async postJson(path: string, body: unknown, timeoutMs = 2500): Promise<Record<string, unknown> | null> {
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), timeoutMs)
    try {
      const res = await fetch(`${this.coreUrl}${path}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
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

  async acquireJobLease(params: {
    jobId: string
    direction: 'download' | 'upload'
    kind: string
  }): Promise<string | undefined> {
    if (this.leasesByJob.has(params.jobId)) {
      return this.leasesByJob.get(params.jobId)
    }
    const res = await this.postJson('/v1/runtime/acquire', {
      module: 'plexo',
      engine: 'managed-worker',
      model: `transfer:${params.direction}:${params.kind}:${params.jobId}`,
      domain: 'network-transfer',
      port: this.modulePort,
      endpoint_url: `http://127.0.0.1:${this.modulePort}/api/v1/transfers/${params.jobId}`,
      unload_url: `http://127.0.0.1:${this.modulePort}/api/v1/transfers/${params.jobId}/cancel`,
      worker_pid: process.pid,
      ram_est_mb: 64,
      vram_est_mb: 0,
      restorable: false,
      ttl_sec: 90
    })
    const leaseId = typeof res?.['lease_id'] === 'string' ? res['lease_id'] : undefined
    if (leaseId) {
      this.leasesByJob.set(params.jobId, leaseId)
      this.ensureHeartbeatLoop()
    }
    return leaseId
  }

  async releaseJobLease(jobId: string): Promise<void> {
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
