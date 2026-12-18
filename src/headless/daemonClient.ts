import { spawn } from 'node:child_process'
import { existsSync, readFileSync } from 'node:fs'
import { join, resolve } from 'node:path'

export class PlexoDaemonClient {
  readonly moduleRoot: string
  readonly coreUrl: string
  private baseUrl: string

  constructor(options: { baseUrl?: string; coreUrl?: string; moduleRoot?: string } = {}) {
    this.moduleRoot = options.moduleRoot ?? resolve(__dirname, '..', '..')
    this.coreUrl = options.coreUrl ?? process.env['PLEXO_CORE_URL'] ?? 'http://127.0.0.1:11440'
    this.baseUrl =
      options.baseUrl ?? process.env['PLEXO_URL'] ?? `http://127.0.0.1:${this.readPortFile() ?? 11465}`
  }

  private readPortFile(): number | null {
    const candidates = [
      process.env['PLEXO_PORT_FILE'],
      join(this.moduleRoot, 'logs', 'plexo.port')
    ].filter((p): p is string => Boolean(p))
    for (const p of candidates) {
      if (!existsSync(p)) continue
      const n = Number(readFileSync(p, 'utf8').trim())
      if (Number.isInteger(n) && n > 0 && n <= 65535) return n
    }
    return null
  }

  async isHealthy(timeoutMs = 1500): Promise<boolean> {
    const port = this.readPortFile()
    if (port) this.baseUrl = `http://127.0.0.1:${port}`
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), timeoutMs)
    try {
      const res = await fetch(`${this.baseUrl}/health`, { signal: controller.signal })
      if (!res.ok) return false
      const json = (await res.json()) as { ok?: boolean }
      return json.ok === true
    } catch {
      return false
    } finally {
      clearTimeout(timer)
    }
  }

  async ensureRunning(): Promise<string> {
    if (await this.isHealthy()) return this.baseUrl

    // Try waking via Core supervisor first so Core owns the lifecycle.
    try {
      const ctrl = new AbortController()
      const timer = setTimeout(() => ctrl.abort(), 25_000)
      const res = await fetch(`${this.coreUrl}/v1/services/plexo/ensure`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: '{}',
        signal: ctrl.signal
      })
      clearTimeout(timer)
      if (res.ok) {
        const data = (await res.json()) as { endpoint_url?: string }
        if (data.endpoint_url) this.baseUrl = data.endpoint_url.replace(/\/+$/, '')
        if (await this.isHealthy()) return this.baseUrl
      }
    } catch {
      // Core not running — spawn standalone daemon directly.
    }

    const daemonScript = join(this.moduleRoot, 'out-headless', 'headless', 'daemon.js')
    const dataDir =
      process.env['PLEXO_USER_DATA'] ||
      resolve(this.moduleRoot, '..', '..', 'workspaces', 'plexo', 'data')
    const portFile = join(this.moduleRoot, 'logs', 'plexo.port')
    const pidFile = join(this.moduleRoot, 'logs', 'plexo.pid')
    const idleExitSec = process.env['PLEXO_IDLE_EXIT_SEC'] || '60'

    const child = spawn(
      process.execPath,
      [
        daemonScript,
        '--data-dir',
        dataDir,
        '--port-file',
        portFile,
        '--pid-file',
        pidFile,
        '--idle-exit-sec',
        idleExitSec
      ],
      {
        cwd: this.moduleRoot,
        detached: true,
        stdio: 'ignore',
        windowsHide: true
      }
    )
    child.unref()

    const deadline = Date.now() + 20_000
    while (Date.now() < deadline) {
      if (await this.isHealthy(1000)) return this.baseUrl
      await new Promise((r) => setTimeout(r, 250))
    }
    throw new Error('Timed out waiting for plexo headless daemon to become healthy')
  }

  async request<T = unknown>(
    method: string,
    path: string,
    body?: unknown,
    autoEnsure = true
  ): Promise<T> {
    if (autoEnsure) await this.ensureRunning()
    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined
    })
    const text = await res.text()
    let parsed: unknown
    try {
      parsed = text ? JSON.parse(text) : {}
    } catch {
      parsed = { raw: text }
    }
    if (!res.ok) {
      const errMsg =
        typeof parsed === 'object' && parsed !== null && 'error' in parsed
          ? String((parsed as { error: unknown }).error)
          : `HTTP ${res.status}: ${text}`
      throw new Error(errMsg)
    }
    return parsed as T
  }
}
