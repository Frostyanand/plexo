import { createReadStream } from 'node:fs'
import type { IncomingMessage } from 'node:http'
import type { Readable } from 'node:stream'
import { URL } from 'node:url'
import type { NetworkInterfaceInfo, ProxyConfig } from '../../shared/types'
import { ConnectionError, StreamConnection } from '../../main/network/routes'

export interface HttpResponseResult {
  status: number
  headers: Record<string, string>
  body: Buffer
  text: string
  json<T = unknown>(): T
}

function normalizeHeaders(raw: IncomingMessage['headers']): Record<string, string> {
  const out: Record<string, string> = {}
  for (const [k, v] of Object.entries(raw)) {
    if (v === undefined) continue
    out[k.toLowerCase()] = Array.isArray(v) ? v.join(', ') : v
  }
  return out
}

export class RoutedHttpPool {
  private readonly connections = new Map<string, StreamConnection>()

  constructor(
    private readonly lookupNetwork: (id: string) => NetworkInterfaceInfo | undefined,
    private readonly lookupProxy: (id: string) => ProxyConfig | undefined,
    private readonly timeoutMs = 45_000,
    private readonly connectTimeoutMs = 15_000
  ) {}

  connectionFor(networkId: string): StreamConnection {
    let conn = this.connections.get(networkId)
    if (!conn) {
      conn = new StreamConnection(() => this.lookupNetwork(networkId), {
        timeoutMs: this.timeoutMs,
        connectTimeoutMs: this.connectTimeoutMs,
        proxy: () => this.lookupProxy(networkId)
      })
      this.connections.set(networkId, conn)
    }
    return conn
  }

  reconnect(networkId?: string): void {
    if (networkId) {
      this.connections.get(networkId)?.reconnect()
      return
    }
    for (const conn of this.connections.values()) conn.reconnect()
  }

  close(): void {
    for (const conn of this.connections.values()) conn.close()
    this.connections.clear()
  }

  async send(
    networkId: string,
    url: string,
    options: {
      method?: string
      headers?: Record<string, string>
      body?: Buffer | string | (() => Readable)
      signal?: AbortSignal
      throttle?: (bytes: number) => number
      onBytesWritten?: (delta: number, totalWritten: number) => void
      maxRedirects?: number
    } = {}
  ): Promise<HttpResponseResult> {
    const maxRedirects = options.maxRedirects ?? 5
    let current = new URL(url)
    for (let hop = 0; hop <= maxRedirects; hop++) {
      const conn = this.connectionFor(networkId)
      const bodyPayload =
        typeof options.body === 'string' ? Buffer.from(options.body, 'utf8') : options.body
      const headers = { ...(options.headers ?? {}) }
      if (Buffer.isBuffer(bodyPayload) && !headers['content-length'] && !headers['Content-Length']) {
        headers['Content-Length'] = String(bodyPayload.length)
      }

      const { res } = await conn.sendRequest(current, {
        method: options.method ?? 'GET',
        headers,
        body: bodyPayload,
        signal: options.signal,
        throttle: options.throttle,
        onBytesWritten: options.onBytesWritten
      })

      const status = res.statusCode ?? 0
      const resHeaders = normalizeHeaders(res.headers)
      if (status >= 300 && status < 400 && status !== 308 && resHeaders['location']) {
        res.resume()
        if (hop === maxRedirects) throw new Error(`Too many redirects for ${url}`)
        current = new URL(resHeaders['location'], current)
        continue
      }

      const chunks: Buffer[] = []
      for await (const chunk of res) {
        chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk))
      }
      const body = Buffer.concat(chunks)
      return {
        status,
        headers: resHeaders,
        body,
        get text() {
          return body.toString('utf8')
        },
        json<T = unknown>() {
          return JSON.parse(body.toString('utf8')) as T
        }
      }
    }
    throw new Error('Redirect loop exceeded')
  }

  /**
   * Streams a byte range `[start, end]` from `filePath` over `networkId`.
   */
  async sendFileSlice(
    networkId: string,
    url: string,
    filePath: string,
    start: number,
    end: number,
    options: {
      method?: string
      headers?: Record<string, string>
      signal?: AbortSignal
      throttle?: (bytes: number) => number
      onBytesWritten?: (delta: number, totalWritten: number) => void
    } = {}
  ): Promise<HttpResponseResult> {
    const length = end >= start ? end - start + 1 : 0
    const headers: Record<string, string> = {
      ...(options.headers ?? {}),
      'Content-Length': String(length)
    }
    const bodyFactory = (): Readable =>
      length === 0 ? ReadableEmpty() : createReadStream(filePath, { start, end })
    return this.send(networkId, url, {
      method: options.method ?? 'PUT',
      headers,
      body: length === 0 ? Buffer.alloc(0) : bodyFactory,
      signal: options.signal,
      throttle: options.throttle,
      onBytesWritten: options.onBytesWritten
    })
  }
}

function ReadableEmpty(): Readable {
  const { Readable: NodeReadable } = require('node:stream') as typeof import('node:stream')
  return NodeReadable.from([])
}

export function isConnectionLevelError(error: unknown): boolean {
  if (error instanceof ConnectionError) return true
  const msg = error instanceof Error ? error.message : String(error)
  return /ECONN|ENET|EHOST|ETIMEDOUT|EPIPE|stalled|socket hang up|not connected/i.test(msg)
}

export class HttpUploadError extends Error {
  constructor(
    readonly status: number,
    readonly bodyText: string,
    readonly retryAfterMs: number | null = null
  ) {
    super(`HTTP ${status}: ${bodyText.slice(0, 300)}`)
  }

  get transient(): boolean {
    return [408, 429, 500, 502, 503, 504].includes(this.status)
  }
}
