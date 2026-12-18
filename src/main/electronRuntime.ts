import { createRequire } from 'node:module'
import { createCipheriv, createDecipheriv, randomBytes } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs'
import { homedir, tmpdir } from 'node:os'
import { dirname, join, resolve } from 'node:path'

export const isElectron = Boolean(process.versions.electron)

export interface HeadlessConfig {
  dataDir?: string
  downloadsDir?: string
  onEvent?: (channel: string, ...args: unknown[]) => void
}

let headlessDataDir = process.env['PLEXO_USER_DATA'] || join(homedir(), '.plexo')
let headlessDownloadsDir = process.env['PLEXO_DOWNLOADS_DIR'] || join(homedir(), 'Downloads')
let headlessEventListener: ((channel: string, ...args: unknown[]) => void) | undefined
const headlessQuitHandlers: Array<(event: unknown, code: number) => void> = []

export function setHeadlessRuntimeConfig(config: HeadlessConfig): void {
  if (config.dataDir) headlessDataDir = resolve(config.dataDir)
  if (config.downloadsDir) headlessDownloadsDir = resolve(config.downloadsDir)
  if (config.onEvent) headlessEventListener = config.onEvent
}

export function emitHeadlessEvent(channel: string, ...args: unknown[]): void {
  headlessEventListener?.(channel, ...args)
}

export function notifyHeadlessQuit(code = 0): void {
  for (const handler of headlessQuitHandlers) {
    try {
      handler({}, code)
    } catch {
      // Best-effort cleanup hook
    }
  }
}

interface ElectronModuleSubset {
  app: {
    isPackaged: boolean
    getPath(name: string): string
    getVersion(): string
    getAppPath(): string
    getPreferredSystemLanguages(): string[]
    on(event: string, listener: (...args: unknown[]) => void): void
  }
  safeStorage: {
    isEncryptionAvailable(): boolean
    getSelectedStorageBackend(): string
    encryptString(plainText: string): Buffer
    decryptString(encrypted: Buffer): string
  }
  Notification: {
    isSupported(): boolean
    new (options: { title: string; body: string }): {
      on(event: string, listener: () => void): void
      show(): void
    }
  }
  powerSaveBlocker: {
    start(type: 'prevent-app-suspension' | 'prevent-display-sleep'): number
    stop(id: number): void
  }
  shell: {
    showItemInFolder(fullPath: string): void
    openPath(fullPath: string): Promise<string>
  }
  nativeTheme: {
    shouldUseDarkColors: boolean
    themeSource: string
  }
}

let cachedElectron: ElectronModuleSubset | null = null
function loadElectron(): ElectronModuleSubset {
  if (!cachedElectron) {
    const req = createRequire(__filename)
    cachedElectron = req('electron') as ElectronModuleSubset
  }
  return cachedElectron
}

function repoRoot(): string {
  // Works from src/main/electronRuntime.ts and out-headless/main/electronRuntime.js
  const candidate = resolve(__dirname, '..', '..')
  if (existsSync(join(candidate, 'package.json'))) return candidate
  return process.cwd()
}

let cachedVersion: string | null = null
function readPackageVersion(): string {
  if (cachedVersion) return cachedVersion
  try {
    const raw = readFileSync(join(repoRoot(), 'package.json'), 'utf8')
    const parsed = JSON.parse(raw) as { version?: unknown }
    cachedVersion = typeof parsed.version === 'string' ? parsed.version : '1.0.0'
  } catch {
    cachedVersion = '1.0.0'
  }
  return cachedVersion
}

let cachedKey: Buffer | null = null
function secretKey(): Buffer {
  if (cachedKey) return cachedKey
  const keyPath = join(headlessDataDir, '.secret.key')
  if (existsSync(keyPath)) {
    const raw = readFileSync(keyPath)
    if (raw.length === 32) {
      cachedKey = raw
      return cachedKey
    }
  }
  mkdirSync(dirname(keyPath), { recursive: true })
  const key = randomBytes(32)
  writeFileSync(keyPath, key, { mode: 0o600 })
  cachedKey = key
  return cachedKey
}

const SEAL_MAGIC = Buffer.from('PX1')

export const runtimeApp: ElectronModuleSubset['app'] = isElectron
  ? loadElectron().app
  : {
      isPackaged: false,
      getPath(name: string): string {
        if (name === 'userData') return headlessDataDir
        if (name === 'downloads') return headlessDownloadsDir
        if (name === 'home') return homedir()
        if (name === 'temp') return tmpdir()
        return headlessDataDir
      },
      getVersion(): string {
        return readPackageVersion()
      },
      getAppPath(): string {
        return repoRoot()
      },
      getPreferredSystemLanguages(): string[] {
        const locale = Intl.DateTimeFormat().resolvedOptions().locale
        return locale ? [locale] : ['en']
      },
      on(event: string, listener: (...args: unknown[]) => void): void {
        if (event === 'quit') {
          headlessQuitHandlers.push(listener as (event: unknown, code: number) => void)
        }
      }
    }

export const runtimeSafeStorage: ElectronModuleSubset['safeStorage'] = isElectron
  ? loadElectron().safeStorage
  : {
      isEncryptionAvailable(): boolean {
        return true
      },
      getSelectedStorageBackend(): string {
        return 'plexo-aes256gcm'
      },
      encryptString(plainText: string): Buffer {
        const key = secretKey()
        const iv = randomBytes(12)
        const cipher = createCipheriv('aes-256-gcm', key, iv)
        const ciphertext = Buffer.concat([cipher.update(plainText, 'utf8'), cipher.final()])
        const tag = cipher.getAuthTag()
        return Buffer.concat([SEAL_MAGIC, iv, tag, ciphertext])
      },
      decryptString(encrypted: Buffer): string {
        if (
          encrypted.length < SEAL_MAGIC.length + 12 + 16 ||
          !encrypted.subarray(0, SEAL_MAGIC.length).equals(SEAL_MAGIC)
        ) {
          throw new Error('Invalid sealed payload')
        }
        const key = secretKey()
        const ivStart = SEAL_MAGIC.length
        const tagStart = ivStart + 12
        const dataStart = tagStart + 16
        const iv = encrypted.subarray(ivStart, tagStart)
        const tag = encrypted.subarray(tagStart, dataStart)
        const ciphertext = encrypted.subarray(dataStart)
        const decipher = createDecipheriv('aes-256-gcm', key, iv)
        decipher.setAuthTag(tag)
        return Buffer.concat([decipher.update(ciphertext), decipher.final()]).toString('utf8')
      }
    }

export const runtimeNotification: ElectronModuleSubset['Notification'] = isElectron
  ? loadElectron().Notification
  : (class HeadlessNotification {
      static isSupported(): boolean {
        return false
      }
      constructor(private readonly options: { title: string; body: string }) {}
      on(_event: string, _listener: () => void): void {}
      show(): void {
        emitHeadlessEvent('notification', this.options)
      }
    } as unknown as ElectronModuleSubset['Notification'])

export const runtimePowerSaveBlocker: ElectronModuleSubset['powerSaveBlocker'] = isElectron
  ? loadElectron().powerSaveBlocker
  : {
      start: () => 1,
      stop: () => {}
    }

export const runtimeShell: ElectronModuleSubset['shell'] = isElectron
  ? loadElectron().shell
  : {
      showItemInFolder: () => {},
      openPath: async () => ''
    }

export const runtimeNativeTheme: ElectronModuleSubset['nativeTheme'] = isElectron
  ? loadElectron().nativeTheme
  : {
      shouldUseDarkColors: false,
      themeSource: 'light'
    }
