import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { join, resolve } from 'node:path'
import i18next, { type TOptions } from 'i18next'
import {
  FALLBACK_LANGUAGE,
  i18nextResources,
  normalizeLocaleMap,
  resolveLanguage,
  type LocaleResource
} from '../shared/i18n'
import { isElectron } from './electronRuntime'

interface I18nExports {
  resolveMainLanguage(preferred: readonly string[]): string
  initMainI18n(language: string): Promise<string>
  changeMainLanguage(language: string): Promise<string>
  tMain(key: string, options?: TOptions): string
}

let electronI18n: I18nExports | null = null
function loadElectronI18n(): I18nExports {
  if (!electronI18n) {
    const req = createRequire(__filename)
    electronI18n = req('./i18n') as I18nExports
  }
  return electronI18n
}

function loadLocalesFromDisk(): Record<string, LocaleResource> {
  const candidates = [
    resolve(__dirname, '..', 'locales'),
    resolve(__dirname, '..', '..', 'src', 'locales')
  ]
  const dir = candidates.find((p) => existsSync(p))
  if (!dir) return {}
  const modules: Record<string, LocaleResource> = {}
  for (const file of readdirSync(dir)) {
    if (!file.endsWith('.json')) continue
    try {
      const parsed = JSON.parse(readFileSync(join(dir, file), 'utf8')) as LocaleResource
      modules[`../locales/${file}`] = parsed
    } catch {
      // Ignore malformed locale
    }
  }
  return normalizeLocaleMap(modules)
}

const resources = isElectron ? {} : loadLocalesFromDisk()
const availableCodes = Object.keys(resources)
const headlessI18n = i18next.createInstance()

export function resolveMainLanguage(preferred: readonly string[]): string {
  if (isElectron) return loadElectronI18n().resolveMainLanguage(preferred)
  return resolveLanguage(preferred, availableCodes)
}

export async function initMainI18n(language: string): Promise<string> {
  if (isElectron) return loadElectronI18n().initMainI18n(language)
  const resolved = resolveMainLanguage([language])
  if (!headlessI18n.isInitialized) {
    await headlessI18n.init({
      lng: resolved,
      fallbackLng: FALLBACK_LANGUAGE,
      resources: i18nextResources(resources),
      interpolation: { escapeValue: false }
    })
  } else if (headlessI18n.language !== resolved) {
    await headlessI18n.changeLanguage(resolved)
  }
  return resolved
}

export function tMain(key: string, options?: TOptions): string {
  if (isElectron) return loadElectronI18n().tMain(key, options)
  if (!headlessI18n.isInitialized) return key
  return options ? headlessI18n.t(key, options) : headlessI18n.t(key)
}
