import type { SchemaField } from '@/client/types.gen'

export const RUNNING_STATE = {
  INIT: 1,
  READY: 2,
  RUNNING: 3,
  STOPPED: 4,
} as const

export const LINK_STATE = {
  DISCONNECTED: 0,
  CONNECTED: 1,
} as const

/**
 * Evaluate Neuron schema conditional visibility (supports `value`, `values`, and `regex`).
 */
export function shouldFieldShow(field: SchemaField, formData: Record<string, unknown>): boolean {
  const cond = field.condition
  if (!cond || !cond.field) {
    return true
  }
  if (cond.field === 'invisible') {
    return false
  }
  const currentVal = formData[cond.field]
  if (cond.regex) {
    try {
      return new RegExp(cond.regex).test(String(currentVal ?? ''))
    } catch {
      return true
    }
  }
  if (Array.isArray(cond.values) && cond.values.length > 0) {
    return cond.values.some((v) => v === currentVal)
  }
  return currentVal === cond.value
}

export function upperFirstLetter(str: string): string {
  if (!str) return ''
  return str.charAt(0).toUpperCase() + str.slice(1)
}

export function localizedSchemaField(field: SchemaField, prop: 'name' | 'description', locale: string): string {
  if (locale === 'zh') {
    if (prop === 'name') return field.name_zh || field.name
    return field.description_zh || field.description || ''
  }
  return prop === 'name' ? field.name : field.description || ''
}

/**
 * Simple lightweight SHA-256 hex digest (first 32 chars) for uploaded file preview,
 * avoiding heavy crypto polyfills while preserving Neuron's file preview UX.
 */
export async function digestPreviewHex(bytes: Uint8Array): Promise<string> {
  if (window.crypto?.subtle) {
    const hashBuf = await window.crypto.subtle.digest('SHA-256', bytes.buffer as ArrayBuffer)
    return Array.from(new Uint8Array(hashBuf))
      .map((b) => b.toString(16).padStart(2, '0'))
      .join('')
      .slice(0, 32)
  }
  let hash = 2166136261
  for (let i = 0; i < bytes.length; i++) {
    hash ^= bytes[i]
    hash = Math.imul(hash, 16777619)
  }
  return (hash >>> 0).toString(16).padStart(8, '0')
}

export function bytesToBase64(bytes: Uint8Array): string {
  let binary = ''
  const chunkSize = 0x8000
  for (let i = 0; i < bytes.length; i += chunkSize) {
    binary += String.fromCharCode(...bytes.subarray(i, i + chunkSize))
  }
  return btoa(binary)
}
