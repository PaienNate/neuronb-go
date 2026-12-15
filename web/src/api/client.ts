import { ElMessage } from 'element-plus'
import { client } from '@/client/client.gen'
import type { ErrorModelReadable } from '@/client/types.gen'

/**
 * Configure Hey API fetch client so relative sub-path mounts (e.g. /northbound/)
 * work automatically without hardcoding a backend prefix.
 */
export function initApiClient() {
  const path = window.location.pathname.replace(/\/index\.html$/, '').replace(/\/+$/, '')
  client.setConfig({
    baseUrl: path,
  })
}

export function extractErrorMessage(err: unknown, fallback = 'Request failed'): string {
  if (!err) return fallback
  if (typeof err === 'string') return err
  const model = err as Partial<ErrorModelReadable>
  if (model.detail) return model.detail
  if (model.errors && model.errors.length > 0 && model.errors[0]?.message) {
    return model.errors[0].message
  }
  if (model.title) return model.title
  if (err instanceof Error) return err.message
  return fallback
}

export function showApiError(err: unknown, fallback = 'Request failed') {
  ElMessage.error(extractErrorMessage(err, fallback))
}
