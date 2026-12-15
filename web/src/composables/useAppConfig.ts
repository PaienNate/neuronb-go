import { ref, shallowRef, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { useI18n } from 'vue-i18n'
import {
  listApps,
  getPluginSchema,
  getAppSetting,
  saveAppSetting,
} from '@/client/sdk.gen'
import type { SchemaField } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import { shouldFieldShow } from '@/utils/schema'

export function useAppConfig(nodeName: () => string, pluginHint: () => string) {
  const { t } = useI18n()

  const isLoading = shallowRef(false)
  const isSubmitting = shallowRef(false)
  const fields = ref<SchemaField[]>([])
  const configForm = ref<Record<string, unknown>>({})
  const defaultConfigData = ref<Record<string, unknown>>({})

  function resolveDefaultValue(f: SchemaField, node: string): unknown {
    if (f.default !== undefined && f.default !== null) {
      if (typeof f.default === 'string') {
        return f.default
          .replace(/\$\{node-name\}/g, node)
          .replace(/\{client-id\}/g, node)
      }
      return f.default
    }
    if (f.type === 'bool') return false
    if (f.type === 'int') return undefined
    return ''
  }

  function buildDefaults(schemaFields: SchemaField[], node: string): Record<string, unknown> {
    const out: Record<string, unknown> = {}
    for (const f of schemaFields) {
      out[f.key] = resolveDefaultValue(f, node)
    }
    return out
  }

  async function loadConfig() {
    const node = nodeName()
    if (!node) return
    isLoading.value = true
    try {
      let plugin = pluginHint()
      if (!plugin) {
        const appsRes = await listApps()
        const match = appsRes.data?.nodes?.find((n) => n.name === node)
        plugin = match?.schema_name || match?.plugin || ''
      }
      if (!plugin) {
        ElMessage.error(`Cannot determine plugin for app "${node}"`)
        return
      }

      const [schemaRes, settingRes] = await Promise.all([
        getPluginSchema({ path: { name: plugin } }),
        getAppSetting({ path: { name: node } }),
      ])

      if (schemaRes.error) {
        showApiError(schemaRes.error)
        return
      }
      const loadedFields = schemaRes.data?.fields ?? []
      fields.value = loadedFields

      const defaults = buildDefaults(loadedFields, node)
      defaultConfigData.value = { ...defaults }

      const savedParams =
        !settingRes.error && settingRes.data?.configured ? settingRes.data.params : {}

      const merged: Record<string, unknown> = {}
      for (const f of loadedFields) {
        const val = savedParams[f.key]
        if (val === '' || val === undefined || val === null) {
          merged[f.key] = defaults[f.key]
        } else {
          merged[f.key] = val
        }
      }
      configForm.value = merged
    } finally {
      isLoading.value = false
    }
  }

  function resetToDefaults() {
    configForm.value = { ...defaultConfigData.value }
  }

  async function submitConfig(): Promise<boolean> {
    const node = nodeName()
    isSubmitting.value = true
    try {
      const payload: Record<string, unknown> = {}
      for (const f of fields.value) {
        // Keep hidden `invisible` default fields (e.g. AWS IoT port=8883, ssl=true)
        // while omitting conditionally disabled fields (e.g. ca/cert/key when ssl=false).
        const isInvisibleDefault = f.condition?.field === 'invisible'
        if (!isInvisibleDefault && !shouldFieldShow(f, configForm.value)) {
          continue
        }
        const val = configForm.value[f.key]
        if (val === '' || val === undefined || val === null) {
          if (f.attribute === 'optional' && f.default !== undefined) {
            payload[f.key] = defaultConfigData.value[f.key]
          }
          continue
        }
        payload[f.key] = val
      }

      const { data, error } = await saveAppSetting({
        path: { name: node },
        body: { params: payload },
      })
      if (error) {
        showApiError(error)
        return false
      }
      const warning = (data as { warning?: string } | undefined)?.warning
      if (warning) {
        ElMessage.warning({
          message: `配置已保存，但应用启动失败：${warning}`,
          duration: 6000,
          showClose: true,
        })
        return true
      }
      ElMessage.success(t('common.submitSuccess'))
      return true
    } finally {
      isSubmitting.value = false
    }
  }

  watch(nodeName, () => loadConfig(), { immediate: true })

  return {
    isLoading,
    isSubmitting,
    fields,
    configForm,
    defaultConfigData,
    resetToDefaults,
    submitConfig,
  }
}
