<script setup lang="ts">
import { shallowRef, useTemplateRef, watch } from 'vue'
import { ElMessage } from 'element-plus'
import { Upload } from '@element-plus/icons-vue'
import { useI18n } from 'vue-i18n'
import { importGlobalApps } from '@/client/sdk.gen'
import type { ExportedApp } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import JsonCodeEditor from '@/components/JsonCodeEditor.vue'

const visible = defineModel<boolean>({ required: true })

const emit = defineEmits<{
  imported: []
}>()

const { t } = useI18n()
const fileInputRef = useTemplateRef<HTMLInputElement>('fileInputRef')
const jsonText = shallowRef('')
const replaceMode = shallowRef(false)
const isSubmitting = shallowRef(false)

watch(visible, (open) => {
  if (open) {
    jsonText.value = ''
    replaceMode.value = false
  }
})

function triggerFilePick() {
  fileInputRef.value?.click()
}

async function handleFileChange(event: Event) {
  const input = event.target as HTMLInputElement
  const file = input.files?.[0]
  if (!file) return
  try {
    jsonText.value = await file.text()
  } finally {
    input.value = ''
  }
}

async function handleSubmit() {
  const raw = jsonText.value.trim()
  if (!raw) {
    ElMessage.warning(t('config.invalidJsonError'))
    return
  }
  let parsed: { version?: string; exported_at?: string; apps?: ExportedApp[] }
  try {
    parsed = JSON.parse(raw)
  } catch {
    ElMessage.error(t('config.invalidJsonError'))
    return
  }
  if (!parsed || !Array.isArray(parsed.apps)) {
    ElMessage.error(t('config.invalidJsonError'))
    return
  }

  isSubmitting.value = true
  try {
    const { data, error } = await importGlobalApps({
      body: {
        version: parsed.version,
        exported_at: parsed.exported_at,
        apps: parsed.apps,
        replace: replaceMode.value,
      },
    })
    if (error) {
      showApiError(error)
      return
    }
    const created = data?.created ?? 0
    const updated = data?.updated ?? 0
    ElMessage.success(t('config.importSummary', { created, updated }))
    if (data?.warnings && data.warnings.length > 0) {
      ElMessage.warning({
        message: data.warnings.join('; '),
        duration: 6000,
      })
    }
    visible.value = false
    emit('imported')
  } finally {
    isSubmitting.value = false
  }
}
</script>

<template>
  <el-dialog
    v-model="visible"
    :width="680"
    class="common-dialog"
    :title="$t('config.importConfig')"
    destroy-on-close
  >
    <div class="import-toolbar">
      <input
        ref="fileInputRef"
        type="file"
        accept=".json,application/json"
        class="hidden-file-input"
        @change="handleFileChange"
      />
      <el-button size="small" :icon="Upload" @click="triggerFilePick">
        {{ $t('config.importUploadFile') }}
      </el-button>

      <div class="replace-wrap">
        <el-switch v-model="replaceMode" size="small" :active-text="$t('config.importReplaceMode')" />
        <span class="replace-tip">{{ $t('config.importReplaceTip') }}</span>
      </div>
    </div>

    <div class="editor-label">{{ $t('config.importJsonLabel') }}</div>
    <JsonCodeEditor
      v-model="jsonText"
      :min-height="220"
      placeholder='{"version": "1.0", "apps": [...]}'
    />

    <template #footer>
      <span class="dialog-footer">
        <el-button type="primary" size="small" :loading="isSubmitting" @click="handleSubmit">
          {{ $t('common.submit') }}
        </el-button>
        <el-button size="small" @click="visible = false">{{ $t('common.cancel') }}</el-button>
      </span>
    </template>
  </el-dialog>
</template>

<style lang="scss" scoped>
.import-toolbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 14px;
}

.hidden-file-input {
  display: none;
}

.replace-wrap {
  display: flex;
  align-items: center;
  gap: 8px;
}

.replace-tip {
  font-size: 12px;
  color: #909399;
}

.editor-label {
  font-size: 13px;
  color: #606266;
  margin-bottom: 6px;
}
</style>
