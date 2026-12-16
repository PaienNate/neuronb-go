<script setup lang="ts">
import { reactive, shallowRef, watch, useTemplateRef } from 'vue'
import { ElMessage, type FormInstance, type FormRules } from 'element-plus'
import { useI18n } from 'vue-i18n'
import { writeTag } from '@/client/sdk.gen'
import { showApiError } from '@/api/client'

const visible = defineModel<boolean>({ required: true })

const props = defineProps<{
  source: string
  group: string
  tagName: string
  currentValue: unknown
}>()

const emit = defineEmits<{
  written: []
}>()

const { t } = useI18n()
const formRef = useTemplateRef<FormInstance>('formRef')
const isSubmitting = shallowRef(false)

const form = reactive({
  rawValue: '',
})

const rules: FormRules = {
  rawValue: [{ required: true, message: () => t('common.pleaseEnter'), trigger: 'blur' }],
}

watch(visible, (open) => {
  if (open) {
    if (props.currentValue === undefined || props.currentValue === null) {
      form.rawValue = ''
    } else if (typeof props.currentValue === 'object') {
      form.rawValue = JSON.stringify(props.currentValue)
    } else {
      form.rawValue = String(props.currentValue)
    }
    formRef.value?.clearValidate()
  }
})

function parseValue(raw: string): unknown {
  const trimmed = raw.trim()
  if (trimmed === 'true') return true
  if (trimmed === 'false') return false
  if (trimmed !== '' && !Number.isNaN(Number(trimmed))) {
    return Number(trimmed)
  }
  if ((trimmed.startsWith('{') && trimmed.endsWith('}')) || (trimmed.startsWith('[') && trimmed.endsWith(']'))) {
    try {
      return JSON.parse(trimmed)
    } catch {
      return raw
    }
  }
  return raw
}

async function handleSubmit() {
  const valid = await formRef.value?.validate().catch(() => false)
  if (!valid) return

  isSubmitting.value = true
  try {
    const { error } = await writeTag({
      body: {
        node: props.source,
        group: props.group,
        tag: props.tagName,
        value: parseValue(form.rawValue),
      },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('monitoring.writeSuccess'))
    visible.value = false
    emit('written')
  } finally {
    isSubmitting.value = false
  }
}
</script>

<template>
  <el-dialog
    v-model="visible"
    :width="480"
    class="common-dialog"
    :title="$t('monitoring.writeTitle')"
    destroy-on-close
  >
    <div class="write-meta">
      <el-tag size="small" type="info">{{ props.source }}</el-tag>
      <span class="meta-sep">/</span>
      <el-tag size="small" type="info">{{ props.group }}</el-tag>
      <span class="meta-sep">/</span>
      <strong class="tag-label">{{ props.tagName }}</strong>
    </div>

    <el-form ref="formRef" :model="form" :rules="rules" label-position="top" @submit.prevent="handleSubmit">
      <el-form-item prop="rawValue" :label="$t('monitoring.writeTargetValue')" required>
        <el-input v-model="form.rawValue" :placeholder="$t('common.pleaseEnter')" clearable />
        <div class="type-hint">{{ $t('monitoring.writeTypeHint') }}</div>
      </el-form-item>
    </el-form>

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
.write-meta {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
  margin-bottom: 16px;
  padding: 8px 12px;
  border-radius: 4px;
  background-color: #f4f9fc;
}

.meta-sep {
  color: #909399;
}

.tag-label {
  color: #20466c;
  font-size: 13px;
}

.type-hint {
  font-size: 12px;
  color: #909399;
  line-height: 1.5;
  margin-top: 6px;
}
</style>
