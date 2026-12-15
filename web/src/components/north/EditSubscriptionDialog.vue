<script setup lang="ts">
import { computed, reactive, watch, useTemplateRef } from 'vue'
import type { FormInstance, FormRules } from 'element-plus'
import { useI18n } from 'vue-i18n'
import JsonCodeEditor from '@/components/JsonCodeEditor.vue'

const visible = defineModel<boolean>({ required: true })

const props = defineProps<{
  source: string
  group: string
  topic: string
  staticTags?: Record<string, unknown>
  supportsTopic: boolean
}>()

const emit = defineEmits<{
  submitted: [source: string, group: string, topic: string, staticTags?: Record<string, unknown>]
}>()

const { t } = useI18n()
const formRef = useTemplateRef<FormInstance>('formRef')

const form = reactive({
  topic: '',
  staticTagsText: '',
})

const topicWarning = computed(() => {
  if (!props.supportsTopic || !form.topic) return ''
  return form.topic.includes('#') || form.topic.includes('+')
    ? t('config.topicContainWildcard')
    : ''
})

function parseStaticTags(raw: string): { ok: boolean; value?: Record<string, unknown> } {
  const trimmed = raw.trim()
  if (!trimmed) return { ok: true, value: undefined }
  try {
    const parsed: unknown = JSON.parse(trimmed)
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const obj = parsed as Record<string, unknown>
      return { ok: true, value: Object.keys(obj).length > 0 ? obj : undefined }
    }
    return { ok: false }
  } catch {
    return { ok: false }
  }
}

const rules: FormRules = {
  staticTagsText: [
    {
      validator: (_rule, value: string, callback) => {
        if (!parseStaticTags(value ?? '').ok) {
          callback(new Error(t('config.invalidJsonError')))
          return
        }
        callback()
      },
      trigger: 'blur',
    },
  ],
}

watch(visible, (open) => {
  if (open) {
    form.topic = props.topic
    form.staticTagsText =
      props.staticTags && Object.keys(props.staticTags).length > 0
        ? JSON.stringify(props.staticTags, null, 2)
        : ''
    formRef.value?.clearValidate()
  }
})

async function handleSubmit() {
  const valid = await formRef.value?.validate().catch(() => false)
  if (!valid) return
  const parsed = parseStaticTags(form.staticTagsText)
  if (!parsed.ok) return
  emit('submitted', props.source, props.group, form.topic, parsed.value)
}
</script>

<template>
  <el-dialog
    v-model="visible"
    :width="540"
    class="common-dialog"
    :title="$t('config.editGroup')"
    destroy-on-close
  >
    <el-alert
      v-if="topicWarning"
      :title="topicWarning"
      type="warning"
      show-icon
      :closable="false"
      class="topic-alert"
    />

    <el-form ref="formRef" :model="form" :rules="rules" label-position="top">
      <el-form-item :label="$t('config.southDevice')" required>
        <el-select :model-value="props.source" class="full-width" disabled>
          <el-option :label="props.source" :value="props.source" />
        </el-select>
      </el-form-item>

      <el-form-item :label="$t('config.group')" required>
        <el-select :model-value="props.group" class="full-width" disabled>
          <el-option :label="props.group" :value="props.group" />
        </el-select>
      </el-form-item>

      <el-form-item v-if="props.supportsTopic" prop="topic" :label="$t('config.topic')">
        <el-input v-model.trim="form.topic" />
      </el-form-item>

      <el-form-item prop="staticTagsText" :label="$t('config.staticTags')">
        <JsonCodeEditor
          v-model="form.staticTagsText"
          :placeholder="$t('config.staticTagsPlaceholder')"
          :min-height="112"
          @blur="formRef?.validateField('staticTagsText').catch(() => {})"
        />
      </el-form-item>
    </el-form>

    <template #footer>
      <span class="dialog-footer">
        <el-button type="primary" size="small" @click="handleSubmit">
          {{ $t('common.submit') }}
        </el-button>
        <el-button size="small" @click="visible = false">{{ $t('common.cancel') }}</el-button>
      </span>
    </template>
  </el-dialog>
</template>

<style lang="scss" scoped>
.full-width {
  width: 100%;
}

.topic-alert {
  margin-bottom: 14px;
}

.json-textarea :deep(textarea) {
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 13px;
}
</style>
