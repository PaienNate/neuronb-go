<script setup lang="ts">
import { computed, reactive, ref, shallowRef, watch, useTemplateRef } from 'vue'
import { ElMessage, type FormInstance, type FormRules } from 'element-plus'
import { useI18n } from 'vue-i18n'
import {
  listSources,
  listSourceGroups,
  addSubscription,
  batchAddSubscriptions,
} from '@/client/sdk.gen'
import type { BatchSubscriptionItem, SourceMeta, SubscriptionParams } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import SouthGroupsCheckbox from './SouthGroupsCheckbox.vue'
import JsonCodeEditor from '@/components/JsonCodeEditor.vue'

const visible = defineModel<boolean>({ required: true })

const props = defineProps<{
  currentNode: string
  pluginName: string
  supportsTopic: boolean
  supportsBatchSub: boolean
}>()

const emit = defineEmits<{
  submitted: []
}>()

const { t } = useI18n()
const formRef = useTemplateRef<FormInstance>('formRef')
const sources = ref<SourceMeta[]>([])
const groups = ref<string[]>([])
const isSubmitting = shallowRef(false)
const batchSelection = ref<Record<string, string[]>>({})

const form = reactive({
  source: '',
  group: '',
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
  source: [{ required: true, message: () => t('config.sourceRequired'), trigger: 'change' }],
  group: [{ required: true, message: () => t('config.groupRequired'), trigger: 'change' }],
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

async function fetchSources() {
  const { data, error } = await listSources()
  if (error) {
    showApiError(error)
    return
  }
  sources.value = data?.sources ?? []
}

async function handleSourceChange(sourceName: string) {
  form.group = ''
  groups.value = []
  if (!sourceName) return
  const { data, error } = await listSourceGroups({ path: { source: sourceName } })
  if (error) {
    showApiError(error)
    return
  }
  groups.value = data?.groups ?? []
}

function defaultTopicForPlugin(): string {
  if (!props.supportsTopic) return ''
  if (props.pluginName.toLowerCase() === 'mqtt v2') {
    return '${prefix}/${device}/data'
  }
  return `/neuron/${props.currentNode}`
}

watch(visible, (open) => {
  if (open) {
    form.source = ''
    form.group = ''
    form.topic = defaultTopicForPlugin()
    form.staticTagsText = ''
    groups.value = []
    batchSelection.value = {}
    formRef.value?.clearValidate()
    fetchSources()
  }
})

function buildParams(): SubscriptionParams | undefined {
  const topic = props.supportsTopic ? form.topic.trim() : ''
  const parsed = parseStaticTags(form.staticTagsText)
  if (!topic && !parsed.value) return undefined
  return {
    topic: topic || undefined,
    static_tags: parsed.value,
  }
}

async function handleSubmit() {
  const parsedStatic = parseStaticTags(form.staticTagsText)
  if (!parsedStatic.ok) {
    await formRef.value?.validateField('staticTagsText').catch(() => false)
    return
  }

  if (props.supportsBatchSub) {
    const params = buildParams()
    const items: BatchSubscriptionItem[] = []
    for (const [src, grpList] of Object.entries(batchSelection.value)) {
      for (const g of grpList) {
        items.push({
          source: src,
          group: g,
          params,
        })
      }
    }
    if (items.length === 0) {
      ElMessage.warning(t('config.groupRequired'))
      return
    }
    isSubmitting.value = true
    try {
      const { error } = await batchAddSubscriptions({
        path: { name: props.currentNode },
        body: { groups: items },
      })
      if (error) {
        showApiError(error)
        return
      }
      ElMessage.success(t('common.submitSuccess'))
      visible.value = false
      emit('submitted')
    } finally {
      isSubmitting.value = false
    }
    return
  }

  const valid = await formRef.value?.validate().catch(() => false)
  if (!valid) return

  isSubmitting.value = true
  try {
    const { error } = await addSubscription({
      path: { name: props.currentNode },
      body: {
        source: form.source,
        group: form.group,
        params: buildParams(),
      },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('common.submitSuccess'))
    visible.value = false
    emit('submitted')
  } finally {
    isSubmitting.value = false
  }
}
</script>

<template>
  <el-dialog
    v-model="visible"
    :width="600"
    class="common-dialog"
    :title="$t('config.addSubscription')"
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
      <section v-if="!props.supportsBatchSub">
        <el-form-item prop="source" :label="$t('config.southDevice')" required>
          <el-select
            v-model="form.source"
            class="full-width"
            filterable
            :placeholder="$t('common.pleaseSelect')"
            @change="handleSourceChange"
          >
            <el-option v-for="s in sources" :key="s.name" :value="s.name" :label="s.name" />
          </el-select>
        </el-form-item>

        <el-form-item prop="group" :label="$t('config.group')" required>
          <el-select
            v-model="form.group"
            class="full-width"
            filterable
            :placeholder="$t('common.pleaseSelect')"
          >
            <el-option v-for="g in groups" :key="g" :value="g" :label="g" />
          </el-select>
        </el-form-item>
      </section>

      <el-form-item v-if="props.supportsTopic" prop="topic" :label="$t('config.topic')">
        <el-input v-model.trim="form.topic" />
      </el-form-item>

      <el-form-item prop="staticTagsText" :label="$t('config.staticTags')">
        <JsonCodeEditor
          v-model="form.staticTagsText"
          :placeholder="$t('config.staticTagsPlaceholder')"
          :min-height="96"
          @blur="formRef?.validateField('staticTagsText').catch(() => {})"
        />
      </el-form-item>

      <el-form-item v-if="props.supportsBatchSub" :label="$t('config.subscribeSouthDriverData')">
        <SouthGroupsCheckbox v-model="batchSelection" :sources="sources" />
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
