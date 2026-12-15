<script setup lang="ts">
import { reactive, ref, shallowRef, watch, useTemplateRef } from 'vue'
import { ElMessage, type FormInstance, type FormRules } from 'element-plus'
import { useI18n } from 'vue-i18n'
import { createApp, listPlugins } from '@/client/sdk.gen'
import type { PluginMeta } from '@/client/types.gen'
import { showApiError } from '@/api/client'

const visible = defineModel<boolean>({ required: true })

const emit = defineEmits<{
  created: [name: string, plugin: string]
}>()

const { t } = useI18n()
const formRef = useTemplateRef<FormInstance>('formRef')
const plugins = ref<PluginMeta[]>([])
const isSubmitting = shallowRef(false)

const form = reactive({
  name: '',
  plugin: '',
})

const rules: FormRules = {
  name: [{ required: true, message: () => t('config.nameRequired'), trigger: 'blur' }],
  plugin: [{ required: true, message: () => t('config.pluginRequired'), trigger: 'change' }],
}

async function fetchPlugins() {
  const { data, error } = await listPlugins()
  if (error) {
    showApiError(error)
    return
  }
  plugins.value = (data?.plugins ?? []).filter((p) => !p.single)
}

watch(visible, (open) => {
  if (open) {
    form.name = ''
    form.plugin = ''
    formRef.value?.clearValidate()
    fetchPlugins()
  }
})

async function handleSubmit() {
  const valid = await formRef.value?.validate().catch(() => false)
  if (!valid) return

  isSubmitting.value = true
  try {
    const { error } = await createApp({
      body: {
        name: form.name.trim(),
        plugin: form.plugin,
      },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('common.createSuccess'))
    const createdName = form.name.trim()
    const createdPlugin = form.plugin
    visible.value = false
    emit('created', createdName, createdPlugin)
  } finally {
    isSubmitting.value = false
  }
}
</script>

<template>
  <el-dialog
    v-model="visible"
    :width="500"
    class="common-dialog"
    :title="$t('config.addApp')"
    destroy-on-close
  >
    <el-form ref="formRef" :model="form" :rules="rules" label-position="top" @submit.prevent>
      <el-form-item prop="name" :label="$t('common.name')" required>
        <el-input v-model.trim="form.name" />
      </el-form-item>

      <el-form-item prop="plugin" :label="$t('config.plugin')" required>
        <el-select
          v-model="form.plugin"
          clearable
          class="full-width"
          :placeholder="$t('config.selectPlugin')"
        >
          <el-option v-for="p in plugins" :key="p.name" :label="p.name" :value="p.name" />
        </el-select>
      </el-form-item>
    </el-form>

    <template #footer>
      <span class="dialog-footer">
        <el-button type="primary" size="small" :loading="isSubmitting" @click="handleSubmit">
          {{ $t('common.create') }}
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
</style>
