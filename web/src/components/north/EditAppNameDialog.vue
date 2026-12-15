<script setup lang="ts">
import { reactive, shallowRef, watch, useTemplateRef } from 'vue'
import { ElMessage, type FormInstance, type FormRules } from 'element-plus'
import { useI18n } from 'vue-i18n'
import { renameApp } from '@/client/sdk.gen'
import { showApiError } from '@/api/client'

const visible = defineModel<boolean>({ required: true })

const props = defineProps<{
  nodeName: string
}>()

const emit = defineEmits<{
  submitted: []
}>()

const { t } = useI18n()
const formRef = useTemplateRef<FormInstance>('formRef')
const isSubmitting = shallowRef(false)

const form = reactive({
  newName: '',
})

const rules: FormRules = {
  newName: [{ required: true, message: () => t('config.nameRequired'), trigger: 'blur' }],
}

watch(visible, (open) => {
  if (open) {
    form.newName = props.nodeName
    formRef.value?.clearValidate()
  }
})

async function handleSubmit() {
  const valid = await formRef.value?.validate().catch(() => false)
  if (!valid) return

  isSubmitting.value = true
  try {
    const { error } = await renameApp({
      path: { name: props.nodeName },
      body: { new_name: form.newName.trim() },
    })
    if (error) {
      showApiError(error)
      return
    }
    ElMessage.success(t('common.operateSuccessfully'))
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
    :width="500"
    class="common-dialog"
    :title="$t('config.editApp')"
    destroy-on-close
  >
    <el-form ref="formRef" :model="form" :rules="rules" label-position="top" @submit.prevent>
      <el-form-item prop="newName" :label="$t('common.name')" required>
        <el-input v-model.trim="form.newName" />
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
