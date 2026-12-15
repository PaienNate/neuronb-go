<script setup lang="ts">
import { computed, useTemplateRef } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import type { FormInstance } from 'element-plus'
import { useAppConfig } from '@/composables/useAppConfig'
import { shouldFieldShow } from '@/utils/schema'
import SchemaParamItem from '@/components/north/SchemaParamItem.vue'

const route = useRoute()
const router = useRouter()
const formRef = useTemplateRef<FormInstance>('formRef')

const nodeName = computed(() => String(route.params.node ?? ''))
const pluginHint = computed(() => String(route.query.plugin ?? ''))

const {
  isLoading,
  isSubmitting,
  fields,
  configForm,
  defaultConfigData,
  resetToDefaults,
  submitConfig,
} = useAppConfig(
  () => nodeName.value,
  () => pluginHint.value,
)

const visibleFields = computed(() =>
  fields.value.filter((f) => shouldFieldShow(f, configForm.value)),
)

async function handleSubmit() {
  const valid = await formRef.value?.validate().catch(() => false)
  if (!valid) return
  const ok = await submitConfig()
  if (ok) {
    router.push({ name: 'NorthDriver' })
  }
}

function handleCancel() {
  router.back()
}
</script>

<template>
  <div v-loading="isLoading" class="node-config">
    <el-card shadow="never" class="neuron-card node-config-bd">
      <h3 class="card-title">{{ $t('config.appConfig') }}</h3>
      <div class="card-bar-under-title">
        <p class="driver-name">
          <span class="field-label">{{ $t('config.appName') }}</span>
          <span>{{ nodeName }}</span>
        </p>
      </div>

      <el-form
        v-if="fields.length > 0"
        ref="formRef"
        :model="configForm"
        label-position="top"
      >
        <el-row v-for="field in visibleFields" :key="field.key" class="config-row">
          <SchemaParamItem
            v-model="configForm[field.key]"
            :field="field"
            :default-value="defaultConfigData[field.key]"
          />
        </el-row>
      </el-form>

      <div v-else-if="!isLoading" class="empty-placeholder">
        <el-empty :description="$t('config.noConfigInfoDesc')" />
        <el-button size="small" @click="handleCancel">{{ $t('common.back') }}</el-button>
      </div>
    </el-card>

    <el-card
      v-if="!isLoading && fields.length > 0"
      shadow="never"
      class="neuron-card node-config-ft"
    >
      <div class="footer-actions">
        <el-button type="primary" class="footer-btn" :loading="isSubmitting" @click="handleSubmit">
          {{ $t('common.submit') }}
        </el-button>
        <el-button class="footer-btn" @click="handleCancel">
          {{ $t('common.cancel') }}
        </el-button>
        <el-button class="footer-btn" @click="resetToDefaults">
          {{ $t('common.reset') }}
        </el-button>
      </div>
    </el-card>
  </div>
</template>

<style lang="scss" scoped>
.node-config-bd {
  margin-bottom: 24px;
  min-height: 200px;
}

.config-row {
  padding-top: 16px;
}

.node-config-ft {
  text-align: center;
}

.footer-actions {
  display: flex;
  justify-content: center;
  gap: 12px;
}

.footer-btn {
  width: 130px;
}

.empty-placeholder {
  padding-bottom: 60px;
  text-align: center;
}
</style>
