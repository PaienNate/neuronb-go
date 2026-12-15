<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import type { PluginMeta } from '@/client/types.gen'

const props = defineProps<{
  data: PluginMeta
}>()

const { locale, t } = useI18n()

const nodeDesc = computed(() =>
  locale.value === 'zh'
    ? props.data.description_zh || props.data.description
    : props.data.description,
)

const kindLabel = computed(() =>
  props.data.kind === 1 ? t('config.systemPlugin') : t('config.customPlugin'),
)
</script>

<template>
  <div class="plugin-item-card">
    <div class="plugin-item-info">
      <div class="plugin-item-card-hd common-flex">
        <p class="plugin-item-name ellipsis">
          <span>{{ props.data.name }}</span>
        </p>
      </div>
      <div class="info-row">
        <span class="info-label">{{ $t('config.useFor') }}</span>
        <span class="info-value ellipsis">{{ $t('config.app') }}</span>
      </div>
      <div class="info-row">
        <span class="info-label">{{ $t('config.pluginKind') }}</span>
        <span class="info-value ellipsis">{{ kindLabel }}</span>
      </div>
      <div class="info-row">
        <span class="info-label">{{ $t('config.desc') }}</span>
        <el-tooltip :content="nodeDesc" placement="top" :disabled="!nodeDesc">
          <span class="info-value ellipsis">{{ nodeDesc }}</span>
        </el-tooltip>
      </div>
    </div>
  </div>
</template>

<style lang="scss" scoped>
.plugin-item-card {
  padding: 24px;
  border-radius: 4px;
  background-color: #f4f9fc;
  margin-bottom: 24px;
}

.plugin-item-info {
  flex-grow: 1;
}

.plugin-item-card-hd {
  margin-bottom: 16px;
  font-size: 16px;
}

.plugin-item-name {
  margin: 0;
  color: var(--card-title-color);
  display: flex;
  align-items: center;
}

.info-row {
  display: flex;
  align-items: center;

  &:not(:last-child) {
    margin-bottom: 10px;
  }
}

.info-label {
  flex-shrink: 0;
  color: var(--main-label-color);
  margin-right: 10px;
}

.info-value {
  color: var(--color-normal-font);
  min-width: 0;
}
</style>
