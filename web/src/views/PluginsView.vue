<script setup lang="ts">
import { computed, ref, shallowRef, onMounted } from 'vue'
import { listPlugins } from '@/client/sdk.gen'
import type { PluginMeta } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import PluginItemCard from '@/components/north/PluginItemCard.vue'

const loading = shallowRef(false)
const plugins = ref<PluginMeta[]>([])
const filterKind = shallowRef<string>('all')

const visiblePlugins = computed(() => {
  if (!filterKind.value || filterKind.value === 'all') {
    return plugins.value
  }
  const target = Number(filterKind.value)
  return plugins.value.filter((p) => p.kind === target)
})

async function fetchPlugins() {
  loading.value = true
  try {
    const { data, error } = await listPlugins()
    if (error) {
      showApiError(error)
      return
    }
    plugins.value = data?.plugins ?? []
  } finally {
    loading.value = false
  }
}

onMounted(fetchPlugins)
</script>

<template>
  <el-card v-loading="loading" shadow="never" class="neuron-card plugin-page">
    <div class="header-bar common-flex">
      <div class="header-left" />
      <div class="header-right">
        <el-select
          v-model="filterKind"
          clearable
          class="filter-select"
          :placeholder="$t('common.pleaseSelect')"
        >
          <el-option value="all" :label="$t('config.all')" />
          <el-option value="1" :label="$t('config.systemPlugin')" />
          <el-option value="2" :label="$t('config.customPlugin')" />
        </el-select>
      </div>
    </div>

    <el-row v-if="visiblePlugins.length > 0" :gutter="24" class="plugin-grid">
      <el-col v-for="item in visiblePlugins" :key="item.name" :span="8">
        <PluginItemCard :data="item" />
      </el-col>
    </el-row>

    <el-empty v-if="!loading && visiblePlugins.length === 0" :description="$t('common.emptyData')" />
  </el-card>
</template>

<style lang="scss" scoped>
.plugin-page {
  min-height: 400px;
}

.header-bar {
  margin-bottom: 16px;
}

.filter-select {
  width: 220px;
}

.plugin-grid {
  margin-top: 6px;
}
</style>
