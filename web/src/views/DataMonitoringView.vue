<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, shallowRef, watch } from 'vue'
import { Refresh, Search, EditPen } from '@element-plus/icons-vue'
import { listSources, readTagsPaginate } from '@/client/sdk.gen'
import type { ReadTagItem, SourceMeta } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import WriteTagDialog from '@/components/monitoring/WriteTagDialog.vue'

const sources = ref<SourceMeta[]>([])
const selectedSource = shallowRef('')
const selectedGroup = shallowRef('')
const searchKeyword = shallowRef('')
const onlyErrors = shallowRef(false)
const autoRefresh = shallowRef(true)

const currentPage = shallowRef(1)
const pageSize = shallowRef(50)
const total = shallowRef(0)
const lastTimestamp = shallowRef(0)
const tags = ref<ReadTagItem[]>([])
const isLoading = shallowRef(false)
const noFrameYet = shallowRef(false)

const showWriteDialog = shallowRef(false)
const writingTag = shallowRef<ReadTagItem | null>(null)

let pollTimer: number | null = null
let isPollingInFlight = false

const groupOptions = computed(() => {
  const src = sources.value.find((s) => s.name === selectedSource.value)
  return src?.groups ?? []
})

const formattedFrameTime = computed(() => {
  if (!lastTimestamp.value) return '-'
  const d = new Date(lastTimestamp.value)
  return d.toLocaleTimeString('zh-CN', { hour12: false }) + '.' + String(d.getMilliseconds()).padStart(3, '0')
})

function formatValue(val: unknown): string {
  if (val === undefined || val === null) return '-'
  if (typeof val === 'object') {
    try {
      return JSON.stringify(val)
    } catch {
      return String(val)
    }
  }
  return String(val)
}

function asTag(row: unknown): ReadTagItem {
  return row as ReadTagItem
}

function metaField(item: ReadTagItem, ...keys: string[]): string {
  if (!item.metas) return '-'
  for (const k of keys) {
    const v = item.metas[k]
    if (v !== undefined && v !== null && String(v).trim() !== '') {
      return String(v)
    }
  }
  return '-'
}

async function fetchSources() {
  const { data, error } = await listSources()
  if (error) {
    showApiError(error)
    return
  }
  const list = data?.sources ?? []
  sources.value = list
  if (!selectedSource.value && list.length > 0) {
    selectedSource.value = list[0]?.name ?? ''
  }
  const groups = groupOptions.value
  if (groups.length > 0 && !groups.includes(selectedGroup.value)) {
    selectedGroup.value = groups[0] ?? ''
  }
}

async function fetchTags(silent = false) {
  if (!selectedSource.value || !selectedGroup.value) {
    tags.value = []
    total.value = 0
    lastTimestamp.value = 0
    noFrameYet.value = false
    return
  }
  if (silent && isPollingInFlight) return
  isPollingInFlight = true
  if (!silent) {
    isLoading.value = true
  }
  try {
    const { data, error, response } = await readTagsPaginate({
      body: {
        node: selectedSource.value,
        group: selectedGroup.value,
        name: searchKeyword.value.trim() || undefined,
        is_error: onlyErrors.value || undefined,
        current_page: currentPage.value,
        page_size: pageSize.value,
      },
    })
    if (error) {
      if (response?.status === 404) {
        noFrameYet.value = true
        tags.value = []
        total.value = 0
        lastTimestamp.value = 0
        return
      }
      if (!silent) showApiError(error)
      return
    }
    noFrameYet.value = false
    tags.value = data?.tags ?? []
    total.value = data?.meta?.total ?? 0
    lastTimestamp.value = data?.timestamp ?? 0
  } finally {
    isPollingInFlight = false
    if (!silent) {
      isLoading.value = false
    }
  }
}

function handleSourceChange() {
  const groups = groupOptions.value
  selectedGroup.value = groups[0] ?? ''
  currentPage.value = 1
  fetchTags()
}

function handleFilterChange() {
  currentPage.value = 1
  fetchTags()
}

function handleOpenWrite(row: ReadTagItem) {
  writingTag.value = row
  showWriteDialog.value = true
}

function startPolling() {
  stopPolling()
  if (!autoRefresh.value) return
  pollTimer = window.setInterval(() => {
    if (document.visibilityState === 'visible') {
      fetchTags(true)
    }
  }, 2000)
}

function stopPolling() {
  if (pollTimer !== null) {
    window.clearInterval(pollTimer)
    pollTimer = null
  }
}

watch(autoRefresh, () => {
  startPolling()
})

onMounted(async () => {
  await fetchSources()
  await fetchTags()
  startPolling()
})

onBeforeUnmount(() => {
  stopPolling()
})
</script>

<template>
  <el-card class="neuron-card monitoring-card" shadow="never">
    <div class="filter-bar">
      <div class="filter-left">
        <el-select
          v-model="selectedSource"
          class="filter-select"
          :placeholder="$t('monitoring.selectSource')"
          filterable
          @change="handleSourceChange"
        >
          <el-option v-for="src in sources" :key="src.name" :label="src.name" :value="src.name" />
        </el-select>

        <el-select
          v-model="selectedGroup"
          class="filter-select"
          :placeholder="$t('monitoring.selectGroup')"
          filterable
          @change="handleFilterChange"
        >
          <el-option v-for="grp in groupOptions" :key="grp" :label="grp" :value="grp" />
        </el-select>

        <el-input
          v-model="searchKeyword"
          class="filter-search"
          :placeholder="$t('monitoring.searchTag')"
          clearable
          @input="handleFilterChange"
        >
          <template #prefix>
            <el-icon><Search /></el-icon>
          </template>
        </el-input>

        <el-checkbox v-model="onlyErrors" @change="handleFilterChange">
          {{ $t('monitoring.onlyErrors') }}
        </el-checkbox>
      </div>

      <div class="filter-right">
        <span class="meta-text">{{ $t('monitoring.updatedAt') }}: {{ formattedFrameTime }}</span>
        <el-switch
          v-model="autoRefresh"
          size="small"
          :active-text="$t('monitoring.autoRefresh')"
        />
        <el-button size="small" :icon="Refresh" @click="fetchTags(false)">
          {{ $t('monitoring.refresh') }}
        </el-button>
      </div>
    </div>

    <el-alert
      v-if="sources.length === 0"
      type="info"
      :closable="false"
      show-icon
      :title="$t('config.noSourcesTip')"
      class="info-banner"
    />

    <el-table
      v-loading="isLoading"
      :data="tags"
      :empty-text="noFrameYet ? $t('monitoring.noDataForGroup') : $t('common.emptyData')"
      class="tags-table"
      stripe
    >
      <el-table-column :label="$t('monitoring.tagName')" prop="name" min-width="180" show-overflow-tooltip>
        <template #default="{ row }">
          <span class="tag-name-cell">{{ row.name }}</span>
        </template>
      </el-table-column>

      <el-table-column :label="$t('monitoring.value')" min-width="160" show-overflow-tooltip>
        <template #default="{ row }">
          <span class="tag-val-cell">{{ row.error ? '-' : formatValue(row.value) }}</span>
        </template>
      </el-table-column>

      <el-table-column :label="$t('monitoring.errorCode')" width="130">
        <template #default="{ row }">
          <el-tag v-if="row.error" type="danger" size="small">ERR {{ row.error }}</el-tag>
          <el-tag v-else type="success" size="small">{{ $t('monitoring.normal') }}</el-tag>
        </template>
      </el-table-column>

      <el-table-column :label="$t('monitoring.access')" width="100">
        <template #default="{ row }">
          <el-tag :type="row.writable ? 'primary' : 'info'" size="small" effect="plain">
            {{ row.writable ? $t('monitoring.writable') : $t('monitoring.readonly') }}
          </el-tag>
        </template>
      </el-table-column>

      <el-table-column :label="$t('monitoring.unit')" width="100" show-overflow-tooltip>
        <template #default="{ row }">
          {{ metaField(asTag(row), 'unit') }}
        </template>
      </el-table-column>

      <el-table-column :label="$t('monitoring.description')" min-width="180" show-overflow-tooltip>
        <template #default="{ row }">
          {{ metaField(asTag(row), 'description', 'desc') }}
        </template>
      </el-table-column>

      <el-table-column :label="$t('common.oper')" width="110" align="left">
        <template #default="{ row }">
          <el-button
            type="primary"
            link
            size="small"
            :disabled="!row.writable"
            @click="handleOpenWrite(asTag(row))"
          >
            <el-icon class="btn-icon"><EditPen /></el-icon>
            {{ $t('monitoring.write') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <div class="pagination-bar">
      <span class="meta-text">{{ $t('monitoring.totalTags', { total }) }}</span>
      <el-pagination
        v-model:current-page="currentPage"
        v-model:page-size="pageSize"
        :page-sizes="[20, 50, 100, 200]"
        :total="total"
        layout="sizes, prev, pager, next"
        small
        @size-change="handleFilterChange"
        @current-change="fetchTags(false)"
      />
    </div>
  </el-card>

  <WriteTagDialog
    v-model="showWriteDialog"
    :source="selectedSource"
    :group="selectedGroup"
    :tag-name="writingTag?.name ?? ''"
    :current-value="writingTag?.value"
    @written="fetchTags(false)"
  />
</template>

<style lang="scss" scoped>
.monitoring-card {
  min-height: 460px;
}

.filter-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  margin-bottom: 20px;
}

.filter-left,
.filter-right {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 12px;
}

.filter-select {
  width: 190px;
}

.filter-search {
  width: 200px;
}

.meta-text {
  font-size: 12px;
  color: #606266;
}

.info-banner {
  margin-bottom: 16px;
}

.tag-name-cell {
  font-weight: 500;
  color: #20466c;
}

.tag-val-cell {
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 13px;
  color: #1f2937;
}

.btn-icon {
  margin-right: 4px;
}

.pagination-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-top: 16px;
}
</style>
