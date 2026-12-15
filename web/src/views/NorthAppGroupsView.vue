<script setup lang="ts">
import { computed, ref, shallowRef } from 'vue'
import { useRoute } from 'vue-router'
import { Edit, Delete } from '@element-plus/icons-vue'
import { useSubscriptions, type SubscriptionRow } from '@/composables/useSubscriptions'
import AddSubscriptionDialog from '@/components/north/AddSubscriptionDialog.vue'
import EditSubscriptionDialog from '@/components/north/EditSubscriptionDialog.vue'

const route = useRoute()

const nodeName = computed(() => String(route.params.node ?? ''))
const pluginName = computed(() => String(route.params.plugin ?? ''))
const supportsTopic = computed(() => {
  if (route.query.supportsTopic !== undefined) {
    return route.query.supportsTopic === '1'
  }
  const p = pluginName.value.toLowerCase()
  return p.includes('mqtt') || p.includes('kafka') || p.includes('aws') || p.includes('azure')
})
const supportsBatchSub = computed(() => {
  if (route.query.supportsBatchSub !== undefined) {
    return route.query.supportsBatchSub === '1'
  }
  return !supportsTopic.value
})

const {
  isLoading,
  rows,
  allChecked,
  selectedRows,
  fetchSubscriptions,
  unsubscribeOne,
  batchUnsubscribe,
  clearAll,
  saveEditedSubscription,
} = useSubscriptions(() => nodeName.value)

const showAddDialog = shallowRef(false)
const showEditDialog = shallowRef(false)
const editSource = shallowRef('')
const editGroup = shallowRef('')
const editTopic = shallowRef('')
const editStaticTags = ref<Record<string, unknown> | undefined>(undefined)

function formatStaticTags(tags?: Record<string, unknown>): string {
  if (!tags || Object.keys(tags).length === 0) return ''
  return JSON.stringify(tags)
}

function openEdit(row: SubscriptionRow) {
  editSource.value = row.source
  editGroup.value = row.group
  editTopic.value = row.params?.topic ?? ''
  editStaticTags.value = row.params?.static_tags ? { ...row.params.static_tags } : undefined
  showEditDialog.value = true
}

async function handleSaveEdit(
  source: string,
  group: string,
  topic: string,
  staticTags?: Record<string, unknown>,
) {
  const ok = await saveEditedSubscription(source, group, topic, staticTags)
  if (ok) {
    showEditDialog.value = false
  }
}
function asSub(row: unknown): SubscriptionRow {
  return row as SubscriptionRow
}
</script>

<template>
  <el-card v-loading="isLoading" shadow="never" class="neuron-card north-group-card">
    <h3 class="card-title">{{ $t('config.groupList') }}</h3>

    <div class="card-bar-under-title common-flex">
      <div class="bar-left">
        <p class="driver-name">
          <span class="field-label">{{ $t('config.appName') }}</span>
          <span>{{ nodeName }}</span>
        </p>
      </div>
      <div class="btn-group">
        <el-button size="small" type="primary" @click="showAddDialog = true">
          {{ $t('config.addSubscription') }}
        </el-button>
        <el-button size="small" type="warning" :disabled="rows.length === 0" @click="clearAll">
          {{ $t('common.clear') }}
        </el-button>
        <el-button
          size="small"
          type="danger"
          :disabled="selectedRows.length === 0"
          @click="batchUnsubscribe"
        >
          {{ $t('common.delete') }}
        </el-button>
      </div>
    </div>

    <el-table :data="rows" :empty-text="$t('common.emptyData')">
      <el-table-column width="38">
        <template #header>
          <el-checkbox v-model="allChecked" />
        </template>
        <template #default="{ row }">
          <el-checkbox v-model="row.checked" />
        </template>
      </el-table-column>

      <el-table-column label="No" width="60">
        <template #default="{ $index }">{{ $index + 1 }}</template>
      </el-table-column>

      <el-table-column :label="$t('config.groupName')" prop="group" />

      <el-table-column :label="$t('config.deviceName')" prop="source" />

      <el-table-column v-if="supportsTopic" :label="$t('config.topic')" show-overflow-tooltip>
        <template #default="{ row }">
          {{ row.params?.topic || '' }}
        </template>
      </el-table-column>

      <el-table-column :label="$t('config.staticTags')" show-overflow-tooltip>
        <template #default="{ row }">
          <span class="static-tags-cell">{{ formatStaticTags(row.params?.static_tags) }}</span>
        </template>
      </el-table-column>

      <el-table-column :label="$t('common.oper')" width="140" align="left">
        <template #default="{ row }">
          <div class="row-actions">
            <el-tooltip :content="$t('common.edit')" placement="top">
              <el-icon class="action-icon" @click="openEdit(asSub(row))"><Edit /></el-icon>
            </el-tooltip>
            <el-tooltip :content="$t('config.unsubscribe')" placement="top">
              <el-icon class="action-icon" @click="unsubscribeOne(asSub(row))"><Delete /></el-icon>
            </el-tooltip>
          </div>
        </template>
      </el-table-column>
    </el-table>
  </el-card>

  <AddSubscriptionDialog
    v-model="showAddDialog"
    :current-node="nodeName"
    :plugin-name="pluginName"
    :supports-topic="supportsTopic"
    :supports-batch-sub="supportsBatchSub"
    @submitted="fetchSubscriptions"
  />

  <EditSubscriptionDialog
    v-model="showEditDialog"
    :source="editSource"
    :group="editGroup"
    :topic="editTopic"
    :static-tags="editStaticTags"
    :supports-topic="supportsTopic"
    @submitted="handleSaveEdit"
  />
</template>

<style lang="scss" scoped>
.north-group-card {
  min-height: 400px;
}

.btn-group {
  display: flex;
  align-items: center;
  gap: 8px;
}

.row-actions {
  display: flex;
  align-items: center;
  gap: 12px;
}

.action-icon {
  font-size: 18px;
  color: #20466c;
  cursor: pointer;
}

.action-iconfont {
  font-size: 20px;
  color: #20466c;
  cursor: pointer;
  line-height: 1;
}

.static-tags-cell {
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 12px;
}
</style>
