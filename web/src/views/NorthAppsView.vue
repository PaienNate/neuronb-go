<script setup lang="ts">
import { shallowRef } from 'vue'
import { useRouter } from 'vue-router'
import { Plus } from '@element-plus/icons-vue'
import type { NodeInfoReadable } from '@/client/types.gen'
import { useNorthApps } from '@/composables/useNorthApps'
import ListCardSwitch from '@/components/ListCardSwitch.vue'
import SetupItemCard from '@/components/north/SetupItemCard.vue'
import AppListTable from '@/components/north/AppListTable.vue'
import CreateAppDialog from '@/components/north/CreateAppDialog.vue'
import EditAppNameDialog from '@/components/north/EditAppNameDialog.vue'
import DataStatisticsDrawer from '@/components/north/DataStatisticsDrawer.vue'

const router = useRouter()
const {
  apps,
  isLoading,
  showType,
  setShowType,
  fetchApps,
  toggleAppRunning,
  removeApp,
  setDebugLogLevel,
} = useNorthApps()

const showCreateDialog = shallowRef(false)
const showEditDialog = shallowRef(false)
const editingNodeName = shallowRef('')
const showStatsDrawer = shallowRef(false)
const statsNodeName = shallowRef('')

function handleOpenGroups(app: NodeInfoReadable) {
  router.push({
    name: 'NorthDriverGroup',
    params: { node: app.name, plugin: app.plugin },
    query: {
      supportsTopic: app.supports_topic ? '1' : '0',
      supportsBatchSub: app.supports_batch_sub ? '1' : '0',
    },
  })
}

function handleOpenConfig(app: NodeInfoReadable) {
  router.push({
    name: 'NorthDriverConfig',
    params: { node: app.name },
    query: { plugin: app.schema_name || app.plugin },
  })
}

function handleAppCreated(name: string, plugin: string) {
  fetchApps(true)
  router.push({
    name: 'NorthDriverConfig',
    params: { node: name },
    query: { plugin },
  })
}

function handleOpenStats(app: NodeInfoReadable) {
  statsNodeName.value = app.name
  showStatsDrawer.value = true
}

function handleCommand(cmd: 'edit' | 'debugLogLevel' | 'delete', app: NodeInfoReadable) {
  if (cmd === 'edit') {
    editingNodeName.value = app.name
    showEditDialog.value = true
  } else if (cmd === 'debugLogLevel') {
    setDebugLogLevel(app)
  } else if (cmd === 'delete') {
    removeApp(app)
  }
}
</script>

<template>
  <el-card v-loading="isLoading" class="neuron-card north-apps-card" shadow="never">
    <div class="view-header-bar common-flex">
      <div class="header-left">
        <el-button type="primary" size="small" @click="showCreateDialog = true">
          <el-icon class="create-icon"><Plus /></el-icon>
          {{ $t('config.addApplication') }}
        </el-button>
      </div>
      <div class="header-right">
        <ListCardSwitch :model-value="showType" @update:model-value="setShowType" />
      </div>
    </div>

    <div v-if="showType === 'card'" class="card-grid-wrap">
      <el-row v-if="apps.length > 0" :gutter="24">
        <el-col
          v-for="item in apps"
          :key="item.name"
          :span="8"
        >
          <SetupItemCard
            :data="item"
            @open-groups="handleOpenGroups"
            @open-config="handleOpenConfig"
            @open-stats="handleOpenStats"
            @toggle-status="toggleAppRunning"
            @command="handleCommand"
          />
        </el-col>
      </el-row>
    </div>

    <AppListTable
      v-else
      :apps="apps"
      @open-groups="handleOpenGroups"
      @open-config="handleOpenConfig"
      @open-stats="handleOpenStats"
      @toggle-status="toggleAppRunning"
      @command="handleCommand"
    />

    <el-empty v-if="!isLoading && apps.length === 0" :description="$t('common.emptyData')" />
  </el-card>

  <CreateAppDialog v-model="showCreateDialog" @created="handleAppCreated" />
  <EditAppNameDialog
    v-model="showEditDialog"
    :node-name="editingNodeName"
    @submitted="fetchApps"
  />
  <DataStatisticsDrawer v-model="showStatsDrawer" :node-name="statsNodeName" />
</template>

<style lang="scss" scoped>
.north-apps-card {
  min-height: 420px;
}

.view-header-bar {
  margin-bottom: 24px;
}

.create-icon {
  margin-right: 4px;
  font-size: 14px;
}

.card-grid-wrap {
  min-height: 220px;
}
</style>
