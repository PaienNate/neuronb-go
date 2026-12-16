<script setup lang="ts">
import { shallowRef } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Plus, Download, Upload } from '@element-plus/icons-vue'
import { useI18n } from 'vue-i18n'
import { exportGlobalApps } from '@/client/sdk.gen'
import type { NodeInfoReadable } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import { useNorthApps } from '@/composables/useNorthApps'
import ListCardSwitch from '@/components/ListCardSwitch.vue'
import SetupItemCard from '@/components/north/SetupItemCard.vue'
import AppListTable from '@/components/north/AppListTable.vue'
import CreateAppDialog from '@/components/north/CreateAppDialog.vue'
import EditAppNameDialog from '@/components/north/EditAppNameDialog.vue'
import CopyAppDialog from '@/components/north/CopyAppDialog.vue'
import ImportAppsDialog from '@/components/north/ImportAppsDialog.vue'
import OpcuaCertsDialog from '@/components/north/OpcuaCertsDialog.vue'
import DataStatisticsDrawer from '@/components/north/DataStatisticsDrawer.vue'

const { t } = useI18n()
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
const showCopyDialog = shallowRef(false)
const copyingNodeName = shallowRef('')
const showImportDialog = shallowRef(false)
const showCertsDialog = shallowRef(false)
const certsNodeName = shallowRef('')
const isExporting = shallowRef(false)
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

async function handleExportApps() {
  isExporting.value = true
  try {
    const { data, error } = await exportGlobalApps()
    if (error || !data) {
      showApiError(error)
      return
    }
    const blob = new Blob([JSON.stringify(data, null, 2)], { type: 'application/json' })
    const url = URL.createObjectURL(blob)
    const a = document.createElement('a')
    a.href = url
    const stamp = new Date().toISOString().slice(0, 19).replace(/[:T]/g, '-')
    a.download = `northbound-apps-${stamp}.json`
    document.body.appendChild(a)
    a.click()
    a.remove()
    URL.revokeObjectURL(url)
    ElMessage.success(t('config.exportSuccess'))
  } finally {
    isExporting.value = false
  }
}

function handleCommand(
  cmd: 'edit' | 'copy' | 'certs' | 'debugLogLevel' | 'delete',
  app: NodeInfoReadable,
) {
  if (cmd === 'edit') {
    editingNodeName.value = app.name
    showEditDialog.value = true
  } else if (cmd === 'copy') {
    copyingNodeName.value = app.name
    showCopyDialog.value = true
  } else if (cmd === 'certs') {
    certsNodeName.value = app.name
    showCertsDialog.value = true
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
        <el-button size="small" :loading="isExporting" @click="handleExportApps">
          <el-icon class="create-icon"><Download /></el-icon>
          {{ $t('config.exportConfig') }}
        </el-button>
        <el-button size="small" @click="showImportDialog = true">
          <el-icon class="create-icon"><Upload /></el-icon>
          {{ $t('config.importConfig') }}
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
  <CopyAppDialog
    v-model="showCopyDialog"
    :source-name="copyingNodeName"
    @copied="fetchApps(true)"
  />
  <ImportAppsDialog
    v-model="showImportDialog"
    @imported="fetchApps(true)"
  />
  <OpcuaCertsDialog
    v-model="showCertsDialog"
    :node-name="certsNodeName"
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
