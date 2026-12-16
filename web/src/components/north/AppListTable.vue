<script setup lang="ts">
import { useI18n } from 'vue-i18n'
import {
  VideoPlay,
  VideoPause,
  MoreFilled,
  Edit,
  CopyDocument,
  Key,
  Setting,
  Histogram,
  Document,
  Delete,
  CircleCheckFilled,
  Clock,
  WarningFilled,
  Loading,
} from '@element-plus/icons-vue'
import type { NodeInfoReadable } from '@/client/types.gen'
import { RUNNING_STATE, LINK_STATE } from '@/utils/schema'

defineProps<{
  apps: NodeInfoReadable[]
}>()

const emit = defineEmits<{
  openGroups: [app: NodeInfoReadable]
  openConfig: [app: NodeInfoReadable]
  openStats: [app: NodeInfoReadable]
  toggleStatus: [app: NodeInfoReadable, start: boolean]
  command: [cmd: 'edit' | 'copy' | 'certs' | 'debugLogLevel' | 'delete', app: NodeInfoReadable]
}>()

const { t } = useI18n()

function statusMeta(running: number) {
  switch (running) {
    case RUNNING_STATE.RUNNING:
      return { text: t('config.running'), kind: 'running' as const }
    case RUNNING_STATE.READY:
      return { text: t('config.ready'), kind: 'ready' as const }
    case RUNNING_STATE.STOPPED:
      return { text: t('config.stopped'), kind: 'stopped' as const }
    default:
      return { text: t('config.init'), kind: 'init' as const }
  }
}

function isRunning(row: NodeInfoReadable) {
  return row.running === RUNNING_STATE.RUNNING
}

function isMonitorNode(row: NodeInfoReadable) {
  return row.single || row.name.toLowerCase() === 'monitor'
}

function isOpcuaServer(row: NodeInfoReadable) {
  return row.schema_name === 'opcua-server' || row.plugin === 'OPC UA Server'
}

function cannotDeleteNode(row: NodeInfoReadable) {
  return (
    isMonitorNode(row) ||
    row.plugin_kind === 0 ||
    row.name.toLowerCase() === 'data-stream-processing'
  )
}

function handleRowClick(row: NodeInfoReadable) {
  if (isMonitorNode(row)) return
  emit('openGroups', row)
}

function rowClassName({ row }: { row: NodeInfoReadable }) {
  return isMonitorNode(row) ? 'row-disabled' : 'table-row-click'
}
function asApp(row: unknown): NodeInfoReadable {
  return row as NodeInfoReadable
}
</script>

<template>
  <el-table
    :data="apps"
    :empty-text="$t('common.emptyData')"
    :row-class-name="rowClassName"
    class="apps-table"
    @row-click="handleRowClick"
  >
    <el-table-column :label="$t('common.name')" prop="name" sortable show-overflow-tooltip>
      <template #default="{ row }">
        <span v-if="isMonitorNode(asApp(row))">{{ row.name }}</span>
        <el-link v-else type="primary" :underline="false" @click.stop="emit('openGroups', asApp(row))">
          {{ row.name }}
        </el-link>
      </template>
    </el-table-column>

    <el-table-column :label="$t('config.workStatus')" prop="running" sortable>
      <template #default="{ row }">
        <span class="status-inline">
          <el-icon class="status-icon" :class="`is-${statusMeta(row.running).kind}`">
            <CircleCheckFilled v-if="statusMeta(row.running).kind === 'running'" />
            <Clock v-else-if="statusMeta(row.running).kind === 'ready'" />
            <WarningFilled v-else-if="statusMeta(row.running).kind === 'stopped'" />
            <Loading v-else />
          </el-icon>
          <span>{{ statusMeta(row.running).text }}</span>
        </span>
      </template>
    </el-table-column>

    <el-table-column :label="$t('config.connectionStatus')" prop="link" sortable min-width="90">
      <template #default="{ row }">
        {{
          row.link === LINK_STATE.CONNECTED
            ? $t('config.connected')
            : $t('config.disconnected')
        }}
      </template>
    </el-table-column>

    <el-table-column :label="$t('config.plugin')" prop="plugin" sortable />

    <el-table-column :label="$t('common.oper')" width="180" align="left">
      <template #default="{ row }">
        <div class="table-actions" @click.stop>
          <el-tooltip
            :content="isRunning(asApp(row)) ? $t('common.stop') : $t('common.start')"
            placement="top"
          >
            <el-icon
              class="action-icon"
              @click="emit('toggleStatus', asApp(row), !isRunning(asApp(row)))"
            >
              <VideoPause v-if="isRunning(asApp(row))" />
              <VideoPlay v-else />
            </el-icon>
          </el-tooltip>

          <el-tooltip :content="$t('config.appConfig')" placement="top">
            <el-icon class="action-icon" @click="emit('openConfig', asApp(row))"><Setting /></el-icon>
          </el-tooltip>

          <el-tooltip :content="$t('config.dataStatistics')" placement="top">
            <el-icon class="action-icon" @click="emit('openStats', asApp(row))"><Histogram /></el-icon>
          </el-tooltip>

          <el-dropdown
            trigger="click"
            @command="(cmd: 'edit' | 'copy' | 'certs' | 'debugLogLevel' | 'delete') => emit('command', cmd, asApp(row))"
          >
            <span class="dropdown-wrap">
              <el-tooltip :content="$t('common.more')" placement="top">
                <el-icon class="action-icon"><MoreFilled /></el-icon>
              </el-tooltip>
            </span>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item v-if="!isMonitorNode(asApp(row))" command="edit">
                  <el-icon class="menu-icon"><Edit /></el-icon>
                  <span>{{ $t('common.edit') }}</span>
                </el-dropdown-item>
                <el-dropdown-item v-if="!isMonitorNode(asApp(row))" command="copy">
                  <el-icon class="menu-icon"><CopyDocument /></el-icon>
                  <span>{{ $t('config.copy') }}</span>
                </el-dropdown-item>
                <el-dropdown-item v-if="isOpcuaServer(asApp(row))" command="certs">
                  <el-icon class="menu-icon"><Key /></el-icon>
                  <span>{{ $t('config.certManagement') }}</span>
                </el-dropdown-item>
                <el-dropdown-item command="debugLogLevel">
                  <el-icon class="menu-icon"><Document /></el-icon>
                  <span>{{ $t('config.updateDebugLogLevel') }}</span>
                </el-dropdown-item>
                <el-dropdown-item v-if="!cannotDeleteNode(asApp(row))" command="delete">
                  <el-icon class="menu-icon"><Delete /></el-icon>
                  <span>{{ $t('common.delete') }}</span>
                </el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>
      </template>
    </el-table-column>
  </el-table>
</template>

<style lang="scss" scoped>
.apps-table {
  :deep(.table-row-click) {
    cursor: pointer;
  }
  :deep(.row-disabled) {
    cursor: not-allowed;
  }
}

.status-inline {
  display: inline-flex;
  align-items: center;
}

.status-icon {
  font-size: 18px;
  margin-right: 6px;

  &.is-running {
    color: #00b173;
  }

  &.is-ready {
    color: #24273c;
  }

  &.is-stopped {
    color: #e85135;
  }

  &.is-init {
    color: #314ae5;
  }
}

.table-actions {
  display: flex;
  align-items: center;
  gap: 12px;
}

.dropdown-wrap {
  display: inline-flex;
  align-items: center;
}

.action-icon {
  font-size: 20px;
  color: #20466c;
  cursor: pointer;
}

.action-iconfont {
  font-size: 20px;
  color: #20466c;
  cursor: pointer;
  line-height: 1;
}

.action-image {
  width: 22px;
  cursor: pointer;
}

.menu-icon {
  font-size: 16px;
  color: #20466c;
  margin-right: 8px;
}

.menu-iconfont {
  font-size: 18px;
  color: #20466c;
  margin-right: 8px;
}

.menu-image {
  width: 16px;
  margin-right: 8px;
}
</style>
