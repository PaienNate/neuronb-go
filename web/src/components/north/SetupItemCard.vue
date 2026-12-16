<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import {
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

const props = defineProps<{
  data: NodeInfoReadable
}>()

const emit = defineEmits<{
  openGroups: [app: NodeInfoReadable]
  openConfig: [app: NodeInfoReadable]
  openStats: [app: NodeInfoReadable]
  toggleStatus: [app: NodeInfoReadable, start: boolean]
  command: [cmd: 'edit' | 'copy' | 'certs' | 'debugLogLevel' | 'delete', app: NodeInfoReadable]
}>()

const { t } = useI18n()

const isRunning = computed({
  get: () => props.data.running === RUNNING_STATE.RUNNING,
  set: (val: boolean) => emit('toggleStatus', props.data, val),
})

const statusInfo = computed(() => {
  switch (props.data.running) {
    case RUNNING_STATE.RUNNING:
      return { text: t('config.running'), kind: 'running' as const }
    case RUNNING_STATE.READY:
      return { text: t('config.ready'), kind: 'ready' as const }
    case RUNNING_STATE.STOPPED:
      return { text: t('config.stopped'), kind: 'stopped' as const }
    default:
      return { text: t('config.init'), kind: 'init' as const }
  }
})

const connectionText = computed(() =>
  props.data.link === LINK_STATE.CONNECTED ? t('config.connected') : t('config.disconnected'),
)

const isMonitor = computed(
  () => props.data.single || props.data.name.toLowerCase() === 'monitor',
)
const cannotDelete = computed(
  () =>
    isMonitor.value ||
    props.data.plugin_kind === 0 ||
    props.data.name.toLowerCase() === 'data-stream-processing',
)

const isOpcuaServer = computed(
  () => props.data.schema_name === 'opcua-server' || props.data.plugin === 'OPC UA Server',
)

function handleCardClick() {
  if (isMonitor.value) return
  emit('openGroups', props.data)
}

function onDropdownCommand(cmd: 'edit' | 'copy' | 'certs' | 'debugLogLevel' | 'delete') {
  emit('command', cmd, props.data)
}
</script>

<template>
  <div
    class="node-card setup-item-card"
    :class="{ 'row-disabled': isMonitor }"
    @click="handleCardClick"
  >
    <div class="node-item-hd common-flex">
      <p class="setup-item-name ellipsis" :title="props.data.name">{{ props.data.name }}</p>
      <div class="setup-item-handlers" @click.stop>
        <el-tooltip :content="$t('config.appConfig')" placement="top">
          <el-icon class="handler-iconfont" @click="emit('openConfig', props.data)"><Setting /></el-icon>
        </el-tooltip>

        <el-tooltip :content="$t('config.dataStatistics')" placement="top">
          <el-icon class="handler-iconfont" @click="emit('openStats', props.data)"><Histogram /></el-icon>
        </el-tooltip>

        <!-- monitor singleton does not support edit/delete, directly shows debug-log icon -->
        <el-tooltip v-if="isMonitor" :content="$t('config.updateDebugLogLevel')" placement="top">
          <el-icon class="handler-iconfont" @click="onDropdownCommand('debugLogLevel')"><Document /></el-icon>
        </el-tooltip>

        <el-dropdown v-else trigger="click" @command="onDropdownCommand">
          <span class="dropdown-icon-wrap">
            <el-tooltip :content="$t('common.more')" placement="top">
              <el-icon class="more-icon"><MoreFilled /></el-icon>
            </el-tooltip>
          </span>
          <template #dropdown>
            <el-dropdown-menu>
              <el-dropdown-item command="edit" class="operation-item-wrap">
                <el-icon class="menu-icon"><Edit /></el-icon>
                <span>{{ $t('common.edit') }}</span>
              </el-dropdown-item>
              <el-dropdown-item command="copy" class="operation-item-wrap">
                <el-icon class="menu-icon"><CopyDocument /></el-icon>
                <span>{{ $t('config.copy') }}</span>
              </el-dropdown-item>
              <el-dropdown-item v-if="isOpcuaServer" command="certs" class="operation-item-wrap">
                <el-icon class="menu-icon"><Key /></el-icon>
                <span>{{ $t('config.certManagement') }}</span>
              </el-dropdown-item>
              <el-dropdown-item command="debugLogLevel" class="operation-item-wrap">
                <el-icon class="menu-icon"><Document /></el-icon>
                <span>{{ $t('config.updateDebugLogLevel') }}</span>
              </el-dropdown-item>
              <el-dropdown-item
                v-if="!cannotDelete"
                command="delete"
                class="operation-item-wrap"
              >
                <el-icon class="menu-icon"><Delete /></el-icon>
                <span>{{ $t('common.delete') }}</span>
              </el-dropdown-item>
            </el-dropdown-menu>
          </template>
        </el-dropdown>
      </div>
    </div>

    <div class="node-item-info-row common-flex">
      <div class="status-cell">
        <span class="row-label">{{ $t('config.workStatus') }}</span>
        <span class="status-val">
          <el-icon class="status-icon" :class="`is-${statusInfo.kind}`">
            <CircleCheckFilled v-if="statusInfo.kind === 'running'" />
            <Clock v-else-if="statusInfo.kind === 'ready'" />
            <WarningFilled v-else-if="statusInfo.kind === 'stopped'" />
            <Loading v-else />
          </el-icon>
          <span>{{ statusInfo.text }}</span>
        </span>
      </div>
      <div @click.stop>
        <el-switch v-model="isRunning" />
      </div>
    </div>

    <div class="node-item-info-row">
      <span class="row-label">{{ $t('config.connectionStatus') }}</span>
      <span class="row-value">{{ connectionText }}</span>
    </div>

    <div class="node-item-info-row">
      <span class="row-label">{{ $t('config.plugin') }}:</span>
      <span class="row-value">{{ props.data.plugin }}</span>
    </div>
  </div>
</template>

<style lang="scss" scoped>
.setup-item-card {
  background-color: #f4f9fc;
  margin-bottom: 24px;

  &.row-disabled {
    cursor: not-allowed;
  }
}

.debug-direct-image {
  width: 18px;
  cursor: pointer;
}

.node-item-hd {
  margin-bottom: 24px;
}

.setup-item-name {
  margin: 0;
  font-size: 16px;
  color: var(--card-title-color);
  max-width: 65%;
}

.setup-item-handlers {
  display: flex;
  align-items: center;
  gap: 10px;
}

.handler-iconfont {
  font-size: 20px;
  color: #20466c;
  cursor: pointer;
  line-height: 1;
}

.icon-image {
  display: inline-block;
  width: 22px;
  cursor: pointer;
}

.dropdown-icon-wrap {
  display: inline-flex;
  align-items: center;
}

.more-icon {
  font-size: 18px;
  color: #20466c;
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

.node-item-info-row {
  display: flex;
  align-items: center;
  min-height: 20px;

  &:not(:last-child) {
    margin-bottom: 16px;
  }
}

.status-cell {
  display: flex;
  align-items: center;
}

.status-val {
  display: inline-flex;
  align-items: center;
  color: var(--card-title-color);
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

.row-label {
  color: var(--main-label-color);
  margin-right: 10px;
}

.row-value {
  color: var(--card-title-color);
}
</style>
