<script setup lang="ts">
import { computed, defineAsyncComponent, ref, shallowRef, watch, onUnmounted } from 'vue'
import { useI18n } from 'vue-i18n'
import { getAppMetrics } from '@/client/sdk.gen'
import type { MetricItem, MetricPoint, RecentMessage } from '@/client/types.gen'
import { showApiError } from '@/api/client'
import { LINK_STATE, RUNNING_STATE } from '@/utils/schema'
import RecentMessagesPanel from './RecentMessagesPanel.vue'

const MetricsTrendCharts = defineAsyncComponent(() => import('./MetricsTrendCharts.vue'))

const visible = defineModel<boolean>({ required: true })

const props = defineProps<{
  nodeName: string
}>()

const { t } = useI18n()
const loading = shallowRef(false)
const rawMetrics = ref<MetricItem[]>([])
const history = ref<MetricPoint[]>([])
const recentMessages = ref<RecentMessage[]>([])
const previewPaused = shallowRef(false)
let timer: number | undefined

const metricLabelKeyMap: Record<string, string> = {
  link_state: 'config.linkState',
  running_state: 'config.runningState',
  send_msgs_total: 'config.sendMsgsTotal',
  send_msg_errors_total: 'config.sendMsgErrorsTotal',
  send_bytes: 'config.sendBytes',
  recv_msgs_total: 'config.recvMsgsTotal',
  cached_msgs: 'config.cachedMsgs',
}

function getNumericMetric(key: string): number {
  const found = rawMetrics.value.find((m) => m.key === key)
  const n = Number(found?.value ?? 0)
  return Number.isFinite(n) ? n : 0
}

function formatBytes(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(2)} KB`
  if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`
  return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GB`
}

function formatMetricValue(key: string, val: unknown): string {
  const num = Number(val)
  if (key === 'link_state') {
    return num === LINK_STATE.CONNECTED ? t('config.connected') : t('config.disconnected')
  }
  if (key === 'running_state') {
    switch (num) {
      case RUNNING_STATE.RUNNING:
        return t('config.running')
      case RUNNING_STATE.READY:
        return t('config.ready')
      case RUNNING_STATE.STOPPED:
        return t('config.stopped')
      default:
        return t('config.init')
    }
  }
  return String(val ?? '')
}

const isConnected = computed(() => getNumericMetric('link_state') === LINK_STATE.CONNECTED)
const runningStateText = computed(() =>
  formatMetricValue('running_state', getNumericMetric('running_state')),
)
const sendMsgsTotal = computed(() => getNumericMetric('send_msgs_total'))
const sendErrsTotal = computed(() => getNumericMetric('send_msg_errors_total'))
const sendBytesTotal = computed(() => getNumericMetric('send_bytes'))
const cachedMsgs = computed(() => getNumericMetric('cached_msgs'))

const successRateText = computed(() => {
  const total = sendMsgsTotal.value + sendErrsTotal.value
  if (total === 0) return '100.0%'
  return `${((sendMsgsTotal.value / total) * 100).toFixed(1)}%`
})

const latestPoint = computed<MetricPoint | undefined>(() =>
  history.value.length > 0 ? history.value[history.value.length - 1] : undefined,
)

const displayRows = computed(() =>
  rawMetrics.value.map((item) => {
    const i18nKey = metricLabelKeyMap[item.key]
    return {
      key: item.key,
      label: i18nKey ? t(i18nKey) : item.label,
      value: formatMetricValue(item.key, item.value),
    }
  }),
)

async function fetchMetrics(silent = false) {
  if (!props.nodeName) return
  if (!silent) loading.value = true
  try {
    const { data, error } = await getAppMetrics({ path: { name: props.nodeName } })
    if (error) {
      if (!silent) showApiError(error)
      return
    }
    rawMetrics.value = data?.metrics ?? []
    history.value = data?.history ?? []
    if (!previewPaused.value) {
      recentMessages.value = data?.recent_messages ?? []
    }
  } finally {
    if (!silent) loading.value = false
  }
}

function stopTimer() {
  if (timer !== undefined) {
    clearInterval(timer)
    timer = undefined
  }
}

watch(
  [visible, () => props.nodeName],
  ([open, name]) => {
    stopTimer()
    if (open && name) {
      previewPaused.value = false
      fetchMetrics()
      timer = window.setInterval(() => fetchMetrics(true), 2000)
    }
  },
  { immediate: true },
)

onUnmounted(stopTimer)
</script>

<template>
  <el-drawer
    v-model="visible"
    :title="props.nodeName"
    direction="rtl"
    size="600px"
    class="data-statistics-drawer"
  >
    <main v-loading="loading" class="stats-content">
      <div class="status-banner">
        <span class="status-pill" :class="isConnected ? 'is-online' : 'is-offline'">
          <span class="dot" />
          {{ isConnected ? $t('config.connected') : $t('config.disconnected') }}
        </span>
        <span class="status-pill is-neutral">{{ runningStateText }}</span>
      </div>

      <div class="kpi-grid">
        <div class="kpi-card">
          <div class="kpi-label">{{ $t('config.sendMsgsTotal') }}</div>
          <div class="kpi-value primary">{{ sendMsgsTotal.toLocaleString() }}</div>
          <div class="kpi-sub">{{ (latestPoint?.msg_rate ?? 0).toFixed(0) }} msg/s</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-label">{{ $t('config.successRate') }}</div>
          <div class="kpi-value" :class="sendErrsTotal > 0 ? 'warn' : 'success'">
            {{ successRateText }}
          </div>
          <div class="kpi-sub">{{ $t('config.sendMsgErrorsTotal') }}: {{ sendErrsTotal }}</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-label">{{ $t('config.sendBytes') }}</div>
          <div class="kpi-value">{{ formatBytes(sendBytesTotal) }}</div>
          <div class="kpi-sub">{{ formatBytes(latestPoint?.byte_rate ?? 0) }}/s</div>
        </div>
        <div class="kpi-card">
          <div class="kpi-label">{{ $t('config.cachedMsgs') }}</div>
          <div class="kpi-value">{{ cachedMsgs }}</div>
          <div class="kpi-sub">60s window</div>
        </div>
      </div>

      <MetricsTrendCharts v-if="visible && history.length > 0" :history="history" />
      <div v-else-if="!loading" class="empty-chart-hint">
        {{ $t('config.noHistoryTip') }}
      </div>

      <div class="details-card">
        <div class="details-title">{{ $t('config.metricDetails') }}</div>
        <div v-for="row in displayRows" :key="row.key" class="text-row">
          <span class="row-label">{{ row.label }}</span>
          <span class="row-text">{{ row.value }}</span>
        </div>
      </div>

      <RecentMessagesPanel
        :messages="recentMessages"
        :paused="previewPaused"
        @toggle-pause="previewPaused = !previewPaused"
      />
    </main>
  </el-drawer>
</template>

<style lang="scss" scoped>
.stats-content {
  padding: 0 2px 12px;
  color: #333;
}

.status-banner {
  display: flex;
  align-items: center;
  gap: 8px;
  margin-bottom: 14px;
}

.status-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 10px;
  border-radius: 999px;
  font-size: 12px;
  font-weight: 500;

  .dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background-color: currentColor;
  }

  &.is-online {
    background-color: #ecfdf5;
    color: #059669;
  }

  &.is-offline {
    background-color: #fef2f2;
    color: #dc2626;
  }

  &.is-neutral {
    background-color: #f1f5f9;
    color: #475569;
  }
}

.kpi-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px;
  margin-bottom: 16px;
}

.kpi-card {
  border: 1px solid #ebeef5;
  border-radius: 6px;
  background: #f8fafc;
  padding: 10px 14px;
}

.kpi-label {
  font-size: 12px;
  color: #64748b;
  margin-bottom: 4px;
}

.kpi-value {
  font-size: 22px;
  font-weight: 600;
  color: #1e293b;
  font-variant-numeric: tabular-nums;
  line-height: 1.25;

  &.primary {
    color: #189bfe;
  }

  &.success {
    color: #10b981;
  }

  &.warn {
    color: #f59e0b;
  }
}

.kpi-sub {
  margin-top: 4px;
  font-size: 11px;
  color: #94a3b8;
  font-variant-numeric: tabular-nums;
}

.empty-chart-hint {
  border: 1px dashed #dcdfe6;
  border-radius: 6px;
  padding: 24px 16px;
  text-align: center;
  color: #94a3b8;
  font-size: 13px;
  margin-bottom: 16px;
}

.details-card {
  border: 1px solid #ebeef5;
  border-radius: 6px;
  padding: 10px 14px;
  background-color: #ffffff;
}

.details-title {
  font-size: 13px;
  font-weight: 600;
  color: #20466c;
  margin-bottom: 8px;
}

.text-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 5px 0;
  border-bottom: 1px solid #f1f5f9;
  font-size: 13px;

  &:last-child {
    border-bottom: none;
  }
}

.row-label {
  color: var(--main-label-color);
}

.row-text {
  color: var(--card-title-color);
  font-weight: 500;
  font-variant-numeric: tabular-nums;
}
</style>
