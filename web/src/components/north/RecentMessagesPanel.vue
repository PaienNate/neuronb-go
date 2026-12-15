<script setup lang="ts">
import { computed, ref } from 'vue'
import { ElMessage } from 'element-plus'
import type { RecentMessage } from '@/client/types.gen'

const props = defineProps<{
  messages: RecentMessage[]
  paused: boolean
}>()

const emit = defineEmits<{
  'toggle-pause': []
}>()

const MAX_COLLAPSED_CHARS = 1200
const expandedKeys = ref<Record<string, boolean>>({})

interface DisplayMessage {
  key: string
  timeText: string
  target: string
  sizeText: string
  error: string
  formatted: string
  truncated: string
  isLong: boolean
  raw: string
}

function formatTime(ts: number): string {
  if (!ts) return '--:--:--'
  const d = new Date(ts)
  const pad = (n: number, len = 2) => String(n).padStart(len, '0')
  return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`
}

function formatSize(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`
}

function formatPayload(raw: string): string {
  const trimmed = raw.trim()
  if (!trimmed) return ''
  if (trimmed.startsWith('{') || trimmed.startsWith('[')) {
    try {
      return JSON.stringify(JSON.parse(trimmed), null, 2)
    } catch {
      return raw
    }
  }
  return raw
}

const displayMessages = computed<DisplayMessage[]>(() =>
  props.messages.map((msg, idx) => {
    const formatted = formatPayload(msg.payload ?? '')
    const isLong = formatted.length > MAX_COLLAPSED_CHARS
    return {
      key: `${msg.timestamp}-${msg.target}-${idx}`,
      timeText: formatTime(msg.timestamp),
      target: msg.target || '-',
      sizeText: formatSize(msg.size ?? 0),
      error: msg.error ?? '',
      formatted,
      truncated: isLong ? `${formatted.slice(0, MAX_COLLAPSED_CHARS)}\n...` : formatted,
      isLong,
      raw: msg.payload ?? '',
    }
  }),
)

function toggleExpand(key: string) {
  expandedKeys.value[key] = !expandedKeys.value[key]
}

async function copyPayload(text: string) {
  try {
    await navigator.clipboard.writeText(text)
    ElMessage.success('已复制报文内容')
  } catch {
    ElMessage.warning('浏览器不支持剪贴板写入，请手动选中复制')
  }
}
</script>

<template>
  <section class="preview-card">
    <div class="preview-header">
      <div class="preview-title-wrap">
        <span class="preview-title">{{ $t('config.recentPayloads') }}</span>
        <span class="count-badge">{{ displayMessages.length }}</span>
      </div>
      <el-button
        v-if="displayMessages.length > 0"
        size="small"
        text
        type="primary"
        @click="emit('toggle-pause')"
      >
        {{ props.paused ? '继续刷新' : '暂停刷新' }}
      </el-button>
    </div>

    <div v-if="displayMessages.length === 0" class="empty-preview">
      {{ $t('config.noRecentPayloads') }}
    </div>

    <div v-else class="message-list">
      <article v-for="item in displayMessages" :key="item.key" class="message-item">
        <header class="message-meta">
          <div class="meta-left">
            <span class="status-tag" :class="item.error ? 'is-err' : 'is-ok'">
              {{ item.error ? 'ERR' : 'OK' }}
            </span>
            <span class="target-text" :title="item.target">{{ item.target }}</span>
          </div>
          <div class="meta-right">
            <span class="meta-chip">{{ item.sizeText }}</span>
            <span class="meta-time">{{ item.timeText }}</span>
            <el-button size="small" link type="primary" @click="copyPayload(item.formatted || item.raw)">
              复制
            </el-button>
          </div>
        </header>

        <div v-if="item.error" class="error-line">{{ item.error }}</div>

        <pre class="payload-code">{{ expandedKeys[item.key] ? item.formatted : item.truncated }}</pre>

        <div v-if="item.isLong" class="expand-bar">
          <el-button size="small" link type="primary" @click="toggleExpand(item.key)">
            {{ expandedKeys[item.key] ? '收起' : `展开完整报文 (${item.formatted.length} 字符)` }}
          </el-button>
        </div>
      </article>
    </div>
  </section>
</template>

<style lang="scss" scoped>
.preview-card {
  margin-top: 14px;
  border: 1px solid #ebeef5;
  border-radius: 6px;
  padding: 12px 14px;
  background-color: #ffffff;
}

.preview-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 10px;
}

.preview-title-wrap {
  display: flex;
  align-items: center;
  gap: 8px;
}

.preview-title {
  font-size: 13px;
  font-weight: 600;
  color: #20466c;
}

.count-badge {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  min-width: 20px;
  height: 18px;
  padding: 0 6px;
  border-radius: 999px;
  background-color: #eff6ff;
  color: #189bfe;
  font-size: 11px;
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}

.empty-preview {
  border: 1px dashed #dcdfe6;
  border-radius: 6px;
  padding: 18px 12px;
  text-align: center;
  color: #94a3b8;
  font-size: 12px;
}

.message-list {
  display: flex;
  flex-direction: column;
  gap: 10px;
  max-height: 460px;
  overflow-y: auto;
  padding-right: 2px;
}

.message-item {
  flex-shrink: 0;
  border: 1px solid #e2e8f0;
  border-radius: 6px;
  background-color: #f8fafc;
  overflow: hidden;
}

.message-meta {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 6px 10px;
  background-color: #f1f5f9;
  border-bottom: 1px solid #e2e8f0;
  font-size: 12px;
}

.meta-left {
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
  flex: 1;
}

.meta-right {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
}

.status-tag {
  padding: 1px 6px;
  border-radius: 4px;
  font-size: 10px;
  font-weight: 600;
  letter-spacing: 0.02em;
  flex-shrink: 0;

  &.is-ok {
    background-color: #dcfce7;
    color: #15803d;
  }

  &.is-err {
    background-color: #fee2e2;
    color: #b91c1c;
  }
}

.target-text {
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 11px;
  color: #1e293b;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.meta-chip {
  color: #64748b;
  font-size: 11px;
  font-variant-numeric: tabular-nums;
}

.meta-time {
  color: #64748b;
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 11px;
}

.error-line {
  padding: 5px 10px;
  background-color: #fef2f2;
  color: #b91c1c;
  font-size: 12px;
  border-bottom: 1px solid #fecaca;
  word-break: break-all;
}

.payload-code {
  margin: 0;
  padding: 8px 10px;
  font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
  font-size: 11.5px;
  line-height: 1.45;
  color: #0f172a;
  background-color: #ffffff;
  white-space: pre-wrap;
  word-break: break-word;
  max-height: 220px;
  overflow-y: auto;
}

.expand-bar {
  display: flex;
  justify-content: flex-end;
  padding: 2px 10px 6px;
  background-color: #ffffff;
  border-top: 1px dashed #f1f5f9;
}
</style>
