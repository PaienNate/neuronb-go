<script setup lang="ts">
import { onBeforeUnmount, onMounted, shallowRef, useTemplateRef, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import * as echarts from 'echarts/core'
import { LineChart, type LineSeriesOption } from 'echarts/charts'
import {
  GridComponent,
  LegendComponent,
  TooltipComponent,
  type GridComponentOption,
  type LegendComponentOption,
  type TooltipComponentOption,
} from 'echarts/components'
import { CanvasRenderer } from 'echarts/renderers'
import type { MetricPoint } from '@/client/types.gen'

echarts.use([LineChart, GridComponent, LegendComponent, TooltipComponent, CanvasRenderer])

type ECOption = echarts.ComposeOption<
  LineSeriesOption | GridComponentOption | LegendComponentOption | TooltipComponentOption
>

const props = defineProps<{
  history: MetricPoint[]
}>()

const { t } = useI18n()
const msgChartEl = useTemplateRef<HTMLDivElement>('msgChartEl')
const bytesChartEl = useTemplateRef<HTMLDivElement>('bytesChartEl')
const msgChart = shallowRef<echarts.ECharts | null>(null)
const bytesChart = shallowRef<echarts.ECharts | null>(null)
let resizeObserver: ResizeObserver | null = null

function formatClock(tsMs: number): string {
  const d = new Date(tsMs)
  const hh = String(d.getHours()).padStart(2, '0')
  const mm = String(d.getMinutes()).padStart(2, '0')
  const ss = String(d.getSeconds()).padStart(2, '0')
  return `${hh}:${mm}:${ss}`
}

function renderCharts() {
  const points = props.history ?? []
  const labels = points.map((p) => formatClock(p.timestamp))
  const msgRates = points.map((p) => p.msg_rate)
  const errRates = points.map((p) => p.err_rate)
  const byteRates = points.map((p) => p.byte_rate)
  const cached = points.map((p) => p.cached_msgs)

  if (msgChart.value) {
    const opt: ECOption = {
      animationDuration: 280,
      animationDurationUpdate: 220,
      tooltip: {
        trigger: 'axis',
        backgroundColor: 'rgba(255, 255, 255, 0.96)',
        borderColor: '#e2e8f0',
        textStyle: { color: '#1e293b', fontSize: 12 },
      },
      legend: {
        top: 0,
        right: 4,
        itemWidth: 12,
        itemHeight: 8,
        textStyle: { color: '#64748b', fontSize: 11 },
      },
      grid: { left: 38, right: 12, top: 30, bottom: 24 },
      xAxis: {
        type: 'category',
        boundaryGap: false,
        data: labels,
        axisLine: { lineStyle: { color: '#e2e8f0' } },
        axisLabel: { color: '#94a3b8', fontSize: 11 },
      },
      yAxis: {
        type: 'value',
        minInterval: 1,
        splitLine: { lineStyle: { color: '#f1f5f9', type: 'dashed' } },
        axisLabel: { color: '#94a3b8', fontSize: 11 },
      },
      series: [
        {
          name: t('config.msgRateSeries'),
          type: 'line',
          smooth: 0.35,
          showSymbol: false,
          lineStyle: { width: 2, color: '#189bfe' },
          itemStyle: { color: '#189bfe' },
          areaStyle: {
            color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
              { offset: 0, color: 'rgba(24, 155, 254, 0.28)' },
              { offset: 1, color: 'rgba(24, 155, 254, 0.02)' },
            ]),
          },
          data: msgRates,
        },
        {
          name: t('config.errRateSeries'),
          type: 'line',
          smooth: 0.35,
          showSymbol: false,
          lineStyle: { width: 1.8, color: '#f56c6c' },
          itemStyle: { color: '#f56c6c' },
          data: errRates,
        },
      ],
    }
    msgChart.value.setOption(opt)
  }

  if (bytesChart.value) {
    const opt: ECOption = {
      animationDuration: 280,
      animationDurationUpdate: 220,
      tooltip: {
        trigger: 'axis',
        backgroundColor: 'rgba(255, 255, 255, 0.96)',
        borderColor: '#e2e8f0',
        textStyle: { color: '#1e293b', fontSize: 12 },
      },
      legend: {
        top: 0,
        right: 4,
        itemWidth: 12,
        itemHeight: 8,
        textStyle: { color: '#64748b', fontSize: 11 },
      },
      grid: { left: 46, right: 36, top: 30, bottom: 24 },
      xAxis: {
        type: 'category',
        boundaryGap: false,
        data: labels,
        axisLine: { lineStyle: { color: '#e2e8f0' } },
        axisLabel: { color: '#94a3b8', fontSize: 11 },
      },
      yAxis: [
        {
          type: 'value',
          minInterval: 1,
          splitLine: { lineStyle: { color: '#f1f5f9', type: 'dashed' } },
          axisLabel: { color: '#94a3b8', fontSize: 11 },
        },
        {
          type: 'value',
          minInterval: 1,
          splitLine: { show: false },
          axisLabel: { color: '#d97706', fontSize: 11 },
        },
      ],
      series: [
        {
          name: t('config.byteRateSeries'),
          type: 'line',
          smooth: 0.35,
          showSymbol: false,
          yAxisIndex: 0,
          lineStyle: { width: 2, color: '#10b981' },
          itemStyle: { color: '#10b981' },
          areaStyle: {
            color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
              { offset: 0, color: 'rgba(16, 185, 129, 0.26)' },
              { offset: 1, color: 'rgba(16, 185, 129, 0.02)' },
            ]),
          },
          data: byteRates,
        },
        {
          name: t('config.cachedSeries'),
          type: 'line',
          smooth: 0.25,
          showSymbol: false,
          yAxisIndex: 1,
          lineStyle: { width: 1.8, type: 'dashed', color: '#f59e0b' },
          itemStyle: { color: '#f59e0b' },
          data: cached,
        },
      ],
    }
    bytesChart.value.setOption(opt)
  }
}

onMounted(() => {
  if (msgChartEl.value) {
    msgChart.value = echarts.init(msgChartEl.value)
  }
  if (bytesChartEl.value) {
    bytesChart.value = echarts.init(bytesChartEl.value)
  }
  renderCharts()

  resizeObserver = new ResizeObserver(() => {
    msgChart.value?.resize()
    bytesChart.value?.resize()
  })
  if (msgChartEl.value) resizeObserver.observe(msgChartEl.value)
  if (bytesChartEl.value) resizeObserver.observe(bytesChartEl.value)
})

watch(() => props.history, renderCharts, { deep: true })

onBeforeUnmount(() => {
  resizeObserver?.disconnect()
  resizeObserver = null
  msgChart.value?.dispose()
  bytesChart.value?.dispose()
  msgChart.value = null
  bytesChart.value = null
})
</script>

<template>
  <div class="charts-wrap">
    <div class="chart-card">
      <div class="chart-title">{{ $t('config.realtimeMsgRate') }}</div>
      <div ref="msgChartEl" class="chart-canvas" />
    </div>

    <div class="chart-card">
      <div class="chart-title">{{ $t('config.realtimeThroughput') }}</div>
      <div ref="bytesChartEl" class="chart-canvas" />
    </div>
  </div>
</template>

<style lang="scss" scoped>
.charts-wrap {
  display: flex;
  flex-direction: column;
  gap: 14px;
  margin-bottom: 18px;
}

.chart-card {
  border: 1px solid #ebeef5;
  border-radius: 6px;
  background-color: #ffffff;
  padding: 12px 14px 8px;
}

.chart-title {
  font-size: 13px;
  font-weight: 600;
  color: #20466c;
  margin-bottom: 6px;
}

.chart-canvas {
  width: 100%;
  height: 175px;
}
</style>
