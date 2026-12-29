<template>
  <el-drawer
    :model-value="modelValue"
    :title="drawerTitle"
    size="660px"
    append-to-body
    @update:model-value="emit('update:modelValue', $event)"
  >
    <div v-loading="loading" class="tick-drawer-body">
      <div class="drawer-toolbar">
        <div class="meta-pills">
          <el-tag v-if="tickData?.live_auction_window" size="small" type="danger" effect="dark">
            09:15-09:25 实时演进中 (1.5秒刷新)
          </el-tag>
          <el-tag v-else-if="tickData?.source === 'checkpoints'" size="small" type="warning" effect="light">
            {{ tickData?.trade_date || '' }} 09:15/20/25 三节点演进
          </el-tag>
          <el-tag v-else-if="tickData?.source === 'hithink_snapshot'" size="small" type="info" effect="light">
            {{ tickData?.trade_date || '' }} 09:25 竞价定格
          </el-tag>
          <el-tag v-else size="small" type="success" effect="light">
            {{ tickData?.trade_date || '最近交易日' }} 09:15-09:25 逐笔回放
          </el-tag>
          <span v-if="tickData?.pre_close" class="pre-close">
            昨收 ¥{{ tickData.pre_close.toFixed(2) }}
          </span>
          <span class="tick-count">共 {{ ticks.length }} 笔快照</span>
        </div>
        <div class="toolbar-btns">
          <el-button size="small" :icon="Refresh" :loading="loading" @click="loadTicks(true)">
            刷新曲线
          </el-button>
          <el-button size="small" type="primary" plain @click="goStockDetail">
            个股详情 →
          </el-button>
        </div>
      </div>

      <!-- 09:15 / 09:20 / 09:25 关键三节点摘要 -->
      <div class="ckpt-grid">
        <div class="ckpt-card">
          <div class="ckpt-head">
            <span class="ckpt-label">09:15 试盘</span>
            <span class="ckpt-time">{{ c0915?.time || '—' }}</span>
          </div>
          <div class="ckpt-amt">{{ formatYuan(c0915?.amount_yuan) }}</div>
          <div class="ckpt-sub">
            <span>{{ c0915 ? `¥${c0915.price.toFixed(2)}` : '—' }}</span>
            <span :class="numClass(c0915?.pct)">{{ formatSignedPct(c0915?.pct) }}</span>
          </div>
        </div>

        <div class="ckpt-card is-mid" :class="{ 'is-warn': withdrawWarning }">
          <div class="ckpt-head">
            <span class="ckpt-label">09:20 不可撤单</span>
            <span class="ckpt-time">{{ c0920?.time || '—' }}</span>
          </div>
          <div class="ckpt-amt">{{ formatYuan(c0920?.amount_yuan) }}</div>
          <div class="ckpt-sub">
            <span>{{ c0920 ? `¥${c0920.price.toFixed(2)}` : '—' }}</span>
            <span :class="numClass(c0920?.pct)">{{ formatSignedPct(c0920?.pct) }}</span>
          </div>
        </div>

        <div class="ckpt-card is-final" :class="{ 'is-grab': grabSignal }">
          <div class="ckpt-head">
            <span class="ckpt-label">09:25 最终撮合</span>
            <span class="ckpt-time">{{ c0925?.time || '—' }}</span>
          </div>
          <div class="ckpt-amt">{{ formatYuan(c0925?.amount_yuan) }}</div>
          <div class="ckpt-sub">
            <span>{{ c0925 ? `¥${c0925.price.toFixed(2)}` : '—' }}</span>
            <span :class="numClass(c0925?.pct)">{{ formatSignedPct(c0925?.pct) }}</span>
          </div>
        </div>
      </div>

      <el-alert
        v-if="withdrawWarning"
        type="warning"
        :closable="false"
        show-icon
        title="09:20 显著撤单预警：09:20 匹配额较 09:15 萎缩超 50%，注意核查虚假挂单试盘。"
        class="signal-alert"
      />
      <el-alert
        v-else-if="grabSignal"
        type="error"
        :closable="false"
        show-icon
        title="09:20 后持续抢筹信号：不可撤单阶段匹配金额明显放大且价格稳健/抬升。"
        class="signal-alert"
      />

      <!-- 09:15-09:25 ECharts 演进曲线 -->
      <div class="chart-box">
        <div class="chart-title">
          <span>09:15 → 09:25 集合竞价价格涨幅 & 匹配金额演进</span>
          <span class="chart-legend-tip">虚线处为 09:20 不可撤单分界线</span>
        </div>
        <el-empty v-if="!loading && ticks.length === 0" description="暂无该股 09:15-09:25 竞价逐笔数据" />
        <div v-else ref="chartEl" class="tick-chart" />
      </div>

      <!-- 逐笔明细简表 -->
      <div v-if="ticks.length > 0" class="tick-table-wrap">
        <div class="tick-table-head">
          <span>关键逐笔明细（时间倒序）</span>
          <span class="muted">橙色柱=09:20前可撤单 · 红色柱=09:20后真金白银</span>
        </div>
        <el-table :data="reversedTicks" size="small" height="230" border>
          <el-table-column prop="time" label="时间" width="90" />
          <el-table-column label="匹配价" width="84" align="right">
            <template #default="{ row }">
              <span>¥{{ row.price.toFixed(2) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="竞价涨幅" width="92" align="right">
            <template #default="{ row }">
              <span :class="numClass(row.pct)">{{ formatSignedPct(row.pct) }}</span>
            </template>
          </el-table-column>
          <el-table-column label="匹配手数" width="100" align="right">
            <template #default="{ row }">
              <span>{{ Math.round(row.volume_hands).toLocaleString() }}手</span>
            </template>
          </el-table-column>
          <el-table-column label="匹配金额" align="right">
            <template #default="{ row }">
              <strong :class="row.time >= '09:20:00' ? 'is-up' : 'is-amber'">
                {{ formatYuan(row.amount_yuan) }}
              </strong>
            </template>
          </el-table-column>
        </el-table>
      </div>
    </div>
  </el-drawer>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { Refresh } from '@element-plus/icons-vue'
import * as echarts from 'echarts'
import {
  getStockAuctionTicks,
  type AuctionTickPoint,
  type AuctionTicksResponse
} from '@/api/auction-monitor'

const props = defineProps<{
  modelValue: boolean
  stockCode: string
  stockName?: string
  tradeDate?: string
}>()

const emit = defineEmits<{
  (e: 'update:modelValue', value: boolean): void
}>()

const router = useRouter()
const loading = ref(false)
const tickData = ref<AuctionTicksResponse | null>(null)
const chartEl = ref<HTMLDivElement | null>(null)
let chartInst: echarts.ECharts | null = null
let pollTimer: ReturnType<typeof setInterval> | null = null

const ticks = computed<AuctionTickPoint[]>(() => tickData.value?.ticks || [])
const reversedTicks = computed(() => [...ticks.value].reverse())
const c0915 = computed(() => tickData.value?.checkpoints?.['0915'] || null)
const c0920 = computed(() => tickData.value?.checkpoints?.['0920'] || null)
const c0925 = computed(() => tickData.value?.checkpoints?.['0925'] || null)

const withdrawWarning = computed(() => {
  const a15 = c0915.value?.amount_yuan || 0
  const a20 = c0920.value?.amount_yuan
  return a15 > 0 && a20 != null && a20 < a15 * 0.5
})

const grabSignal = computed(() => {
  const a20 = c0920.value?.amount_yuan || 0
  const a25 = c0925.value?.amount_yuan || 0
  const p20 = c0920.value?.pct ?? -99
  const p25 = c0925.value?.pct ?? -99
  return a20 > 0 && a25 >= a20 * 1.6 && p25 >= p20
})

const drawerTitle = computed(() => {
  const name = props.stockName || tickData.value?.stock_name || props.stockCode
  return `${name} (${props.stockCode}) · 09:15-09:25 竞价演进曲线`
})

function numClass(val?: number | null): string {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

function formatSignedPct(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

function formatYuan(val?: number | null): string {
  if (val == null || Number.isNaN(val) || val === 0) return '—'
  const abs = Math.abs(val)
  if (abs >= 1e8) return `${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${(abs / 1e4).toFixed(0)}万`
  return `${abs.toFixed(0)}元`
}

function stopPoll() {
  if (pollTimer) {
    clearInterval(pollTimer)
    pollTimer = null
  }
}

function renderChart() {
  if (!chartEl.value || ticks.value.length === 0) return
  if (!chartInst) {
    chartInst = echarts.init(chartEl.value)
  }
  const times = ticks.value.map(t => t.time)
  const pcts = ticks.value.map(t => (t.pct != null ? Number(t.pct.toFixed(2)) : null))
  const amtsWan = ticks.value.map(t => ({
    value: Number((t.amount_yuan / 1e4).toFixed(1)),
    itemStyle: {
      color: t.time >= '09:20:00' ? 'rgba(220, 38, 38, 0.55)' : 'rgba(245, 158, 11, 0.45)'
    }
  }))

  const boundaryIdx = times.findIndex(t => t >= '09:20:00')
  const markLineData =
    boundaryIdx >= 0
      ? [
          {
            xAxis: times[boundaryIdx],
            name: '09:20',
            label: { formatter: '09:20 不可撤单', color: '#d97706', fontWeight: 700, fontSize: 11 },
            lineStyle: { color: '#f59e0b', type: 'dashed' as const, width: 1.5 }
          }
        ]
      : []

  const lastPct = ticks.value[ticks.value.length - 1]?.pct ?? 0
  const lineColor = lastPct >= 0 ? '#dc2626' : '#059669'

  chartInst.setOption({
    grid: { left: 48, right: 56, top: 34, bottom: 32 },
    tooltip: {
      trigger: 'axis',
      formatter: (params: any) => {
        const list = Array.isArray(params) ? params : [params]
        const idx = list[0]?.dataIndex ?? 0
        const pt = ticks.value[idx]
        if (!pt) return ''
        const phase = pt.time >= '09:20:00' ? '不可撤单阶段' : '可撤单试盘阶段'
        return [
          `<strong>${pt.time}</strong> <span style="color:#64748b">(${phase})</span>`,
          `匹配价：¥${pt.price.toFixed(2)} (${formatSignedPct(pt.pct)})`,
          `匹配额：<strong>${formatYuan(pt.amount_yuan)}</strong> (${Math.round(pt.volume_hands).toLocaleString()}手)`
        ].join('<br/>')
      }
    },
    xAxis: {
      type: 'category',
      data: times,
      axisLabel: { fontSize: 10, color: '#64748b' }
    },
    yAxis: [
      {
        type: 'value',
        name: '涨幅%',
        nameTextStyle: { fontSize: 10, color: '#64748b' },
        axisLabel: { fontSize: 10, color: '#64748b', formatter: '{value}%' },
        splitLine: { lineStyle: { type: 'dashed', color: '#e2e8f0' } }
      },
      {
        type: 'value',
        name: '匹配额(万)',
        nameTextStyle: { fontSize: 10, color: '#64748b' },
        axisLabel: { fontSize: 10, color: '#64748b' },
        splitLine: { show: false }
      }
    ],
    series: [
      {
        name: '匹配金额',
        type: 'bar',
        yAxisIndex: 1,
        barMaxWidth: 8,
        data: amtsWan
      },
      {
        name: '竞价涨幅',
        type: 'line',
        yAxisIndex: 0,
        smooth: false,
        showSymbol: ticks.value.length <= 30,
        symbolSize: 4,
        lineStyle: { color: lineColor, width: 2 },
        itemStyle: { color: lineColor },
        data: pcts,
        markLine: {
          symbol: 'none',
          silent: true,
          data: markLineData
        }
      }
    ]
  })
}

async function loadTicks(force = false) {
  if (!props.stockCode) return
  loading.value = true
  try {
    tickData.value = await getStockAuctionTicks(props.stockCode, {
      trade_date: props.tradeDate || undefined,
      force
    })
    await nextTick()
    renderChart()
    stopPoll()
    if (props.modelValue && tickData.value?.live_auction_window) {
      pollTimer = setInterval(() => {
        void loadTicks(false)
      }, 1500)
    }
  } finally {
    loading.value = false
  }
}

function goStockDetail() {
  emit('update:modelValue', false)
  router.push(`/stock/${props.stockCode}`)
}

watch(
  () => [props.modelValue, props.stockCode, props.tradeDate],
  ([visible, code]) => {
    stopPoll()
    if (visible && code) {
      void loadTicks(false)
    } else if (!visible && chartInst) {
      chartInst.dispose()
      chartInst = null
    }
  }
)

onBeforeUnmount(() => {
  stopPoll()
  if (chartInst) {
    chartInst.dispose()
    chartInst = null
  }
})
</script>

<style lang="scss" scoped>
.tick-drawer-body {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.drawer-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;

  .meta-pills,
  .toolbar-btns {
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .pre-close,
  .tick-count {
    font-size: 12px;
    color: #64748b;
  }
}

.ckpt-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 8px;
}

.ckpt-card {
  padding: 10px 12px;
  border-radius: 8px;
  border: 1px solid #e2e8f0;
  background: #f8fafc;

  &.is-mid {
    border-color: #fde68a;
    background: #fffbeb;
  }

  &.is-warn {
    border-color: #f59e0b;
    background: #fef3c7;
  }

  &.is-final {
    border-color: #fecaca;
    background: #fef2f2;
  }

  &.is-grab {
    border-color: #ef4444;
    background: #fee2e2;
  }

  .ckpt-head {
    display: flex;
    justify-content: space-between;
    font-size: 11.5px;
    color: #64748b;
  }

  .ckpt-label {
    font-weight: 700;
    color: #334155;
  }

  .ckpt-amt {
    margin: 4px 0 2px;
    font-size: 18px;
    font-weight: 800;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    color: #0f172a;
  }

  .ckpt-sub {
    display: flex;
    justify-content: space-between;
    font-size: 12px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  }
}

.signal-alert {
  padding: 6px 10px;
}

.chart-box {
  border: 1px solid #e2e8f0;
  border-radius: 8px;
  padding: 10px 12px;
  background: #fff;

  .chart-title {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 6px;
    font-size: 12.5px;
    font-weight: 700;
    color: #1e293b;
  }

  .chart-legend-tip {
    font-size: 11px;
    font-weight: 500;
    color: #d97706;
  }

  .tick-chart {
    width: 100%;
    height: 300px;
  }
}

.tick-table-wrap {
  .tick-table-head {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 6px;
    font-size: 12px;
    font-weight: 700;
  }
}

.is-up {
  color: #dc2626;
  font-weight: 700;
}

.is-down {
  color: #059669;
  font-weight: 700;
}

.is-amber {
  color: #d97706;
  font-weight: 600;
}

.muted {
  color: #64748b;
  font-weight: 400;
}
</style>
