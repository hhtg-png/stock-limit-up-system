<template>
  <div class="stock-detail" v-loading="loading">
    <section class="stock-hero">
      <div class="stock-title-block">
        <div class="stock-name-row">
          <h2>{{ resolvedStockName }}</h2>
          <span class="stock-code">{{ stockCode }}</span>
          <el-tag v-if="stockInfo.market" size="small">{{ stockInfo.market }}</el-tag>
          <el-tag
            v-if="stockProfile?.valuation?.pe_ttm != null && stockProfile.valuation.pe_ttm < 0"
            size="small"
            type="warning"
            effect="plain"
          >
            亏损
          </el-tag>
          <el-tag
            v-if="stockProfile?.abnormal_history?.length && !stockProfile?.abnormal_current?.length"
            size="small"
            type="info"
            effect="plain"
          >
            近期曾触发监管
          </el-tag>
        </div>
        <div class="status-tags">
          <template v-if="hasLimitUpRecord">
            <el-tag v-if="stockInfo.continuous_limit_up_days && stockInfo.continuous_limit_up_days > 1" type="danger" size="small">
              {{ stockInfo.continuous_limit_up_days }}连板
            </el-tag>
            <el-tag :type="stockInfo.is_final_sealed ? 'danger' : 'warning'" size="small">
              {{ stockInfo.is_final_sealed ? '涨停封板' : '开板' }}
            </el-tag>
            <el-tag v-if="stockInfo.reason_category" type="success" size="small">{{ stockInfo.reason_category }}</el-tag>
            <el-tag v-if="stockInfo.first_limit_up_time" size="small">首封 {{ formatTime(stockInfo.first_limit_up_time) }}</el-tag>
            <el-tag size="small">开板 {{ stockInfo.open_count ?? 0 }} 次</el-tag>
          </template>
          <template v-else-if="stockProfile?.valuation">
            <el-tag size="small" type="info" effect="plain">PE-TTM {{ formatMetricNum(stockProfile.valuation.pe_ttm) }}</el-tag>
            <el-tag size="small" type="info" effect="plain">PB {{ formatMetricNum(stockProfile.valuation.pb_mrq) }}</el-tag>
            <el-tag v-if="stockProfile.auction?.float_market_cap" size="small" type="info" effect="plain">
              流通值 {{ formatYuanAmount(stockProfile.auction.float_market_cap) }}
            </el-tag>
          </template>
        </div>
      </div>

      <div class="price-summary">
        <div class="price-main-block">
          <div class="price-main" :class="heroPriceClass">{{ formatPrice(heroLastPrice) }}</div>
          <div v-if="heroChangePct != null" class="price-change-sub" :class="heroPriceClass">
            {{ heroChangePct > 0 ? '+' : '' }}{{ heroChangePct.toFixed(2) }}%
          </div>
        </div>
        <div v-if="hasLimitUpRecord" class="summary-item"><span>涨停价</span><strong>{{ formatPrice(stockInfo.limit_up_price) }}</strong></div>
        <div v-if="hasLimitUpRecord" class="summary-item"><span>封单</span><strong>{{ formatWanAmount(stockInfo.seal_amount) }}</strong></div>
        <div v-if="hasLimitUpRecord" class="summary-item"><span>换手</span><strong>{{ formatTurnoverRate(stockInfo.turnover_rate) }}</strong></div>
        <div v-if="!hasLimitUpRecord && stockProfile?.price?.turnover" class="summary-item">
          <span>成交额</span><strong>{{ formatYuanAmount(stockProfile.price.turnover) }}</strong>
        </div>
        <div v-if="!hasLimitUpRecord && stockProfile?.auction?.float_market_cap" class="summary-item">
          <span>流通市值</span><strong>{{ formatYuanAmount(stockProfile.auction.float_market_cap) }}</strong>
        </div>
        <div v-if="!hasLimitUpRecord && stockProfile?.price?.high_price" class="summary-item">
          <span>最高/最低</span><strong>{{ formatPrice(stockProfile.price.high_price) }} / {{ formatPrice(stockProfile.price.low_price) }}</strong>
        </div>
      </div>

      <el-button :type="isWatched ? 'warning' : 'default'" :icon="Star" @click="toggleWatch">
        {{ isWatched ? '已加自选' : '加入自选' }}
      </el-button>
    </section>

    <!-- 严重异动 / 重点监控 监管预警横幅 -->
    <el-alert
      v-for="(ab, abIdx) in stockProfile?.abnormal_current || []"
      :key="abIdx"
      type="error"
      show-icon
      :closable="false"
      :title="`监管预警：该股当前处于【${ab.monitor_label || '重点监控'}】期间（${formatMsDate(ab.start_date_ms)} ~ ${formatMsDate(ab.end_date_ms) || '持续中'}），注意监管停牌与高位回撤风险！`"
    />

    <section v-if="hotRankInfo || liveMentions.length > 0" class="stock-cross-signals">
      <div v-if="hotRankInfo" class="signal-chip" @click="router.push('/hot-rank')">
        <el-tag type="danger" size="small" effect="dark">人气热榜 #{{ hotRankInfo.rank }}</el-tag>
        <span>热度 {{ hotRankInfo.heat_score.toFixed(1) }} · {{ hotRankInfo.board_count }}/4 榜覆盖</span>
        <span v-if="hotRankInfo.consensus_score != null">· 共识度 {{ hotRankInfo.consensus_score }}</span>
      </div>
      <div v-if="liveMentions.length > 0" class="signal-chip" @click="router.push('/live-review')">
        <el-tag type="primary" size="small" effect="dark">直播复盘提及 {{ liveMentions.length }} 次</el-tag>
        <span>最近：{{ liveMentions[0].live_date }} {{ liveMentions[0].anchor_name }} · {{ liveMentions[0].title }}</span>
      </div>
    </section>

    <nav class="mobile-detail-anchors" aria-label="个股详情移动端分区">
      <a href="#stock-chart">图表</a>
      <a href="#stock-trading">盘口</a>
      <a href="#stock-timeline">时间线</a>
      <a href="#stock-core">数据</a>
      <a href="#stock-l2">L2快照</a>
      <a href="#stock-intel">情报</a>
    </nav>

    <section class="detail-workbench">
      <div id="stock-chart" class="chart-panel">
        <div class="panel-header">
          <h3>K线与叠加走势</h3>
          <div class="chart-actions">
            <el-button-group>
              <el-button :type="activePeriod === 'timeline' ? 'primary' : 'default'" size="small" @click="setPeriod('timeline')">分时</el-button>
              <el-button :type="activePeriod === 'day' ? 'primary' : 'default'" size="small" @click="setPeriod('day')">日K</el-button>
              <el-button :type="activePeriod === 'week' ? 'primary' : 'default'" size="small" @click="setPeriod('week')">周K</el-button>
              <el-button :type="activePeriod === 'month' ? 'primary' : 'default'" size="small" @click="setPeriod('month')">月K</el-button>
            </el-button-group>
            <el-button size="small" :type="showLimitUpHighlight ? 'danger' : 'default'" @click="toggleLimitUpHighlight">涨停变色</el-button>
            <el-button size="small" :type="showOverlay ? 'primary' : 'default'" @click="toggleOverlay">叠加标的</el-button>
            <el-button size="small" :icon="Plus" @click="zoomChart(8)" />
            <el-button size="small" :icon="Minus" @click="zoomChart(-8)" />
            <el-button size="small" :icon="Refresh" @click="fetchChartData" />
          </div>
        </div>
        <div class="chart-meta">
          <span class="legend stock"></span>{{ stockInfo.stock_name || stockCode }}
          <button
            v-for="ma in MA_CONFIGS"
            :key="ma.name"
            type="button"
            class="ma-toggle"
            :class="{ active: isMaActive(ma.name) }"
            :style="{ '--ma-color': ma.color }"
            @click="toggleMa(ma.name)"
          >
              <span class="legend ma" :style="{ background: ma.color }"></span><span>{{ ma.name }}</span>
          </button>
        </div>
        <div class="overlay-manager">
          <div class="overlay-input">
            <el-autocomplete
              v-model="overlayInput"
              size="small"
              clearable
              value-key="display"
              :fetch-suggestions="searchOverlaySuggestions"
              :trigger-on-focus="false"
              :debounce="220"
              :loading="overlaySearchLoading"
              placeholder="代码 / 拼音 / 名称"
              @select="selectOverlaySuggestion"
              @keyup.enter="addOverlaySymbol"
            />
            <el-button size="small" @click="addOverlaySymbol">添加</el-button>
            <el-button size="small" plain @click="addQuickOverlay('000001.SH', '上证指数')">+上证</el-button>
            <el-button size="small" plain @click="addQuickOverlay('399001.SZ', '深证成指')">+深证</el-button>
            <el-button size="small" plain @click="addQuickOverlay('399006.SZ', '创业板指')">+创业板</el-button>
          </div>
          <div class="overlay-tags">
            <el-tag
              v-for="(symbol, index) in overlaySymbols"
              :key="symbol"
              size="small"
              closable
              :disable-transitions="true"
              :style="{
                '--overlay-color': getOverlayBaseColor(index),
                '--overlay-limit-color': getOverlayLimitColor(index)
              }"
              @close="removeOverlaySymbol(symbol)"
            >
              {{ formatOverlayTag(symbol) }}
            </el-tag>
          </div>
        </div>
        <div ref="chartRef" v-loading="chartLoading" class="chart-container" :style="{ height: chartHeight }"></div>
      </div>

      <aside id="stock-trading" class="side-panels">
        <!-- 同花顺官方集合竞价深度诊断 -->
        <div v-if="stockProfile?.auction" class="side-card auction-diag-card">
          <div class="panel-header compact">
            <h3>集合竞价诊断</h3>
            <el-tag size="small" type="primary" effect="plain">
              {{ stockProfile.auction.auction_phase === 'live' ? '竞价实时' : '竞价终态' }}
            </el-tag>
          </div>
          <div class="auction-diag-grid">
            <div class="diag-cell">
              <span>竞价价 / 涨幅</span>
              <strong :class="signedClass(stockProfile.auction.auction_pct)">
                {{ formatPrice(stockProfile.auction.auction_price) }}
                ({{ formatSignedPctVal(stockProfile.auction.auction_pct) }})
              </strong>
            </div>
            <div class="diag-cell">
              <span>竞价金额</span>
              <strong>{{ formatYuanAmount(stockProfile.auction.auction_amount) }}</strong>
            </div>
            <div class="diag-cell">
              <span>未匹配量</span>
              <strong :class="signedClass(stockProfile.auction.auction_unmatched)">
                {{ formatSignedHands(stockProfile.auction.auction_unmatched) }}
              </strong>
            </div>
            <div class="diag-cell">
              <span>竞昨比</span>
              <strong :class="(stockProfile.auction.auction_yesterday_ratio_pct || 0) >= 5 ? 'up' : ''">
                {{ stockProfile.auction.auction_yesterday_ratio_pct != null ? `${stockProfile.auction.auction_yesterday_ratio_pct.toFixed(2)}%` : '-' }}
              </strong>
            </div>
            <div class="diag-cell">
              <span>竞价换手</span>
              <strong>{{ stockProfile.auction.auction_turnover_pct != null ? `${stockProfile.auction.auction_turnover_pct.toFixed(2)}%` : '-' }}</strong>
            </div>
            <div class="diag-cell">
              <span>竞价量比</span>
              <strong>{{ formatMetricNum(stockProfile.auction.auction_volume_ratio) }}</strong>
            </div>
          </div>
        </div>

        <div class="side-card">
          <div class="panel-header compact"><h3>盘口</h3></div>
          <div class="orderbook">
            <div v-for="i in 3" :key="'ask' + i" class="book-row">
              <span>卖{{ 4 - i }}</span>
              <strong class="down">{{ formatPrice(orderBook.ask_prices?.[3 - i]) }}</strong>
              <span>{{ orderBook.ask_volumes?.[3 - i] || '-' }}</span>
            </div>
            <div class="current-row">
              <span>当前涨停价</span>
              <strong>{{ formatPrice(orderBook.current_price || stockInfo.limit_up_price) }}</strong>
            </div>
            <div v-for="i in 3" :key="'bid' + i" class="book-row">
              <span>买{{ i }}</span>
              <strong class="up">{{ formatPrice(orderBook.bid_prices?.[i - 1]) }}</strong>
              <span>{{ orderBook.bid_volumes?.[i - 1] || '-' }}</span>
            </div>
          </div>
        </div>

        <div class="side-card">
          <div class="panel-header compact">
            <h3>大单成交</h3>
            <span class="threshold-hint">≥{{ bigOrderThreshold }}手</span>
          </div>
          <div class="bigorder-list">
            <div v-if="filteredBigOrders.length === 0" class="empty-hint">暂无大单</div>
            <div v-for="order in filteredBigOrders" :key="order.id" class="bigorder-item" :class="order.direction">
              <span>{{ formatTime(order.trade_time) }}</span>
              <strong>{{ order.direction === 'buy' ? '买' : '卖' }}</strong>
              <span>{{ formatPrice(order.trade_price) }}</span>
              <span>{{ formatYuanAmount(order.trade_amount) }}</span>
            </div>
          </div>
        </div>
      </aside>

      <div id="stock-timeline" class="timeline-panel">
        <div class="panel-header compact"><h3>涨停时间线</h3></div>
        <div class="timeline-grid">
          <div v-for="item in timelineData" :key="item.change_time" class="timeline-event" :class="item.status">
            <span>{{ formatTime(item.change_time) }}</span>
            <strong>{{ getStatusText(item.status) }}</strong>
            <small>{{ item.price ? formatPrice(item.price) : '' }} {{ item.seal_amount ? '封单 ' + formatWanAmount(item.seal_amount) : '' }}</small>
          </div>
          <div v-if="timelineData.length === 0" class="empty-hint">暂无封板变化记录</div>
        </div>
      </div>

      <div id="stock-core" class="info-panel">
        <div class="panel-header compact"><h3>核心数据与估值</h3></div>
        <div class="info-grid">
          <div class="info-item"><span>题材</span><strong>{{ stockInfo.reason_category || '-' }}</strong></div>
          <div class="info-item"><span>行业</span><strong>{{ stockInfo.industry || '-' }}</strong></div>
          <div class="info-item"><span>成交额</span><strong>{{ stockInfo.amount ? formatWanAmount(stockInfo.amount) : formatYuanAmount(stockProfile?.price?.turnover) }}</strong></div>
          <div class="info-item"><span>流通市值</span><strong>{{ formatYuanAmount(stockProfile?.auction?.float_market_cap) }}</strong></div>
          <div class="info-item"><span>PE-TTM / PB</span><strong>{{ formatMetricNum(stockProfile?.valuation?.pe_ttm) }} / {{ formatMetricNum(stockProfile?.valuation?.pb_mrq) }}</strong></div>
          <div class="info-item"><span>PS / PCF</span><strong>{{ formatMetricNum(stockProfile?.valuation?.ps_ttm) }} / {{ formatMetricNum(stockProfile?.valuation?.pcf_ttm) }}</strong></div>
          <div class="info-item"><span>今开 / 昨收</span><strong>{{ formatPrice(stockProfile?.price?.open_price) }} / {{ formatPrice(stockProfile?.price?.prev_price) }}</strong></div>
          <div class="info-item"><span>涨停原因</span><strong>{{ stockInfo.limit_up_reason || '-' }}</strong></div>
        </div>
      </div>
    </section>

    <StockL2SnapPanel :stock-code="stockCode" :stock-name="resolvedStockName" />

    <StockIntelPanel :stock-code="stockCode" />
  </div>
</template>

<script setup lang="ts">
import { ref, computed, onMounted, onUnmounted, watch, nextTick } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { Minus, Plus, Refresh, Star } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import * as echarts from 'echarts'
import { getLimitUpDetail } from '@/api/limit-up'
import { getOrderBook, getBigOrders, getTimeline, getKline, getCompareSeries, searchStocks } from '@/api/market'
import { getHotRankSummary } from '@/api/hot-rank'
import { getLiveReviewList } from '@/api/live-reviews'
import { getStockProfileBundle } from '@/api/dragon-tiger'
import StockIntelPanel from '@/components/StockIntelPanel.vue'
import StockL2SnapPanel from '@/components/StockL2SnapPanel.vue'
import { useConfigStore } from '@/stores/config'
import { useWatchlistStore } from '@/stores/watchlist'
import type { LimitUpDetail, LimitUpStatusChange } from '@/types/limit-up'
import type { OrderBook, BigOrder, KlinePeriod, KlinePoint, CompareSeries, ComparePoint, StockSearchItem } from '@/types/market'
import type { HotRankStockItem } from '@/types/hot-rank'
import type { LiveReviewItem } from '@/types/live-review'
import type { StockProfileBundle } from '@/types/dragon-tiger'

const route = useRoute()
const configStore = useConfigStore()

const stockCode = computed(() => route.params.code as string)

const loading = ref(false)
const stockInfo = ref<Partial<LimitUpDetail>>({})
const stockProfile = ref<StockProfileBundle | null>(null)
const timelineData = ref<LimitUpStatusChange[]>([])
const orderBook = ref<Partial<OrderBook>>({})
const bigOrders = ref<BigOrder[]>([])

const hasLimitUpRecord = computed(() =>
  Boolean(stockInfo.value.first_limit_up_time || stockInfo.value.limit_up_price || stockInfo.value.is_final_sealed)
)
const resolvedStockName = computed(
  () => stockInfo.value.stock_name || stockProfile.value?.auction?.name || stockProfile.value?.valuation?.name || stockCode.value
)
const heroLastPrice = computed(
  () => stockProfile.value?.price?.last_price ?? stockInfo.value.current_price ?? stockInfo.value.limit_up_price
)
const heroChangePct = computed(() => stockProfile.value?.price?.price_change_ratio_pct ?? null)
const heroPriceClass = computed(() => {
  const pct = heroChangePct.value
  if (pct == null || pct === 0) return ''
  return pct > 0 ? 'up' : 'down'
})

function formatMetricNum(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '-'
  return val.toFixed(2)
}

function formatSignedPctVal(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '-'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

function formatSignedHands(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '-'
  const sign = val > 0 ? '+' : ''
  return `${sign}${val.toFixed(0)}手`
}

function signedClass(val?: number | null): string {
  if (val == null || val === 0) return ''
  return val > 0 ? 'up' : 'down'
}

function formatMsDate(ms?: number | null): string {
  if (!ms) return ''
  const d = new Date(ms)
  if (Number.isNaN(d.getTime())) return ''
  const y = d.getFullYear()
  const m = String(d.getMonth() + 1).padStart(2, '0')
  const day = String(d.getDate()).padStart(2, '0')
  return `${y}-${m}-${day}`
}

function addQuickOverlay(symbol: string, name: string) {
  showOverlay.value = true
  addResolvedOverlaySymbol(symbol, name)
}

const chartRef = ref<HTMLElement>()
let chart: echarts.ECharts | null = null
let chartResizeObserver: ResizeObserver | undefined
let latestChartRequest = 0
let refreshTimer: ReturnType<typeof setInterval> | null = null

const activePeriod = ref<KlinePeriod>('day')
const renderedPeriod = ref<KlinePeriod>('day')
const compactChart = ref(false)
const MAX_OVERLAY_SYMBOLS = 12
const OVERLAY_STORAGE_KEY = 'stock-detail-overlays-v1'
const chartLoading = ref(false)
const klineData = ref<KlinePoint[]>([])
const intradayData = ref<any[]>([])
const overlayTimelineSeries = ref<TimelineOverlaySeries[]>([])
const compareSeries = ref<CompareSeries[]>([])
const overlaySelections = ref(loadOverlaySelections())
const overlaySymbols = computed(() => overlaySelections.value.map(item => item.symbol))
const overlayLabels = computed(() => Object.fromEntries(overlaySelections.value.map(item => [item.symbol, item.name])))
const overlayInput = ref('')
const overlaySearchLoading = ref(false)
const showLimitUpHighlight = ref(true)
const showOverlay = ref(true)
const KLINE_UP_COLOR = '#ef232a'
const KLINE_DOWN_COLOR = '#14a058'
const KLINE_LIMIT_UP_COLOR = '#b00020'
const OVERLAY_COLORS = [
  '#2563eb', '#b45309', '#059669', '#7c3aed', '#0891b2', '#be185d',
  '#4d7c0f', '#c2410c', '#475569', '#0f766e', '#a21caf', '#4338ca'
]
const MA_CONFIGS = [
  { name: 'MA3', window: 3, color: '#f97316', width: 1.2 },
  { name: 'MA5', window: 5, color: '#7c3aed', width: 1.2 },
  { name: 'MA10', window: 10, color: '#0f766e', width: 1.2 },
  { name: 'MA480', window: 480, color: '#111827', width: 1.8 }
]
const activeMaNames = ref(MA_CONFIGS.map(ma => ma.name))
const MAIN_GRID_HEIGHT = 320
const COMPACT_GRID_HEIGHT = 240
const TWO_COLUMN_MIN_WIDTH = 760
const VOLUME_GRID_HEIGHT = 88
const GRID_TOP = 36
const GRID_GAP = 24
const GRID_BOTTOM_SPACE = 54

interface OverlaySuggestion extends StockSearchItem {
  value: string
  display: string
}

interface OverlaySelection {
  symbol: string
  name?: string
}

interface TimelineOverlaySeries {
  symbol: string
  name: string
  data: any[]
}

// 根据股票板块判断大单手数阈值（科创/创业板用20cm阈值）
const bigOrderThreshold = computed(() => {
  const code = stockCode.value
  if (code.startsWith('3') || code.startsWith('68')) {
    return configStore.config.big_order_volume_20cm || 200
  }
  return configStore.config.big_order_volume || 300
})

// 过滤大单：仅显示手数 >= 设置阈值的
const filteredBigOrders = computed(() => {
  const threshold = bigOrderThreshold.value
  return bigOrders.value.filter(order => order.trade_volume >= threshold)
})

const visibleCompareSeries = computed(() => showOverlay.value
  ? compareSeries.value.filter(overlay => overlay.data.length && overlaySymbols.value.includes(overlay.symbol))
  : [])
const visibleTimelineSeries = computed(() => showOverlay.value
  ? overlayTimelineSeries.value.filter(overlay => overlay.data.length && overlaySymbols.value.includes(overlay.symbol))
  : [])

const chartHeight = computed(() => {
  const overlayCount = renderedPeriod.value === 'timeline'
    ? (intradayData.value.length ? visibleTimelineSeries.value.length : 0)
    : (klineData.value.length ? visibleCompareSeries.value.length : 0)
  return `${getGridMetrics(overlayCount).height}px`
})

// 是否已关注
const router = useRouter()
const watchlistStore = useWatchlistStore()
const hotRankInfo = ref<HotRankStockItem | null>(null)
const liveMentions = ref<LiveReviewItem[]>([])

const isWatched = computed(() =>
  watchlistStore.has(stockCode.value) || configStore.config.watch_list.includes(stockCode.value)
)

function isKlinePeriod(period: KlinePeriod): period is 'day' | 'week' | 'month' {
  return period === 'day' || period === 'week' || period === 'month'
}

async function fetchChartData() {
  if (!chart) return
  const request = ++latestChartRequest
  const period = activePeriod.value
  const code = stockCode.value
  const symbols = showOverlay.value ? overlaySymbols.value : []
  chartLoading.value = true
  try {
    if (period === 'timeline') {
      const [data, overlays] = await Promise.all([
        getTimeline(code),
        symbols.length > 0
          ? Promise.all(symbols.map(symbol =>
              getTimeline(symbol)
                .then(result => ({
                  symbol,
                  name: overlayLabels.value[symbol] || symbol,
                  data: result?.data || []
                }))
                .catch(() => ({
                  symbol,
                  name: overlayLabels.value[symbol] || symbol,
                  data: []
                }))
            ))
          : Promise.resolve([])
      ])
      if (request !== latestChartRequest || code !== stockCode.value) return
      intradayData.value = data?.data || []
      klineData.value = []
      compareSeries.value = []
      overlayTimelineSeries.value = overlays
    } else if (isKlinePeriod(period)) {
      const [kline, compares] = await Promise.all([
        getKline(code, { period, limit: 600 }),
        symbols.length > 0
          ? getCompareSeries({
              symbols,
              period,
              limit: 600
            }).catch(() => [])
          : Promise.resolve([])
      ])
      if (request !== latestChartRequest || code !== stockCode.value) return
      klineData.value = kline.data || []
      compareSeries.value = compares
      intradayData.value = []
      overlayTimelineSeries.value = []
    }
    renderedPeriod.value = period
    updateChart()
  } catch (e) {
    if (request !== latestChartRequest || code !== stockCode.value) return
    console.error('Fetch chart data error:', e)
    ElMessage.warning('图表数据暂不可用')
  } finally {
    if (request === latestChartRequest) chartLoading.value = false
  }
}

function setPeriod(period: KlinePeriod) {
  if (activePeriod.value === period) return
  activePeriod.value = period
  fetchChartData()
}

function toggleOverlay() {
  showOverlay.value = !showOverlay.value
  updateChart(true)
  fetchChartData()
}

function toggleLimitUpHighlight() {
  showLimitUpHighlight.value = !showLimitUpHighlight.value
  updateChart()
}

function isMaActive(name: string): boolean {
  return activeMaNames.value.includes(name)
}

function toggleMa(name: string) {
  activeMaNames.value = isMaActive(name)
    ? activeMaNames.value.filter(item => item !== name)
    : [...activeMaNames.value, name]
  updateChart()
}

function getVisibleMaConfigs() {
  return MA_CONFIGS.filter(ma => activeMaNames.value.includes(ma.name))
}

function inferMarketFromCode(code: string): string {
  if (code.startsWith('6')) return 'SH'
  if (code.startsWith('4') || code.startsWith('8') || code.startsWith('920')) return 'BJ'
  return 'SZ'
}

function normalizeDirectOverlaySymbol(value: string): string {
  const raw = value.trim().toUpperCase().replace(/\s+/g, '')
  const match = raw.match(/^(\d{6})(?:\.(SH|SZ|BJ|BSE))?$/)
  if (!match) return ''

  const market = match[2] ? match[2].replace('BSE', 'BJ') : inferMarketFromCode(match[1])
  return `${match[1]}.${market}`
}

function loadOverlaySelections(): OverlaySelection[] {
  try {
    const stored: unknown = JSON.parse(localStorage.getItem(OVERLAY_STORAGE_KEY) ?? 'null')
    if (Array.isArray(stored)) {
      const selections = new Map<string, OverlaySelection>()
      for (const item of stored) {
        if (typeof item?.symbol !== 'string') continue
        const symbol = normalizeDirectOverlaySymbol(item.symbol)
        if (!symbol || selections.has(symbol)) continue
        const name = typeof item.name === 'string' ? item.name.trim() : ''
        selections.set(symbol, { symbol, name: name !== symbol ? name || undefined : undefined })
        if (selections.size === MAX_OVERLAY_SYMBOLS) break
      }
      return [...selections.values()]
    }
  } catch {
    // Storage may be unavailable or contain invalid JSON.
  }
  return [{ symbol: '000001.SH', name: '上证指数' }]
}

watch(overlaySelections, selections => {
  try {
    localStorage.setItem(OVERLAY_STORAGE_KEY, JSON.stringify(selections))
  } catch {
    // Keep this page usable when the browser blocks storage.
  }
}, { flush: 'sync' })

function formatOverlayTag(symbol: string): string {
  const name = overlayLabels.value[symbol]
  return name && name !== symbol ? `${name} ${symbol}` : symbol
}

function toOverlaySuggestion(item: StockSearchItem): OverlaySuggestion {
  const pinyin = item.pinyin ? ` / ${item.pinyin}` : ''
  return {
    ...item,
    value: item.symbol,
    display: `${item.stock_name} ${item.symbol}${pinyin}`
  }
}

async function searchOverlaySuggestions(queryString: string, cb: (items: OverlaySuggestion[]) => void) {
  const query = queryString.trim()
  if (!query) {
    cb([])
    return
  }

  overlaySearchLoading.value = true
  try {
    const results = await searchStocks(query, 8)
    cb(results.map(toOverlaySuggestion))
  } catch (e) {
    cb([])
  } finally {
    overlaySearchLoading.value = false
  }
}

function addResolvedOverlaySymbol(symbol: string, name?: string) {
  if (!symbol) {
    ElMessage.warning('请输入叠加代码、拼音或名称')
    return
  }
  if (overlaySymbols.value.includes(symbol)) {
    ElMessage.warning('该标的已在叠加列表')
    return
  }
  if (overlaySymbols.value.length >= MAX_OVERLAY_SYMBOLS) {
    ElMessage.warning(`最多支持${MAX_OVERLAY_SYMBOLS}个叠加标的`)
    return
  }

  overlaySelections.value = [...overlaySelections.value, { symbol, name: name === symbol ? undefined : name }]
  overlayInput.value = ''
  showOverlay.value = true
  refreshOverlayData()
}

function selectOverlaySuggestion(item: OverlaySuggestion) {
  addResolvedOverlaySymbol(item.symbol, item.stock_name)
}

function getOverlayBaseColor(index: number): string {
  return OVERLAY_COLORS[index % OVERLAY_COLORS.length]
}

function getOverlayLimitColor(_index: number): string {
  return KLINE_LIMIT_UP_COLOR
}

function refreshOverlayData() {
  if (showOverlay.value && (isKlinePeriod(activePeriod.value) || activePeriod.value === 'timeline')) {
    fetchChartData()
    return
  }
  updateChart()
}

async function addOverlaySymbol() {
  const query = overlayInput.value.trim()
  if (!query) {
    ElMessage.warning('请输入叠加代码、拼音或名称')
    return
  }

  const directSymbol = normalizeDirectOverlaySymbol(query)
  try {
    const results = await searchStocks(query, 5)
    const selected = directSymbol
      ? results.find(item => item.symbol === directSymbol) ?? results[0]
      : results[0]

    if (selected) {
      addResolvedOverlaySymbol(selected.symbol, selected.stock_name)
      return
    }
  } catch (e) {
    // Direct code input still works when the remote suggest endpoint is unavailable.
  }

  if (!directSymbol) {
    ElMessage.warning('未找到匹配标的')
    return
  }

  addResolvedOverlaySymbol(directSymbol, directSymbol)
}

function removeOverlaySymbol(symbol: string) {
  overlaySelections.value = overlaySelections.value.filter(item => item.symbol !== symbol)
  updateChart(true)
  refreshOverlayData()
}

defineExpose({
  setPeriod,
  toggleOverlay,
  toggleLimitUpHighlight,
  zoomChart
})

// 获取数据
async function fetchData() {
  loading.value = true
  try {
    const [detail, ob, orders] = await Promise.all([
      getLimitUpDetail(stockCode.value),
      getOrderBook(stockCode.value).catch(() => ({})),
      getBigOrders(stockCode.value, { page_size: 20 }).catch(() => [])
    ])
    
    stockInfo.value = detail
    timelineData.value = detail.status_changes || []
    orderBook.value = ob
    bigOrders.value = orders

    await fetchChartData()
  } catch (e) {
    console.error('Fetch error:', e)
    ElMessage.error('获取数据失败')
  } finally {
    loading.value = false
  }
}

// 格式化换手率
function formatTurnoverRate(rate: number | undefined | null): string {
  if (rate == null || rate === 0) return '-'
  return rate.toFixed(2) + '%'
}

function formatPrice(value: number | undefined | null): string {
  if (value == null || Number.isNaN(value)) return '-'
  return value.toFixed(2)
}

function formatYuanAmount(value?: number | null): string {
  if (value == null || Number.isNaN(value)) return '-'
  if (Math.abs(value) >= 100000000) return (value / 100000000).toFixed(2) + '亿'
  if (Math.abs(value) >= 10000) return (value / 10000).toFixed(0) + '万'
  return value.toFixed(0)
}

function formatWanAmount(valueWan?: number | null): string {
  if (valueWan == null || Number.isNaN(valueWan)) return '-'
  return formatYuanAmount(valueWan * 10000)
}

function isHighlightedLimitUpPoint(point: KlinePoint): boolean {
  return Boolean(
    point.is_limit_up ||
    (stockInfo.value.is_final_sealed && stockInfo.value.trade_date && point.date === stockInfo.value.trade_date)
  )
}

function getLimitUpColor(point: KlinePoint): string {
  if (showLimitUpHighlight.value && isHighlightedLimitUpPoint(point)) return KLINE_LIMIT_UP_COLOR
  return point.close >= point.open ? KLINE_UP_COLOR : KLINE_DOWN_COLOR
}

function buildMaData<T extends { close: number }>(points: T[], windowSize: number): (number | null)[] {
  return points.map((_point, index) => {
    if (index < windowSize - 1) return null
    const slice = points.slice(index - windowSize + 1, index + 1)
    const total = slice.reduce((sum, item) => sum + item.close, 0)
    return Number((total / windowSize).toFixed(2))
  })
}

function buildOverlayMaData(points: (ComparePoint | null)[], windowSize: number): (number | null)[] {
  return points.map((_point, index) => {
    if (index < windowSize - 1) return null
    const slice = points.slice(index - windowSize + 1, index + 1)
    if (slice.some(point => !point)) return null
    const total = slice.reduce((sum, item) => sum + (item?.close ?? 0), 0)
    return Number((total / windowSize).toFixed(2))
  })
}

function getOverlayPointColor(point: ComparePoint | null, index: number): string {
  if (showLimitUpHighlight.value && point?.is_limit_up) return getOverlayLimitColor(index)
  if (!point) return getOverlayBaseColor(index)
  return point.close >= point.open ? KLINE_UP_COLOR : KLINE_DOWN_COLOR
}

function withAlpha(hexColor: string, alpha: number): string {
  const normalized = hexColor.replace('#', '')
  const value = normalized.length === 3
    ? normalized.split('').map(char => char + char).join('')
    : normalized
  const r = Number.parseInt(value.slice(0, 2), 16)
  const g = Number.parseInt(value.slice(2, 4), 16)
  const b = Number.parseInt(value.slice(4, 6), 16)
  return `rgba(${r}, ${g}, ${b}, ${alpha})`
}

function getGridMetrics(overlayCount: number) {
  const priceChartCount = overlayCount + 1
  const columnCount = compactChart.value || priceChartCount <= 2 ? 1 : 2
  const priceHeight = compactChart.value ? COMPACT_GRID_HEIGHT : MAIN_GRID_HEIGHT
  const priceRowCount = Math.ceil(priceChartCount / columnCount)
  const volumeTop = GRID_TOP + priceRowCount * (priceHeight + GRID_GAP)
  return { columnCount, priceHeight, volumeTop, height: volumeTop + VOLUME_GRID_HEIGHT + GRID_BOTTOM_SPACE }
}

function buildGridLayout(categories: string[], overlayCount: number) {
  const { columnCount, priceHeight, volumeTop } = getGridMetrics(overlayCount)
  const grids: any[] = []
  const xAxis: any[] = []
  const yAxis: any[] = []

  const addGrid = (
    topPx: number,
    heightPx: number,
    axisLabel = false,
    yOptions: Record<string, unknown> = {},
    gridOptions: Record<string, unknown> = {}
  ) => {
    const gridIndex = grids.length
    grids.push({
      left: compactChart.value ? 48 : 58,
      right: compactChart.value ? 18 : 72,
      top: topPx,
      height: heightPx,
      ...gridOptions
    })
    xAxis.push({
      type: 'category',
      data: categories,
      gridIndex,
      scale: true,
      boundaryGap: true,
      axisPointer: {
        show: true,
        snap: true,
        triggerTooltip: true,
        lineStyle: { color: '#64748b', width: 1, type: 'dashed' },
        label: { show: false }
      },
      axisLabel: { show: axisLabel }
    })
    yAxis.push({
      scale: true,
      gridIndex,
      ...yOptions
    })
    return gridIndex
  }

  const addPriceGrid = (slotIndex: number, yOptions: Record<string, unknown> = {}) => {
    const row = Math.floor(slotIndex / columnCount)
    const column = slotIndex % columnCount
    const top = GRID_TOP + row * (priceHeight + GRID_GAP)
    const gridOptions = columnCount === 1
      ? {}
      : column === 0
        ? { right: '54%' }
        : { left: '54%', right: 72 }

    return addGrid(top, priceHeight, false, {
      splitArea: { show: true },
      position: columnCount === 2 && column === 1 ? 'right' : 'left',
      axisLabel: { formatter: '{value}' },
      splitLine: { show: true, lineStyle: { color: '#edf1f7' } },
      ...yOptions
    }, gridOptions)
  }

  const mainGridIndex = addPriceGrid(0)

  const overlayGridIndexes: number[] = []
  for (let i = 0; i < overlayCount; i += 1) {
    overlayGridIndexes.push(addPriceGrid(i + 1))
  }

  const volumeGridIndex = addGrid(volumeTop, VOLUME_GRID_HEIGHT, true, {
    splitNumber: 2
  })

  return {
    grids,
    xAxis,
    yAxis,
    mainGridIndex,
    overlayGridIndexes,
    volumeGridIndex,
    xAxisIndexes: xAxis.map((_axis, index) => index)
  }
}

function buildOverlayCandleData(points: (ComparePoint | null)[], index: number) {
  return points.map(point => {
    if (!point) {
      return {
        value: ['-', '-', '-', '-'],
        itemStyle: { opacity: 0 }
      }
    }
    const color = getOverlayPointColor(point, index)
    const isLimit = showLimitUpHighlight.value && point.is_limit_up
    return {
      value: [
        point.open,
        point.close,
        point.low,
        point.high
      ],
      itemStyle: {
        color,
        color0: KLINE_DOWN_COLOR,
        borderColor: color,
        borderColor0: KLINE_DOWN_COLOR,
        borderWidth: isLimit ? 2 : 1,
        opacity: 1
      }
    }
  })
}

function tooltipLine(label: string, value: string, color: string): string {
  return `<div style="display:flex;gap:8px;align-items:center;white-space:nowrap;">
    <span style="width:8px;height:8px;border-radius:999px;background:${color};display:inline-block;"></span>
    <span style="min-width:70px;color:#64748b;">${echarts.format.encodeHTML(label)}</span>
    <strong style="color:#111827;">${value}</strong>
  </div>`
}

function formatNumber(value?: number | null): string {
  if (value == null || Number.isNaN(value)) return '-'
  return value.toFixed(2)
}

function resolveTooltipDataIndex(params: any, categories: string[]): number {
  const rows = Array.isArray(params) ? params : [params]
  const rowWithIndex = rows.find(row => Number.isInteger(row?.dataIndex))
  if (rowWithIndex) return rowWithIndex.dataIndex

  const axisValue = rows.find(row => row?.axisValue != null)?.axisValue
  const axisIndex = categories.findIndex(item => String(item) === String(axisValue))
  return axisIndex >= 0 ? axisIndex : 0
}

function buildLinkedAxisPointerOption(xAxisIndexes: number[]) {
  return {
    snap: true,
    triggerTooltip: true,
    link: [{ xAxisIndex: xAxisIndexes }]
  }
}

function buildKlineOption() {
  const dates = klineData.value.map(item => item.date)
  const visibleMaConfigs = getVisibleMaConfigs()
  const overlayCharts = visibleCompareSeries.value.map(overlay => {
    const pointByDate = new Map(overlay.data.map(point => [point.date, point]))
    return {
      colorIndex: overlaySymbols.value.indexOf(overlay.symbol),
      name: overlayLabels.value[overlay.symbol] || overlay.name || overlay.symbol,
      points: dates.map(date => pointByDate.get(date) ?? null)
    }
  })
  const layout = buildGridLayout(dates, overlayCharts.length)
  const candleData = klineData.value.map(item => ({
    value: [item.open, item.close, item.low, item.high],
    itemStyle: {
      color: getLimitUpColor(item),
      color0: KLINE_DOWN_COLOR,
      borderColor: getLimitUpColor(item),
      borderColor0: KLINE_DOWN_COLOR
    }
  }))

  const series: any[] = [
    {
      name: stockInfo.value.stock_name || stockCode.value,
      type: 'candlestick',
      data: candleData,
      xAxisIndex: layout.mainGridIndex,
      yAxisIndex: layout.mainGridIndex,
      markPoint: {
        symbol: 'pin',
        symbolSize: 42,
        itemStyle: { color: KLINE_LIMIT_UP_COLOR },
        label: { formatter: '涨停', color: '#fff', fontSize: 10 },
        data: [
          ...klineData.value
            .map((item, index) => ({ item, index }))
            .filter(({ item }) => showLimitUpHighlight.value && isHighlightedLimitUpPoint(item))
            .map(({ item, index }) => ({
              name: '涨停',
              coord: [index, item.high],
              value: item.close
            })),
          ...(stockProfile.value?.lhb_marks || [])
            .map(mark => {
              const idx = dates.indexOf(mark.trade_date)
              if (idx < 0) return null
              const pt = klineData.value[idx]
              const netYuan = Number(mark.net_value || 0)
              return {
                name: '龙虎榜',
                coord: [idx, pt.low],
                value: `榜 ${formatYuanAmount(netYuan)}`,
                symbol: 'pin',
                symbolSize: 38,
                symbolRotate: 180,
                itemStyle: { color: netYuan >= 0 ? '#2563eb' : '#0d9488' },
                label: { formatter: '榜', color: '#fff', fontSize: 10 }
              }
            })
            .filter(Boolean)
        ]
      }
    },
    {
      name: '成交量',
      type: 'bar',
      data: klineData.value.map(item => ({
        value: item.volume,
        itemStyle: { color: getLimitUpColor(item) }
      })),
      xAxisIndex: layout.volumeGridIndex,
      yAxisIndex: layout.volumeGridIndex
    }
  ]

  if (visibleMaConfigs.length > 0) {
    visibleMaConfigs.forEach(ma => {
      series.push({
        name: ma.name,
        type: 'line',
        data: buildMaData(klineData.value, ma.window),
        smooth: true,
        symbol: 'none',
        xAxisIndex: layout.mainGridIndex,
        yAxisIndex: layout.mainGridIndex,
        z: 20,
        lineStyle: { width: ma.width, color: ma.color }
      })
    })
  }

  overlayCharts.forEach(({ colorIndex, name: overlayName, points }, index) => {
    const baseColor = getOverlayBaseColor(colorIndex)
    const overlayGridIndex = layout.overlayGridIndexes[index]
    layout.yAxis[overlayGridIndex].name = overlayName
    layout.yAxis[overlayGridIndex].nameTextStyle = { color: baseColor, fontWeight: 600 }

    series.push({
      name: `${overlayName}K`,
      type: 'candlestick',
      data: buildOverlayCandleData(points, colorIndex),
      xAxisIndex: overlayGridIndex,
      yAxisIndex: overlayGridIndex,
      barMaxWidth: 16,
      z: 14 + index,
      itemStyle: {
        color: KLINE_UP_COLOR,
        color0: KLINE_DOWN_COLOR,
        borderColor: KLINE_UP_COLOR,
        borderColor0: KLINE_DOWN_COLOR
      },
      markPoint: {
        symbol: 'pin',
        symbolSize: 42,
        itemStyle: { color: KLINE_LIMIT_UP_COLOR },
        label: { formatter: '涨停', color: '#fff', fontSize: 10 },
        data: points
          .map((point, dataIndex) => ({ point, dataIndex }))
          .filter(({ point }) => showLimitUpHighlight.value && Boolean(point?.is_limit_up))
          .map(({ point, dataIndex }) => ({
            name: '涨停',
            coord: [dataIndex, point!.high],
            value: point!.close
          }))
      }
    })

    if (visibleMaConfigs.length > 0) {
      visibleMaConfigs.forEach(ma => {
        series.push({
          name: `${overlayName}${ma.name}`,
          type: 'line',
          data: buildOverlayMaData(points, ma.window),
          smooth: true,
          symbol: 'none',
          connectNulls: false,
          xAxisIndex: overlayGridIndex,
          yAxisIndex: overlayGridIndex,
          z: 20 + index,
          lineStyle: { width: ma.width, color: ma.color, opacity: 0.9 }
        })
      })
    }
  })

  return {
    animation: false,
    tooltip: {
      trigger: 'axis',
      triggerOn: 'mousemove|click',
      axisPointer: { type: 'cross', snap: true },
      confine: true,
      enterable: false,
      transitionDuration: 0,
      position: [8, 8],
      formatter: (params: any) => {
        const dataIndex = resolveTooltipDataIndex(params, dates)
        const date = dates[dataIndex] || ''
        const main = klineData.value[dataIndex]
        const html = [`<div style="font-size:12px;line-height:1.7;"><strong style="color:#111827;">${date}</strong>`]
        if (main) {
          html.push(tooltipLine(stockInfo.value.stock_name || stockCode.value, `开 ${formatNumber(main.open)} 高 ${formatNumber(main.high)} 低 ${formatNumber(main.low)} 收 ${formatNumber(main.close)}`, getLimitUpColor(main)))
        }
        overlayCharts.forEach(({ name, points, colorIndex }) => {
          const point = points[dataIndex]
          if (!point) return
          const suffix = showLimitUpHighlight.value && point.is_limit_up ? ' 涨停' : ''
          html.push(tooltipLine(name, `开 ${formatNumber(point.open)} 高 ${formatNumber(point.high)} 低 ${formatNumber(point.low)} 收 ${formatNumber(point.close)}${suffix}`, getOverlayPointColor(point, colorIndex)))
        })
        html.push('</div>')
        return html.join('')
      }
    },
    axisPointer: buildLinkedAxisPointerOption(layout.xAxisIndexes),
    legend: { show: false },
    grid: layout.grids,
    xAxis: layout.xAxis,
    yAxis: layout.yAxis,
    dataZoom: [
      { type: 'inside', xAxisIndex: layout.xAxisIndexes, start: 64, end: 100 },
      { type: 'slider', xAxisIndex: layout.xAxisIndexes, bottom: 8, height: 20, start: 64, end: 100 }
    ],
    series
  }
}

function buildTimelineOption() {
  const times = intradayData.value.map((item: any) => item.time)
  const overlayCharts = visibleTimelineSeries.value.map((overlay, index) => {
    const pointByTime = new Map(overlay.data.map((point: any) => [point.time, point]))
    return {
      ...overlay,
      index,
      colorIndex: overlaySymbols.value.indexOf(overlay.symbol),
      points: times.map(time => pointByTime.get(time) ?? null)
    }
  })
  const layout = buildGridLayout(times, overlayCharts.length)
  overlayCharts.forEach(overlay => {
    const gridIndex = layout.overlayGridIndexes[overlay.index]
    layout.yAxis[gridIndex].name = overlay.name
  })

  return {
    animation: false,
    tooltip: {
      trigger: 'axis',
      triggerOn: 'mousemove|click',
      axisPointer: { type: 'cross', snap: true },
      confine: true,
      enterable: false,
      transitionDuration: 0,
      position: [8, 8],
      formatter: (params: any) => {
        const dataIndex = resolveTooltipDataIndex(params, times)
        const time = times[dataIndex] || ''
        const main = intradayData.value[dataIndex]
        const html = [`<div style="font-size:12px;line-height:1.7;"><strong style="color:#111827;">${time}</strong>`]
        if (main) {
          html.push(tooltipLine(stockInfo.value.stock_name || stockCode.value, formatNumber(main.price), KLINE_UP_COLOR))
        }
        overlayCharts.forEach(overlay => {
          const point = overlay.points[dataIndex]
          if (!point) return
          html.push(tooltipLine(overlay.name, formatNumber(point.price), getOverlayBaseColor(overlay.colorIndex)))
        })
        html.push('</div>')
        return html.join('')
      }
    },
    axisPointer: buildLinkedAxisPointerOption(layout.xAxisIndexes),
    grid: layout.grids,
    xAxis: layout.xAxis,
    yAxis: layout.yAxis,
    dataZoom: [
      { type: 'inside', xAxisIndex: layout.xAxisIndexes, start: 0, end: 100 },
      { type: 'slider', xAxisIndex: layout.xAxisIndexes, bottom: 8, height: 20, start: 0, end: 100 }
    ],
    series: [
      {
        name: '现价',
        type: 'line',
        data: intradayData.value.map((item: any) => item.price),
        smooth: true,
        symbol: 'none',
        xAxisIndex: layout.mainGridIndex,
        yAxisIndex: layout.mainGridIndex,
        lineStyle: { color: KLINE_UP_COLOR },
        areaStyle: { color: 'rgba(239, 35, 42, 0.08)' }
      },
      ...overlayCharts.map(overlay => ({
        name: overlay.name,
        type: 'line',
        data: overlay.points.map((point: any) => point?.price ?? null),
        smooth: true,
        symbol: 'none',
        xAxisIndex: layout.overlayGridIndexes[overlay.index],
        yAxisIndex: layout.overlayGridIndexes[overlay.index],
        lineStyle: { width: 1.6, color: getOverlayBaseColor(overlay.colorIndex) },
        areaStyle: { color: withAlpha(getOverlayBaseColor(overlay.colorIndex), 0.08) }
      })),
      {
        name: '成交量',
        type: 'bar',
        data: intradayData.value.map((item: any) => item.volume),
        xAxisIndex: layout.volumeGridIndex,
        yAxisIndex: layout.volumeGridIndex,
        itemStyle: { color: '#64748b' }
      }
    ]
  }
}

// 初始化图表
function initChart() {
  if (!chartRef.value) return
  compactChart.value = chartRef.value.clientWidth < TWO_COLUMN_MIN_WIDTH
  chart = echarts.init(chartRef.value, undefined, { devicePixelRatio: Math.min(window.devicePixelRatio, 2) })
  chartResizeObserver = new ResizeObserver(resizeChart)
  chartResizeObserver.observe(chartRef.value)
  updateChart()
}

function updateChart(preserveZoom = false) {
  nextTick(() => {
    if (!chart) return
    // Vue must apply the new container height before ECharts positions its grids and slider.
    syncChartSize()
    const isTimeline = renderedPeriod.value === 'timeline'
    const hasData = isTimeline ? intradayData.value.length > 0 : klineData.value.length > 0

    if (!hasData) {
      chart.setOption({
        title: {
          text: '暂无图表数据',
          left: 'center',
          top: 'middle',
          textStyle: { color: '#94a3b8', fontSize: 14, fontWeight: 500 }
        }
      }, true)
      return
    }

    const option = isTimeline ? buildTimelineOption() : buildKlineOption()
    const zoom = preserveZoom ? getChartZoom() : undefined
    if (zoom) {
      option.dataZoom.forEach(item => {
        item.start = zoom.start ?? item.start
        item.end = zoom.end ?? item.end
      })
    }
    chart.setOption(option, true)
  })
}

function syncChartSize() {
  const container = chartRef.value
  if (!chart || !container) return
  if (chart.getWidth() !== container.clientWidth || chart.getHeight() !== container.clientHeight) {
    chart.resize({ silent: true })
  }
}

function resizeChart() {
  if (!chartRef.value) return
  const compact = chartRef.value.clientWidth < TWO_COLUMN_MIN_WIDTH
  if (compact !== compactChart.value) {
    compactChart.value = compact
    updateChart(true)
    return
  }
  syncChartSize()
}

function getChartZoom() {
  const zoom = (chart?.getOption() as echarts.EChartsOption | undefined)?.dataZoom
  return Array.isArray(zoom) ? zoom[0] : zoom
}

function zoomChart(delta: number) {
  const zoom = getChartZoom()
  if (!zoom) return
  const start = Math.max(0, Math.min(95, Number(zoom.start ?? 55) + delta))
  const end = Math.max(start + 5, Math.min(100, Number(zoom.end ?? 100) - delta))
  chart?.dispatchAction({ type: 'dataZoom', start, end })
}

// 切换关注
async function toggleWatch() {
  if (isWatched.value) {
    configStore.removeFromWatchList(stockCode.value)
    try {
      if (watchlistStore.has(stockCode.value)) {
        await watchlistStore.remove(stockCode.value)
      }
    } catch {
      // ignore
    }
    ElMessage.success('已取消关注')
  } else {
    configStore.addToWatchList(stockCode.value)
    try {
      await watchlistStore.upsert({
        stock_code: stockCode.value,
        stock_name: stockInfo.value.stock_name || stockCode.value,
        group_name: '明日核心',
        source_page: 'stock-detail'
      })
    } catch {
      // ignore
    }
    ElMessage.success('已加入自选')
  }
}

async function loadStockProfile() {
  stockProfile.value = null
  try {
    stockProfile.value = await getStockProfileBundle(stockCode.value)
    if (stockProfile.value?.lhb_marks?.length && renderedPeriod.value !== 'timeline') {
      updateChart(true)
    }
  } catch {
    // Non-blocking
  }
}

async function loadCrossSignals() {
  void watchlistStore.ensureLoaded()
  void loadStockProfile()
  getHotRankSummary(false)
    .then(res => {
      hotRankInfo.value = (res.stocks || []).find(s => s.code === stockCode.value) || null
    })
    .catch(() => {})
  const kw = resolvedStockName.value || stockCode.value
  if (kw) {
    getLiveReviewList({ keyword: kw, limit: 5 })
      .then(res => {
        liveMentions.value = res.items || []
      })
      .catch(() => {})
  }
}

// 状态文本
function getStatusText(status: string) {
  switch (status) {
    case 'sealed': return '封板'
    case 'opened': return '开板'
    case 'resealed': return '回封'
    default: return status
  }
}

// 格式化时间
function formatTime(time: string) {
  return time?.split('T')[1]?.substring(0, 8) || time
}

onMounted(() => {
  nextTick(() => {
    initChart()
    fetchData().finally(() => {
      void loadCrossSignals()
    })
  })
  
  // 定时刷新
  refreshTimer = setInterval(() => {
    getOrderBook(stockCode.value).then(ob => orderBook.value = ob).catch(() => {})
    getBigOrders(stockCode.value, { page_size: 20 }).then(orders => bigOrders.value = orders).catch(() => {})
  }, 5000)
})

onUnmounted(() => {
  if (refreshTimer) {
    clearInterval(refreshTimer)
    refreshTimer = null
  }
  chartResizeObserver?.disconnect()
  chart?.dispose()
  chart = null
})

watch(stockCode, async () => {
  await nextTick()
  fetchData().finally(() => {
    void loadCrossSignals()
  })
})
</script>

<style lang="scss" scoped>
.stock-detail {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.stock-hero,
.chart-panel,
.side-card,
.timeline-panel,
.info-panel {
  background: #fff;
  border: 1px solid #e5eaf3;
  border-radius: 8px;
  box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
}

.mobile-detail-anchors {
  display: none;
}

.stock-hero {
  display: grid;
  grid-template-columns: minmax(260px, 1fr) auto auto;
  gap: 16px;
  align-items: center;
  padding: 16px;
}

.stock-name-row {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;

  h2 {
    margin: 0;
    font-size: 24px;
    color: #111827;
  }

  .stock-code {
    color: #64748b;
    font-weight: 600;
  }
}

.status-tags {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
  margin-top: 8px;
}

.price-summary {
  display: flex;
  align-items: flex-end;
  gap: 16px;

  .price-main-block {
    display: flex;
    flex-direction: column;
    align-items: flex-start;
    gap: 3px;
  }

  .price-main {
    font-size: 30px;
    line-height: 1;
    font-weight: 800;
    color: #ef232a;

    &.down {
      color: #14a058;
    }
  }

  .price-change-sub {
    font-size: 13px;
    font-weight: 700;
    color: #ef232a;

    &.down {
      color: #14a058;
    }
  }

  .summary-item {
    font-size: 12px;
    color: #64748b;

    strong {
      display: block;
      margin-top: 4px;
      color: #111827;
      font-size: 14px;
    }
  }
}

.detail-workbench {
  display: grid;
  grid-template-columns: minmax(0, 1fr) 320px;
  gap: 12px;
}

.chart-panel {
  min-width: 0;
}

.panel-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  padding: 12px 14px;
  border-bottom: 1px solid #edf1f7;

  &.compact {
    padding: 10px 12px;
  }

  h3 {
    margin: 0;
    font-size: 15px;
    color: #111827;
  }
}

.chart-actions {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 6px;
  flex-wrap: wrap;
}

.chart-meta {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  row-gap: 6px;
  padding: 10px 14px 0;
  color: #64748b;
  font-size: 12px;

  .legend {
    width: 18px;
    height: 3px;
    border-radius: 999px;
    display: inline-block;
  }

  .stock { background: #ef232a; }
  .ma { background: #7c3aed; }
}

.ma-toggle {
  --ma-color: #7c3aed;

  display: inline-flex;
  align-items: center;
  gap: 4px;
  border: 1px solid transparent;
  border-radius: 4px;
  background: transparent;
  color: #94a3b8;
  font: inherit;
  line-height: 1.4;
  padding: 2px 4px;
  cursor: pointer;

  .legend {
    opacity: 0.35;
  }

  &.active {
    border-color: color-mix(in srgb, var(--ma-color) 30%, transparent);
    background: color-mix(in srgb, var(--ma-color) 8%, #fff);
    color: #334155;

    .legend {
      opacity: 1;
    }
  }
}

.overlay-manager {
  display: flex;
  align-items: center;
  gap: 10px;
  flex-wrap: wrap;
  padding: 8px 14px 0;
}

.overlay-input {
  display: flex;
  align-items: center;
  gap: 6px;

  .el-autocomplete {
    width: 220px;
  }
}

.overlay-tags {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;

  :deep(.el-tag) {
    border-color: color-mix(in srgb, var(--overlay-color) 36%, #fff);
    background: color-mix(in srgb, var(--overlay-color) 10%, #fff);
    color: var(--overlay-color);
  }

  :deep(.el-tag::before) {
    content: '';
    width: 14px;
    height: 3px;
    margin-right: 5px;
    border-radius: 999px;
    background: linear-gradient(90deg, var(--overlay-color), var(--overlay-limit-color));
  }
}

.side-panels {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.orderbook {
  padding: 10px 12px 12px;
}

.book-row {
  display: grid;
  grid-template-columns: 44px 1fr 1fr;
  gap: 10px;
  padding: 6px 0;
  font-size: 13px;
  color: #64748b;

  strong {
    text-align: right;
  }

  .up { color: #ef232a; }
  .down { color: #14a058; }
}

.current-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin: 8px 0;
  padding: 10px;
  border-radius: 6px;
  background: #fff1f0;
  color: #ef232a;
  font-weight: 700;
}

.threshold-hint {
  color: #94a3b8;
  font-size: 12px;
}

.bigorder-list {
  max-height: 260px;
  overflow-y: auto;
  padding: 0 12px 10px;
}

.bigorder-item {
  display: grid;
  grid-template-columns: 58px 34px 1fr 64px;
  gap: 8px;
  padding: 8px 0;
  border-bottom: 1px solid #f1f5f9;
  color: #64748b;
  font-size: 13px;

  &.buy strong {
    color: #ef232a;
  }

  &.sell strong {
    color: #14a058;
  }
}

.timeline-panel {
  grid-column: 1 / 2;
}

.timeline-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
  padding: 12px;

  > .empty-hint {
    grid-column: 1 / -1;
  }
}

.timeline-event {
  border: 1px solid #e5eaf3;
  border-radius: 8px;
  padding: 10px;
  min-height: 76px;

  span,
  small {
    color: #64748b;
    font-size: 12px;
  }

  strong {
    display: block;
    margin: 6px 0;
    color: #111827;
  }

  &.sealed,
  &.resealed {
    border-color: #ffc9cf;
    background: #fff7f7;

    strong {
      color: #ef232a;
    }
  }

  &.opened {
    border-color: #ffe4ba;
    background: #fffaf0;
  }
}

.info-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 10px;
  padding: 12px;
}

.info-item {
  border: 1px solid #e5eaf3;
  border-radius: 8px;
  padding: 10px;
  background: #fbfdff;

  span {
    color: #64748b;
    font-size: 12px;
  }

  strong {
    display: block;
    margin-top: 6px;
    color: #111827;
    font-size: 14px;
  }
}

.empty-hint {
  padding: 18px;
  color: #94a3b8;
  text-align: center;
  font-size: 13px;
}

@media (max-width: 1180px) {
  .stock-hero {
    grid-template-columns: 1fr;
  }

  .price-summary {
    flex-wrap: wrap;
  }

  .detail-workbench {
    grid-template-columns: 1fr;
  }

  .timeline-panel {
    grid-column: auto;
  }

  .timeline-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 720px) {
  .stock-hero {
    gap: 12px;
    padding: 14px;
  }

  .stock-name-row h2 {
    font-size: 20px;
  }

  .price-summary {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
    width: 100%;

    .price-main {
      grid-column: 1 / -1;
      font-size: 30px;
    }

    .summary-item {
      border-radius: 6px;
      background: #f8fafc;
      padding: 8px;
    }
  }

  .mobile-detail-anchors {
    position: sticky;
    top: 52px;
    z-index: 12;
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 6px;
    margin: -2px 0 10px;
    padding: 8px 0;
    background: #f0f2f5;

    a {
      border: 1px solid #e5e7eb;
      border-radius: 999px;
      background: #fff;
      padding: 8px 0;
      color: #475569;
      font-size: 12px;
      font-weight: 600;
      text-align: center;
      text-decoration: none;
    }
  }

  .chart-actions {
    width: 100%;
    justify-content: flex-start;
    overflow-x: auto;
    padding-bottom: 2px;

    :deep(.el-button) {
      flex-shrink: 0;
    }
  }

  .chart-meta,
  .overlay-manager {
    padding: 10px;
  }

  .overlay-input {
    width: 100%;

    :deep(.el-autocomplete) {
      flex: 1;
    }
  }

  .timeline-grid,
  .info-grid {
    grid-template-columns: 1fr;
  }

  .panel-header {
    align-items: flex-start;
    flex-direction: column;
  }
}

.auction-diag-card {
  .auction-diag-grid {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 8px;
    padding: 10px 12px 12px;
  }

  .diag-cell {
    padding: 6px 8px;
    border-radius: 6px;
    background: #f8fafc;
    font-size: 11.5px;
    color: #64748b;

    strong {
      display: block;
      margin-top: 3px;
      font-size: 13px;
      color: #111827;

      &.up {
        color: #ef232a;
      }

      &.down {
        color: #14a058;
      }
    }
  }
}

.stock-cross-signals {
  display: flex;
  flex-wrap: wrap;
  gap: 10px;
  margin-bottom: 12px;

  .signal-chip {
    display: inline-flex;
    align-items: center;
    gap: 8px;
    padding: 8px 12px;
    background: #fff;
    border: 1px solid #e5e7eb;
    border-radius: 8px;
    font-size: 12.5px;
    color: #374151;
    cursor: pointer;
    transition: border-color 0.16s ease, box-shadow 0.16s ease;

    &:hover {
      border-color: #93c5fd;
      box-shadow: 0 2px 8px rgba(22, 119, 255, 0.08);
    }
  }
}
</style>
