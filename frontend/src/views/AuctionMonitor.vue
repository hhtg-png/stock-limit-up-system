<template>
  <div class="auction-page" :class="{ 'theme-dark': darkMode }">
    <!-- 顶部控制栏 -->
    <div class="top-bar">
      <div class="top-left">
        <h3>集合竞价异动</h3>
        <div class="date-nav">
          <el-button size="small" :disabled="!prevAvailableDate" @click="stepDate(1)">前一日</el-button>
          <el-select
            v-model="selectedDate"
            size="small"
            class="date-select"
            placeholder="最新交易日"
            @change="handleDateChange"
          >
            <el-option v-for="d in availableDates" :key="d" :label="d" :value="d" />
          </el-select>
          <el-button size="small" :disabled="!nextAvailableDate" @click="stepDate(-1)">后一日</el-button>
        </div>

        <el-radio-group v-model="zoneLayoutMode" size="small" class="layout-switch">
          <el-radio-button value="three_day">3日对比</el-radio-button>
          <el-radio-button value="compact">今日红绿</el-radio-button>
        </el-radio-group>

        <span v-if="wsConnected && realtimeStreamEnabled" class="live-status-pill is-live">
          <i class="pulse-dot" />
          {{ liveAuctionWindow ? '09:15-09:25 1秒实时推送' : '盘口实时推送中' }}
          <em v-if="lastUpdatedTime" class="sync-ts">({{ lastUpdatedTime }})</em>
        </span>
        <span v-else class="live-status-pill">
          {{ liveAuctionWindow ? '竞价实时连接中...' : '09:25 封单演进' }}
          <em v-if="lastUpdatedTime" class="sync-ts">({{ lastUpdatedTime }})</em>
        </span>
      </div>

      <div class="top-right">
        <el-switch v-model="excludeSt" size="small" active-text="去ST" @change="handleExcludeStChange" />
        <el-switch
          v-model="realtimeStreamEnabled"
          size="small"
          active-text="实时推"
          inactive-text="暂停"
          @change="handleRealtimeStreamToggle"
        />
        <el-switch
          v-model="darkMode"
          size="small"
          active-text="深蓝"
          inactive-text="亮色"
          @change="persistTheme"
        />
        <el-tooltip content="回填并落库当日 09:15/09:20/09:25 三节点竞价演进至本地数据库（工作日 09:15/20/25/26 自动保存，供多日对比）" placement="bottom">
          <el-button size="small" :loading="capturing" @click="handleManualCapture">
            落库三节点
          </el-button>
        </el-tooltip>
        <el-button size="small" type="primary" :icon="Refresh" :loading="overviewLoading || rankingLoading" @click="refreshAll(true)">
          刷新
        </el-button>
      </div>
    </div>

    <!-- 短线风向标竞价基准条（自动换行不截断） -->
    <div v-if="benchmark.length > 0" class="benchmark-strip">
      <span class="bench-title">短线风向标</span>
      <div class="bench-items">
        <button
          v-for="b in benchmark"
          :key="b.ticker || b.thscode"
          type="button"
          class="bench-chip"
          @click="goStock(b.ticker || (b.thscode || '').slice(0, 6))"
        >
          <span class="bench-name">{{ b.name }}</span>
          <span class="bench-pct" :class="numClass(b.auction_pct)">
            {{ formatSignedPct(b.auction_pct) }}
          </span>
          <span v-if="b.tags && b.tags.length" class="bench-tag">{{ b.tags[0] }}</span>
        </button>
      </div>
    </div>

    <!-- 主工作区：同屏左（红绿主战区）+ 右（10维排行榜） -->
    <div class="workbench" :class="{ 'mode-three-day': zoneLayoutMode === 'three_day' }">
      <!-- 左侧：红绿竞价战区 -->
      <div class="zones-panel" v-loading="overviewLoading">
        <div class="zones-grid" :class="zoneLayoutMode === 'compact' ? 'grid-2' : 'grid-4'">
          <!-- 红区列（紧凑模式显示今日，3日模式显示近3日） -->
          <div
            v-for="zone in displayedRedZones"
            :key="`red-${zone.trade_date}`"
            class="day-column is-red"
          >
            <div class="day-head head-red">
              <div class="day-head-date">
                <span>{{ zone.trade_date }}</span>
                <span class="live-pill">{{ zone.is_active ? '多头竞价' : '历史对照' }}</span>
              </div>
              <div class="day-head-kpi">
                一字: <strong>{{ zone.one_word_count }}</strong>家 · 封单: <strong>{{ formatYuan(zone.total_seal_yuan) }}</strong>
              </div>
              <div v-if="zone.has_checkpoints" class="day-head-cols cols-4">
                <span>9:15</span>
                <span>9:20</span>
                <span>{{ zone.is_active && snapStage === 'live' ? '实时封单↓' : '9:25↓' }}</span>
                <span class="align-r">{{ zone.is_active ? '现涨' : '收盘' }}</span>
              </div>
              <div v-else class="day-head-cols cols-3">
                <span>9:25封单</span>
                <span class="align-r">竞价</span>
                <span class="align-r">{{ zone.is_active ? '现涨' : '收盘' }}</span>
              </div>
            </div>

            <div class="zone-list">
              <div v-if="zone.items.length === 0" class="zone-empty">暂无多头竞价异动</div>
              <div
                v-for="item in zone.items"
                :key="`${zone.trade_date}-${item.stock_code}`"
                class="zone-row"
                :class="zone.is_active ? flashMap[item.stock_code] : ''"
                @click="goStock(item.stock_code)"
              >
                <div class="zone-row-top">
                  <el-icon
                    class="star-btn"
                    :class="{ starred: watchlistStore.has(item.stock_code) }"
                    @click.stop="toggleStar(item.stock_code, item.stock_name)"
                  >
                    <StarFilled v-if="watchlistStore.has(item.stock_code)" />
                    <Star v-else />
                  </el-icon>
                  <span class="st-name">{{ item.stock_name }}</span>
                  <span v-if="item.board_label" class="mini-board is-red-tag">{{ item.board_label }}</span>
                  <span v-if="item.withdraw_warning" class="mini-warn" title="09:20 封单较 09:15 萎缩超 50%">撤单</span>
                  <button
                    type="button"
                    class="curve-btn"
                    title="查看 09:15-09:25 实时逐笔竞价曲线"
                    @click.stop="openTickDrawer(item.stock_code, item.stock_name, zone.trade_date)"
                  >
                    曲线
                  </button>
                </div>

                <div v-if="item.concepts && item.concepts.length > 0" class="zone-row-concepts">
                  <span
                    v-for="c in item.concepts.slice(0, 2)"
                    :key="c"
                    class="mini-gn"
                    :title="c"
                  >
                    {{ c }}
                  </span>
                </div>

                <div v-if="zone.has_checkpoints" class="zone-row-metrics cols-4">
                  <span class="m-seal">{{ formatYuanShort(item.seal_0915) }}</span>
                  <span class="m-seal" :class="{ 'is-withdraw': item.withdraw_warning }">
                    {{ formatYuanShort(item.seal_0920) }}
                  </span>
                  <span
                    v-if="showFinalSeal(item)"
                    class="m-seal m-strong"
                    title="09:25 涨停一字封单额"
                  >
                    {{ formatYuanShort(item.seal_0925) }}
                  </span>
                  <span
                    v-else
                    class="m-open-pct"
                    :class="numClass(item.auction_pct)"
                    title="09:25 未封涨停（显示 09:25 开盘竞价涨幅）"
                  >
                    {{ item.auction_pct != null ? `竞${formatSignedPctShort(item.auction_pct)}` : '—' }}
                  </span>
                  <span class="m-pct" :class="numClass(item.current_change_pct ?? item.auction_pct)">
                    {{ formatSignedPct(item.current_change_pct ?? item.auction_pct) }}
                  </span>
                </div>
                <div v-else class="zone-row-metrics cols-3">
                  <span class="m-seal m-strong">{{ formatYuanShort(item.seal_0925 ?? item.auction_amount) }}</span>
                  <span class="m-pct" :class="numClass(item.auction_pct)">
                    {{ formatSignedPct(item.auction_pct) }}
                  </span>
                  <span class="m-pct" :class="numClass(item.current_change_pct)">
                    {{ formatSignedPct(item.current_change_pct) }}
                  </span>
                </div>
              </div>
            </div>
          </div>

          <!-- 绿区列（当日空头/跌停核按钮） -->
          <div v-if="greenZone" class="day-column is-green">
            <div class="day-head head-green">
              <div class="day-head-date">
                <span>{{ greenZone.trade_date }}</span>
                <span class="live-pill">空头/核按钮</span>
              </div>
              <div class="day-head-kpi">
                一字跌: <strong>{{ greenZone.one_word_count }}</strong>家 · 抛压: <strong>{{ formatYuan(greenZone.total_seal_yuan) }}</strong>
              </div>
              <div v-if="greenZone.has_checkpoints" class="day-head-cols cols-4">
                <span>9:15</span>
                <span>9:20</span>
                <span>{{ snapStage === 'live' ? '实时抛压↓' : '9:25↓' }}</span>
                <span class="align-r">现涨</span>
              </div>
              <div v-else class="day-head-cols cols-3">
                <span>9:25抛压</span>
                <span class="align-r">竞价</span>
                <span class="align-r">现涨</span>
              </div>
            </div>

            <div class="zone-list">
              <div v-if="greenZone.items.length === 0" class="zone-empty">暂无跌停/核按钮异动</div>
              <div
                v-for="item in greenZone.items"
                :key="`g-${item.stock_code}`"
                class="zone-row"
                :class="flashMap[item.stock_code]"
                @click="goStock(item.stock_code)"
              >
                <div class="zone-row-top">
                  <el-icon
                    class="star-btn"
                    :class="{ starred: watchlistStore.has(item.stock_code) }"
                    @click.stop="toggleStar(item.stock_code, item.stock_name)"
                  >
                    <StarFilled v-if="watchlistStore.has(item.stock_code)" />
                    <Star v-else />
                  </el-icon>
                  <span class="st-name">{{ item.stock_name }}</span>
                  <span v-if="item.board_label" class="mini-board is-green-tag">{{ item.board_label }}</span>
                  <button
                    type="button"
                    class="curve-btn"
                    title="查看 09:15-09:25 实时逐笔竞价曲线"
                    @click.stop="openTickDrawer(item.stock_code, item.stock_name, greenZone.trade_date)"
                  >
                    曲线
                  </button>
                </div>

                <div v-if="item.concepts && item.concepts.length > 0" class="zone-row-concepts">
                  <span
                    v-for="c in item.concepts.slice(0, 2)"
                    :key="c"
                    class="mini-gn"
                    :title="c"
                  >
                    {{ c }}
                  </span>
                </div>

                <div v-if="greenZone.has_checkpoints" class="zone-row-metrics cols-4">
                  <span class="m-seal-green">{{ formatYuanShort(item.seal_0915) }}</span>
                  <span class="m-seal-green">{{ formatYuanShort(item.seal_0920) }}</span>
                  <span
                    v-if="showFinalSeal(item)"
                    class="m-seal-green m-strong"
                    title="09:25 跌停一字封单抛压"
                  >
                    {{ formatYuanShort(item.seal_0925) }}
                  </span>
                  <span
                    v-else
                    class="m-open-pct"
                    :class="numClass(item.auction_pct)"
                    title="09:25 开盘竞价跌幅"
                  >
                    {{ item.auction_pct != null ? `竞${formatSignedPctShort(item.auction_pct)}` : '—' }}
                  </span>
                  <span class="m-pct" :class="numClass(item.current_change_pct ?? item.auction_pct)">
                    {{ formatSignedPct(item.current_change_pct ?? item.auction_pct) }}
                  </span>
                </div>
                <div v-else class="zone-row-metrics cols-3">
                  <span class="m-seal-green m-strong">{{ formatYuanShort(item.seal_0925 ?? item.auction_amount) }}</span>
                  <span class="m-pct" :class="numClass(item.auction_pct)">
                    {{ formatSignedPct(item.auction_pct) }}
                  </span>
                  <span class="m-pct" :class="numClass(item.current_change_pct)">
                    {{ formatSignedPct(item.current_change_pct) }}
                  </span>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- 右侧：10 宫格竞价排行榜 -->
      <div class="ranking-panel">
        <div class="tab-grid">
          <button
            v-for="t in rankingTabs"
            :key="t.key"
            type="button"
            class="tab-pill"
            :class="{ active: activeTab === t.key }"
            @click="selectTab(t.key)"
          >
            {{ t.label }}
          </button>
        </div>

        <div class="rank-toolbar">
          <div class="rank-toolbar-left">
            <strong class="active-tab-name">{{ activeTabLabel }}</strong>
            <span class="rank-count">({{ rankingLoading ? '...' : filteredRankingRows.length }})</span>
            <el-input
              v-model="searchKw"
              size="small"
              clearable
              placeholder="搜代码/名称/概念"
              :prefix-icon="Search"
              class="rank-search"
            />
          </div>
          <div class="rank-toolbar-right">
            <el-select v-model="marketFilter" size="small" style="width: 92px" @change="handleMarketChange">
              <el-option value="a_share" label="全市场" />
              <el-option value="sh_sz_main" label="沪深主板" />
              <el-option value="gem" label="创业板" />
              <el-option value="star" label="科创板" />
            </el-select>
            <el-button
              size="small"
              :type="batchMode ? 'warning' : 'default'"
              plain
              @click="toggleBatchMode"
            >
              {{ batchMode ? '退出批量' : '批量' }}
            </el-button>
          </div>
        </div>

        <div v-if="batchMode" class="batch-bar">
          <span>已选 <strong>{{ selectedCodes.length }}</strong> 只</span>
          <el-button size="small" :disabled="selectedCodes.length === 0" @click="copySelectedCodes">
            复制代码
          </el-button>
          <el-button size="small" type="primary" :disabled="selectedCodes.length === 0" @click="batchAddWatchlist">
            加入自选
          </el-button>
        </div>

        <el-table
          :data="filteredRankingRows"
          v-loading="rankingLoading"
          size="small"
          class="rank-table"
          height="calc(100vh - 285px)"
          @selection-change="handleSelectionChange"
          @row-click="handleRankRowClick"
        >
          <el-table-column v-if="batchMode" type="selection" width="36" />

          <el-table-column label="标的" min-width="124" fixed>
            <template #default="{ row }">
              <div class="rank-stock-cell">
                <el-icon
                  class="star-btn"
                  :class="{ starred: watchlistStore.has(row.stock_code) }"
                  @click.stop="toggleStar(row.stock_code, row.stock_name)"
                >
                  <StarFilled v-if="watchlistStore.has(row.stock_code)" />
                  <Star v-else />
                </el-icon>
                <div class="rank-stock-text">
                  <div class="rank-name-line">
                    <span class="st-name">{{ row.stock_name }}</span>
                    <span v-if="row.board_label" class="mini-board is-red-tag">{{ row.board_label }}</span>
                  </div>
                  <div class="rank-code-line">
                    <span class="code-mono">{{ row.stock_code }}</span>
                    <button
                      type="button"
                      class="curve-btn is-inline"
                      title="查看 09:15-09:25 逐笔竞价曲线"
                      @click.stop="openTickDrawer(row.stock_code, row.stock_name, selectedDate || undefined)"
                    >
                      曲线
                    </button>
                    <span v-if="row.warn_name && !row.board_label" class="warn-mini">{{ row.warn_name }}</span>
                  </div>
                </div>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="auction_pct" label="竞涨" width="66" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.auction_pct)">{{ formatSignedPct(row.auction_pct) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="current_change_pct" label="现涨" width="66" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.current_change_pct)">{{ formatSignedPct(row.current_change_pct) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="seal_amount_yuan" label="封/撮" width="90" align="right" sortable>
            <template #default="{ row }">
              <div class="two-line-num">
                <span :class="sealColorClass(row)">
                  <em class="num-prefix">{{ sealPrefix(row) }}</em>{{ formatYuan(row.seal_amount_yuan) }}
                </span>
                <small class="muted">
                  <em class="num-prefix">撮</em>{{ formatYuan(row.auction_amount) }}
                </small>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="auction_yesterday_ratio_pct" label="竞昨比" width="68" align="right" sortable>
            <template #default="{ row }">
              <span :class="(row.auction_yesterday_ratio_pct || 0) >= 8 ? 'is-up' : ''">
                {{ row.auction_yesterday_ratio_pct != null ? `${row.auction_yesterday_ratio_pct.toFixed(1)}%` : '—' }}
              </span>
            </template>
          </el-table-column>

          <el-table-column prop="auction_turnover_pct" label="竞换" width="58" align="right" sortable>
            <template #default="{ row }">
              {{ row.auction_turnover_pct != null ? `${row.auction_turnover_pct.toFixed(2)}%` : '—' }}
            </template>
          </el-table-column>

          <el-table-column prop="float_market_cap" label="流通值" width="70" align="right" sortable>
            <template #default="{ row }">
              {{ formatYuan(row.float_market_cap) }}
            </template>
          </el-table-column>

          <el-table-column v-if="activeTab === 'yesterday_lhb'" label="龙虎榜" width="104" align="right">
            <template #default="{ row }">
              <div class="lhb-cell">
                <span :class="numClass(row.lhb_net_value)">{{ formatYuan(row.lhb_net_value) }}</span>
                <el-button size="small" type="primary" link @click.stop="openLhbDrawer(row)">
                  席位
                </el-button>
              </div>
            </template>
          </el-table-column>

          <el-table-column label="概念" min-width="92" show-overflow-tooltip>
            <template #default="{ row }">
              <span class="concept-str">{{ (row.concepts || []).join(' / ') || '—' }}</span>
            </template>
          </el-table-column>
        </el-table>
      </div>
    </div>

    <DragonTigerSeatDrawer
      v-model="lhbDrawerVisible"
      :stock-code="lhbDrawerCode"
      :stock-name="lhbDrawerName"
      :trade-date="lhbDrawerDate"
    />

    <AuctionTickDrawer
      v-model="tickDrawerVisible"
      :stock-code="tickDrawerCode"
      :stock-name="tickDrawerName"
      :trade-date="tickDrawerDate"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, onActivated, onBeforeUnmount, onDeactivated, onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Refresh, Search, Star, StarFilled } from '@element-plus/icons-vue'
import {
  backfillAuctionTicks,
  captureAuctionCheckpoint,
  getAuctionOverview,
  getAuctionRanking,
  type AuctionBenchmarkItem,
  type AuctionDayZone,
  type AuctionRankingRow,
  type AuctionRankingTab
} from '@/api/auction-monitor'
import AuctionTickDrawer from '@/components/AuctionTickDrawer.vue'
import DragonTigerSeatDrawer from '@/components/DragonTigerSeatDrawer.vue'
import { useWatchlistStore } from '@/stores/watchlist'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const THEME_KEY = 'auction-monitor-theme-v2'
// Default to light theme so it blends cleanly with the site header; dark mode is 1-click and fully themed
const darkMode = ref(localStorage.getItem(THEME_KEY) === 'dark')
// Default to 3-day comparison so T / T-1 / T-2 Red + Green are immediately visible side-by-side
const zoneLayoutMode = ref<'compact' | 'three_day'>('three_day')

const overviewLoading = ref(false)
const rankingLoading = ref(false)
const capturing = ref(false)

const selectedDate = ref('')
const availableDates = ref<string[]>([])
const benchmark = ref<AuctionBenchmarkItem[]>([])
const redZones = ref<AuctionDayZone[]>([])
const greenZone = ref<AuctionDayZone | null>(null)
const liveAuctionWindow = ref(false)
const snapStage = ref<'live' | 'final'>('final')
const lastUpdatedTime = ref('')
const realtimeStreamEnabled = ref(true)
const wsConnected = ref(false)
const flashMap = reactive<Record<string, string>>({})
const prevMetricValues = new Map<string, number>()
let auctionWs: WebSocket | null = null
let wsReconnectTimer: ReturnType<typeof setTimeout> | null = null
let wsPingTimer: ReturnType<typeof setInterval> | null = null
let isViewActive = true

const tickDrawerVisible = ref(false)
const tickDrawerCode = ref('')
const tickDrawerName = ref('')
const tickDrawerDate = ref<string | undefined>(undefined)

const displayedRedZones = computed(() =>
  zoneLayoutMode.value === 'compact' ? redZones.value.slice(0, 1) : redZones.value
)

const rankingTabs: { key: AuctionRankingTab; label: string }[] = [
  { key: 'limit_up_bid', label: '涨停委买' },
  { key: 'yesterday_limit_up', label: '昨日涨停' },
  { key: 'volume_surge', label: '竞价爆量' },
  { key: 'grab', label: '竞价抢筹' },
  { key: 'dump_cancel', label: '砸盘撤单' },
  { key: 'yesterday_broken', label: '昨炸板' },
  { key: 'yesterday_failed', label: '昨断板' },
  { key: 'yesterday_lhb', label: '昨上榜' },
  { key: 'auction_limit_up', label: '竞价涨停' },
  { key: 'auction_limit_down', label: '竞价跌停' }
]

const activeTab = ref<AuctionRankingTab>('limit_up_bid')
const marketFilter = ref('a_share')
const excludeSt = ref(true)
const searchKw = ref('')
const rankingRows = ref<AuctionRankingRow[]>([])
const tabCache = new Map<string, AuctionRankingRow[]>()
let rankingSeq = 0

const batchMode = ref(false)
const selectedRows = ref<AuctionRankingRow[]>([])
const selectedCodes = computed(() => selectedRows.value.map(r => r.stock_code))

const lhbDrawerVisible = ref(false)
const lhbDrawerCode = ref('')
const lhbDrawerName = ref('')
const lhbDrawerDate = ref<string | undefined>(undefined)

const activeTabLabel = computed(
  () => rankingTabs.find(t => t.key === activeTab.value)?.label || ''
)

const currentDateIndex = computed(() => availableDates.value.indexOf(selectedDate.value))
const prevAvailableDate = computed(() => {
  const idx = currentDateIndex.value
  return idx >= 0 && idx + 1 < availableDates.value.length ? availableDates.value[idx + 1] : ''
})
const nextAvailableDate = computed(() => {
  const idx = currentDateIndex.value
  return idx > 0 ? availableDates.value[idx - 1] : ''
})

const filteredRankingRows = computed(() => {
  const kw = searchKw.value.trim().toLowerCase()
  if (!kw) return rankingRows.value
  return rankingRows.value.filter(
    r =>
      r.stock_code.toLowerCase().includes(kw) ||
      (r.stock_name || '').toLowerCase().includes(kw) ||
      (r.warn_name || '').toLowerCase().includes(kw) ||
      (r.concepts || []).some(c => c.toLowerCase().includes(kw))
  )
})

function persistTheme() {
  localStorage.setItem(THEME_KEY, darkMode.value ? 'dark' : 'light')
}

function numClass(val?: number | null): string {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

function sealPrefix(row: AuctionRankingRow): string {
  if (row.is_auction_limit_up || row.is_auction_limit_down) return '封'
  return '委'
}

function sealColorClass(row: AuctionRankingRow): string {
  if (row.is_auction_limit_up) return 'is-up'
  if (row.is_auction_limit_down) return 'is-down'
  return 'is-amber'
}

function formatSignedPct(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

function formatSignedPctShort(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(1)}%`
}

function showFinalSeal(item: { is_one_word?: boolean; seal_0925?: number | null }): boolean {
  if (item.is_one_word && item.seal_0925 && item.seal_0925 > 0) return true
  return Boolean(item.seal_0925 && item.seal_0925 >= 20_000_000)
}

function formatYuan(val?: number | null): string {
  if (val == null || Number.isNaN(val) || val === 0) return '—'
  const abs = Math.abs(val)
  const sign = val < 0 ? '-' : ''
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(0)}万`
  return `${sign}${abs.toFixed(0)}元`
}

function formatYuanShort(val?: number | null): string {
  if (val == null || Number.isNaN(val) || val === 0) return '—'
  const abs = Math.abs(val)
  if (abs >= 1e8) return `${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${(abs / 1e4).toFixed(0)}万`
  return `${abs.toFixed(0)}元`
}

function goStock(code: string) {
  const clean = String(code || '').trim()
  if (!clean || clean === 'undefined' || clean === 'null') return
  router.push(`/stock/${clean}`)
}

function handleRankRowClick(row: AuctionRankingRow) {
  if (batchMode.value) return
  goStock(row.stock_code)
}

function openLhbDrawer(row: AuctionRankingRow) {
  lhbDrawerCode.value = row.stock_code
  lhbDrawerName.value = row.stock_name
  lhbDrawerDate.value = row.lhb_trade_date || undefined
  lhbDrawerVisible.value = true
}

function openTickDrawer(code: string, name?: string, tradeDate?: string) {
  tickDrawerCode.value = code
  tickDrawerName.value = name || code
  tickDrawerDate.value = tradeDate || selectedDate.value || undefined
  tickDrawerVisible.value = true
}

function buildAuctionWsUrl(): string {
  const proto = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${proto}//${window.location.host}/ws/auction-monitor`
}

function triggerRowFlashes(rows: { stock_code: string; seal_0925?: number | null; current_change_pct?: number | null }[]) {
  for (const r of rows) {
    const curVal = Number(r.seal_0925 || 0) + Number(r.current_change_pct || 0) * 1e6
    const prev = prevMetricValues.get(r.stock_code)
    prevMetricValues.set(r.stock_code, curVal)
    if (prev !== undefined && Math.abs(curVal - prev) > 1e-3) {
      const cls = curVal > prev ? 'flash-up' : 'flash-down'
      flashMap[r.stock_code] = cls
      setTimeout(() => {
        if (flashMap[r.stock_code] === cls) {
          delete flashMap[r.stock_code]
        }
      }, 650)
    }
  }
}

function applyOverviewPayload(res: {
  active_date?: string
  available_dates?: string[]
  benchmark?: AuctionBenchmarkItem[]
  red_zones?: AuctionDayZone[]
  green_zone?: AuctionDayZone | null
  live_auction_window?: boolean
  snap_stage?: 'live' | 'final'
  server_time?: string
}) {
  if (!selectedDate.value && res.active_date) {
    selectedDate.value = res.active_date
  }
  availableDates.value = res.available_dates || []
  benchmark.value = res.benchmark || []
  redZones.value = res.red_zones || []
  greenZone.value = res.green_zone || null
  liveAuctionWindow.value = Boolean(res.live_auction_window)
  snapStage.value = res.snap_stage === 'live' ? 'live' : 'final'
  if (res.server_time) lastUpdatedTime.value = res.server_time
  const activeRed = res.red_zones?.[0]?.items || []
  const activeGreen = res.green_zone?.items || []
  triggerRowFlashes([...activeRed, ...activeGreen])
}

function sendWsSubscribe() {
  if (!auctionWs || auctionWs.readyState !== WebSocket.OPEN) return
  auctionWs.send(
    JSON.stringify({
      type: 'subscribe',
      tab: activeTab.value,
      market: marketFilter.value,
      exclude_st: excludeSt.value,
      trade_date: selectedDate.value || null
    })
  )
}

function closeAuctionWs() {
  if (wsReconnectTimer) {
    clearTimeout(wsReconnectTimer)
    wsReconnectTimer = null
  }
  if (wsPingTimer) {
    clearInterval(wsPingTimer)
    wsPingTimer = null
  }
  if (auctionWs) {
    try {
      auctionWs.onclose = null
      auctionWs.close()
    } catch {
      // ignore
    }
    auctionWs = null
  }
  wsConnected.value = false
}

function connectAuctionWs() {
  if (!realtimeStreamEnabled.value || !isViewActive) return
  closeAuctionWs()
  try {
    const ws = new WebSocket(buildAuctionWsUrl())
    auctionWs = ws
    ws.onopen = () => {
      wsConnected.value = true
      sendWsSubscribe()
      wsPingTimer = setInterval(() => {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: 'ping' }))
        }
      }, 25000)
    }
    ws.onmessage = ev => {
      try {
        const msg = JSON.parse(ev.data)
        if (msg.type === 'auction_snapshot' && msg.data) {
          if (msg.data.overview) {
            applyOverviewPayload(msg.data.overview)
            overviewLoading.value = false
          }
          if (msg.data.ranking && msg.data.ranking.tab === activeTab.value) {
            const items = msg.data.ranking.items || []
            const cacheKey = `${selectedDate.value || 'latest'}|${activeTab.value}|${marketFilter.value}|${excludeSt.value}`
            tabCache.set(cacheKey, items)
            rankingRows.value = items
            rankingLoading.value = false
          }
          if (msg.data.server_time) {
            lastUpdatedTime.value = msg.data.server_time
          }
        }
      } catch {
        // ignore malformed packet
      }
    }
    ws.onclose = () => {
      wsConnected.value = false
      if (wsPingTimer) {
        clearInterval(wsPingTimer)
        wsPingTimer = null
      }
      if (realtimeStreamEnabled.value && isViewActive) {
        wsReconnectTimer = setTimeout(() => connectAuctionWs(), 2000)
      }
    }
    ws.onerror = () => {
      try {
        ws.close()
      } catch {
        // ignore
      }
    }
  } catch {
    wsConnected.value = false
  }
}

function handleRealtimeStreamToggle() {
  if (realtimeStreamEnabled.value) {
    connectAuctionWs()
  } else {
    closeAuctionWs()
  }
}

async function toggleStar(code: string, name: string) {
  try {
    const added = await watchlistStore.toggle(code, name, 'auction-monitor')
    ElMessage.success(added ? `已收藏 ${name}` : `已取消收藏 ${name}`)
  } catch {
    ElMessage.error('更新自选失败')
  }
}

function toggleBatchMode() {
  batchMode.value = !batchMode.value
  selectedRows.value = []
}

function handleSelectionChange(rows: AuctionRankingRow[]) {
  selectedRows.value = rows
}

async function copySelectedCodes() {
  if (selectedCodes.value.length === 0) return
  try {
    await navigator.clipboard.writeText(selectedCodes.value.join('\n'))
    ElMessage.success(`已复制 ${selectedCodes.value.length} 只股票代码`)
  } catch {
    ElMessage.warning('复制失败，请检查浏览器剪贴板权限')
  }
}

async function batchAddWatchlist() {
  if (selectedRows.value.length === 0) return
  let ok = 0
  for (const row of selectedRows.value) {
    try {
      await watchlistStore.upsert({
        stock_code: row.stock_code,
        stock_name: row.stock_name,
        group_name: '明日核心',
        source_page: 'auction-monitor'
      })
      ok += 1
    } catch {
      // continue
    }
  }
  ElMessage.success(`已批量加入 ${ok} 只股票至自选观察池（明日核心）`)
  batchMode.value = false
  selectedRows.value = []
}

async function loadOverview(force = false, silent = false) {
  if (!silent) overviewLoading.value = true
  try {
    const res = await getAuctionOverview({
      trade_date: selectedDate.value || undefined,
      exclude_st: excludeSt.value,
      force
    })
    applyOverviewPayload(res)
  } catch (err: any) {
    if (!silent) ElMessage.error(err?.response?.data?.detail || '加载集合竞价总览失败')
  } finally {
    if (!silent) overviewLoading.value = false
  }
}

async function loadRanking(force = false, silent = false) {
  const cacheKey = `${selectedDate.value || 'latest'}|${activeTab.value}|${marketFilter.value}|${excludeSt.value}`
  if (!force && !silent && tabCache.has(cacheKey)) {
    rankingRows.value = tabCache.get(cacheKey) || []
    return
  }
  const seq = ++rankingSeq
  if (!silent) rankingLoading.value = true
  try {
    const res = await getAuctionRanking({
      tab: activeTab.value,
      trade_date: selectedDate.value || undefined,
      market: marketFilter.value,
      exclude_st: excludeSt.value,
      force
    })
    if (seq !== rankingSeq) return
    const items = res.items || []
    tabCache.set(cacheKey, items)
    rankingRows.value = items
  } catch (err: any) {
    if (seq !== rankingSeq) return
    if (!silent) ElMessage.error(err?.response?.data?.detail || '加载竞价榜单失败')
  } finally {
    if (!silent && seq === rankingSeq) rankingLoading.value = false
  }
}

function handleExcludeStChange() {
  tabCache.clear()
  if (wsConnected.value) sendWsSubscribe()
  else void refreshAll(false, false)
}

function handleMarketChange() {
  if (wsConnected.value) sendWsSubscribe()
  else void loadRanking(false)
}

function selectTab(tab: AuctionRankingTab) {
  if (activeTab.value === tab) return
  activeTab.value = tab
  selectedRows.value = []
  const cacheKey = `${selectedDate.value || 'latest'}|${activeTab.value}|${marketFilter.value}|${excludeSt.value}`
  if (tabCache.has(cacheKey)) {
    rankingRows.value = tabCache.get(cacheKey) || []
  }
  if (wsConnected.value) {
    sendWsSubscribe()
  } else {
    void loadRanking(false)
  }
}

function stepDate(delta: 1 | -1) {
  const target = delta > 0 ? prevAvailableDate.value : nextAvailableDate.value
  if (!target) return
  selectedDate.value = target
  tabCache.clear()
  if (wsConnected.value) sendWsSubscribe()
  else void refreshAll(false)
}

function handleDateChange() {
  tabCache.clear()
  if (wsConnected.value) sendWsSubscribe()
  else void refreshAll(false)
}

async function handleManualCapture() {
  capturing.value = true
  try {
    const res = await backfillAuctionTicks({
      trade_date: selectedDate.value || undefined
    })
    if (res.skipped) {
      const cap = await captureAuctionCheckpoint({
        checkpoint: '0925',
        trade_date: selectedDate.value || undefined
      })
      ElMessage.success(`已完成 ${cap.trade_date || selectedDate.value} 09:25 节点采样（${cap.captured} 只）`)
    } else {
      ElMessage.success(
        `已回填并落库 ${res.trade_date} 09:15/09:20/09:25 三节点（${res.stocks_processed} 只标的，共 ${res.rows_saved} 条记录）`
      )
    }
    await refreshAll(true)
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '三节点落库失败')
  } finally {
    capturing.value = false
  }
}

async function refreshAll(force = false, silent = false) {
  if (force || silent) tabCache.clear()
  await Promise.all([loadOverview(force, silent), loadRanking(force, silent)])
}

onMounted(() => {
  isViewActive = true
  void watchlistStore.ensureLoaded()
  void refreshAll(false)
  connectAuctionWs()
})

onActivated(() => {
  isViewActive = true
  if (realtimeStreamEnabled.value && !wsConnected.value) {
    connectAuctionWs()
  }
})

onDeactivated(() => {
  isViewActive = false
  closeAuctionWs()
})

onBeforeUnmount(() => {
  isViewActive = false
  closeAuctionWs()
})
</script>

<style lang="scss" scoped>
.auction-page {
  --bg-page: #f0f2f5;
  --bg-card: #ffffff;
  --bg-subtle: #f4f6fa;
  --border-color: #e2e8f0;
  --text-main: #0f172a;
  --text-secondary: #334155;
  --text-muted: #526071;
  --tag-fg: #475569;
  --row-hover: #f1f5f9;
  --badge-red-bg: #fee2e2;
  --badge-red-fg: #b91c1c;
  --badge-green-bg: #d1fae5;
  --badge-green-fg: #047857;
  --color-up: #d92d20;
  --color-down: #047857;
  --color-seal: #b45309;
  --color-seal-strong: #c81e1e;
  --color-seal-green: #047857;
  --color-accent: #1d4ed8;
  --color-warn-bg: #fef3c7;
  --color-warn-fg: #b45309;
  --color-withdraw: #64748b;

  display: flex;
  flex-direction: column;
  gap: 8px;
  color: var(--text-main);

  &.theme-dark {
    --bg-page: #0a101d;
    --bg-card: #111b2e;
    --bg-subtle: #18253e;
    --border-color: #243656;
    --text-main: #f8fafc;
    --text-secondary: #e2e8f0;
    --text-muted: #9fb0c8;
    --tag-fg: #cbd5e1;
    --row-hover: #1b2c49;
    --badge-red-bg: rgba(248, 113, 113, 0.22);
    --badge-red-fg: #fca5a5;
    --badge-green-bg: rgba(52, 211, 153, 0.2);
    --badge-green-fg: #6ee7b7;
    --color-up: #ff5c5c;
    --color-down: #34d399;
    --color-seal: #fbbf24;
    --color-seal-strong: #ff6b6b;
    --color-seal-green: #34d399;
    --color-accent: #60a5fa;
    --color-warn-bg: rgba(251, 191, 36, 0.22);
    --color-warn-fg: #fde047;
    --color-withdraw: #94a3b8;

    background: var(--bg-page);
    padding: 10px;
    border-radius: 10px;

    /* Complete dark harmonization for ALL Element Plus controls */
    :deep(.el-button:not(.el-button--primary):not(.el-button--warning):not(.el-button--danger):not(.el-button--success):not(.is-link)) {
      background: #18253d !important;
      border-color: #2c3e5e !important;
      color: #e2e8f0 !important;

      &:hover:not(.is-disabled) {
        background: #223456 !important;
        border-color: #3b82f6 !important;
        color: #fff !important;
      }

      &.is-disabled {
        background: #111a2b !important;
        border-color: #1e2d47 !important;
        color: #475569 !important;
      }
    }

    :deep(.el-radio-button__inner) {
      background: #18253d;
      border-color: #2c3e5e;
      color: #cbd5e1;
    }

    :deep(.el-radio-button__original-radio:checked + .el-radio-button__inner) {
      background: #2563eb;
      border-color: #2563eb;
      color: #fff;
    }

    :deep(.el-input__wrapper),
    :deep(.el-select__wrapper) {
      background-color: #18253d !important;
      box-shadow: 0 0 0 1px #2c3e5e inset !important;
      color: #e2e8f0;
    }

    :deep(.el-input__inner),
    :deep(.el-select__selected-item) {
      color: #e2e8f0 !important;
    }

    :deep(.el-switch__label) {
      color: #cbd5e1;

      &.is-active {
        color: #60a5fa;
      }
    }

    :deep(.el-table) {
      --el-table-bg-color: #121c2e;
      --el-table-tr-bg-color: #121c2e;
      --el-table-header-bg-color: #18253d;
      --el-table-row-hover-bg-color: #1c2c47;
      --el-table-border-color: #243554;
      --el-table-text-color: #e2e8f0;
      --el-table-header-text-color: #cbd5e1;
    }

    :deep(.el-loading-mask) {
      background-color: rgba(11, 18, 32, 0.72);
    }
  }
}

.top-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
  padding: 8px 12px;
  background: var(--bg-card);
  border: 1px solid var(--border-color);
  border-radius: 8px;

  .top-left,
  .top-right {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
  }

  h3 {
    margin: 0;
    font-size: 15px;
    font-weight: 700;
  }

  .date-nav {
    display: inline-flex;
    align-items: center;
    gap: 4px;

    .date-select {
      width: 124px;
    }
  }
}

.benchmark-strip {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 6px 12px;
  background: var(--bg-card);
  border: 1px solid var(--border-color);
  border-radius: 8px;

  .bench-title {
    flex-shrink: 0;
    font-size: 12px;
    font-weight: 700;
    color: var(--color-seal);
  }

  .bench-items {
    display: flex;
    align-items: center;
    gap: 6px;
    flex-wrap: wrap;
  }

  .bench-chip {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 3px 8px;
    border-radius: 5px;
    border: 1px solid var(--border-color);
    background: var(--bg-subtle);
    color: var(--text-main);
    font-size: 12px;
    cursor: pointer;

    &:hover {
      border-color: #3b82f6;
    }

    .bench-name {
      font-weight: 600;
    }

    .bench-tag {
      font-size: 11px;
      color: var(--text-muted);
    }
  }
}

/* True side-by-side cockpit on desktop >= 1024px */
.workbench {
  display: grid;
  grid-template-columns: minmax(430px, 0.96fr) minmax(540px, 1.38fr);
  gap: 8px;
  align-items: start;

  &.mode-three-day {
    grid-template-columns: minmax(860px, 1.48fr) minmax(560px, 1fr);
  }
}

.zones-panel {
  min-width: 0;
  overflow-x: auto;
}

.zones-grid {
  display: grid;
  gap: 8px;

  &.grid-2 {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  &.grid-4 {
    grid-template-columns: repeat(4, minmax(0, 1fr));
  }
}

.day-column {
  background: var(--bg-card);
  border: 1px solid var(--border-color);
  border-radius: 8px;
  overflow: hidden;
  display: flex;
  flex-direction: column;
  height: calc(100vh - 196px);
  min-height: 500px;
}

.day-head {
  padding: 7px 9px 6px;
  color: #fff;

  &.head-red {
    background: linear-gradient(135deg, #c81e1e 0%, #991b1b 100%);
  }

  &.head-green {
    background: linear-gradient(135deg, #0f766e 0%, #065f46 100%);
  }

  .day-head-date {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
    font-size: 13px;
    font-weight: 700;
    white-space: nowrap;
  }

  .live-pill {
    font-size: 10.5px;
    padding: 1px 6px;
    border-radius: 999px;
    background: rgba(255, 255, 255, 0.22);
    white-space: nowrap;
    flex-shrink: 0;
  }

  .day-head-kpi {
    margin-top: 2px;
    font-size: 11.5px;
    color: rgba(255, 255, 255, 0.92);

    strong {
      color: #fef08a;
      font-weight: 700;
    }
  }

  .day-head-cols {
    margin-top: 5px;
    padding-top: 4px;
    border-top: 1px solid rgba(255, 255, 255, 0.24);
    display: grid;
    font-size: 11px;
    font-weight: 600;
    color: rgba(255, 255, 255, 0.92);

    &.cols-4 {
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }

    &.cols-3 {
      grid-template-columns: 1.15fr 0.9fr 0.95fr;
    }

    .align-r {
      text-align: right;
    }
  }
}

.zone-list {
  flex: 1;
  overflow-y: auto;
  padding: 3px 6px;
}

.zone-empty {
  text-align: center;
  padding: 28px 8px;
  font-size: 12px;
  color: var(--text-muted);
}

.zone-row {
  padding: 6px 5px;
  border-bottom: 1px dashed var(--border-color);
  cursor: pointer;
  border-radius: 4px;
  transition: background-color 0.25s ease;

  &.flash-up {
    background-color: rgba(239, 68, 68, 0.16);
  }

  &.flash-down {
    background-color: rgba(16, 185, 129, 0.16);
  }

  &:hover {
    background: var(--row-hover);
  }

  &:last-child {
    border-bottom: none;
  }

  .zone-row-top {
    display: flex;
    align-items: center;
    flex-wrap: nowrap;
    gap: 5px;
    margin-bottom: 3px;
    min-width: 0;
  }

  .zone-row-concepts {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 4px;
    margin-bottom: 4px;
    padding-left: 18px;
  }

  .st-name {
    font-size: 13px;
    font-weight: 700;
    color: var(--text-main);
    flex-shrink: 0;
  }

  .mini-gn {
    font-size: 10.5px;
    padding: 0 5px;
    border-radius: 3px;
    background: var(--bg-subtle);
    color: var(--tag-fg);
    border: 1px solid var(--border-color);
    white-space: nowrap;
    line-height: 17px;
  }

  .mini-board {
    font-size: 10px;
    padding: 0 4px;
    border-radius: 3px;
    font-weight: 700;
    flex-shrink: 0;

    &.is-red-tag {
      background: var(--badge-red-bg);
      color: var(--badge-red-fg);
    }

    &.is-green-tag {
      background: var(--badge-green-bg);
      color: var(--badge-green-fg);
    }
  }

  .mini-warn {
    font-size: 10px;
    padding: 0 4px;
    border-radius: 3px;
    background: var(--color-warn-bg);
    color: var(--color-warn-fg);
    font-weight: 700;
    flex-shrink: 0;
  }

  .curve-btn {
    margin-left: auto;
    flex-shrink: 0;
    border: 1px solid var(--border-color);
    background: var(--bg-subtle);
    color: var(--color-accent);
    border-radius: 3px;
    padding: 0 5px;
    font-size: 10.5px;
    font-weight: 600;
    line-height: 17px;
    cursor: pointer;

    &:hover {
      background: var(--color-accent);
      border-color: var(--color-accent);
      color: #fff;
    }
  }

  .zone-row-metrics {
    display: grid;
    gap: 4px;
    font-size: 11.5px;
    font-weight: 600;
    font-variant-numeric: tabular-nums;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;

    span {
      white-space: nowrap;
    }

    &.cols-4 {
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }

    &.cols-3 {
      grid-template-columns: 1.15fr 0.9fr 0.95fr;
    }

    .m-seal {
      color: var(--color-seal);

      &.m-strong {
        font-weight: 700;
        color: var(--color-seal-strong);
      }

      &.is-withdraw {
        color: var(--color-withdraw);
        font-weight: 500;
      }
    }

    .m-seal-green {
      color: var(--color-seal-green);

      &.m-strong {
        font-weight: 700;
      }
    }

    .m-open-pct {
      font-size: 11px;
      font-weight: 600;
    }

    .m-pct {
      font-weight: 700;
      text-align: right;
    }
  }
}

.ranking-panel {
  background: var(--bg-card);
  border: 1px solid var(--border-color);
  border-radius: 8px;
  padding: 8px 10px;
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-width: 0;
}

.tab-grid {
  display: grid;
  grid-template-columns: repeat(5, minmax(0, 1fr));
  gap: 5px;

  .tab-pill {
    border: 1px solid var(--border-color);
    background: var(--bg-subtle);
    color: var(--text-main);
    border-radius: 5px;
    padding: 5px 4px;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.14s ease;

    &:hover {
      border-color: #dc2626;
    }

    &.active {
      background: #dc2626;
      border-color: #dc2626;
      color: #fff;
    }
  }
}

.rank-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 6px;

  .rank-toolbar-left,
  .rank-toolbar-right {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
  }

  .active-tab-name {
    font-size: 13px;
  }

  .rank-count {
    font-size: 12px;
    color: var(--text-muted);
  }

  .rank-search {
    width: 140px;
  }
}

.batch-bar {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 5px 10px;
  border-radius: 6px;
  background: rgba(245, 158, 11, 0.14);
  font-size: 12px;
}

.rank-table {
  width: 100%;
  cursor: pointer;

  :deep(.cell) {
    white-space: nowrap;
  }
}

.rank-stock-cell {
  display: flex;
  align-items: center;
  gap: 5px;

  .rank-stock-text {
    display: flex;
    flex-direction: column;
    line-height: 1.25;
  }

  .rank-name-line {
    display: flex;
    align-items: center;
    gap: 4px;

    .st-name {
      font-weight: 700;
      font-size: 12.5px;
    }
  }

  .rank-code-line {
    display: flex;
    align-items: center;
    gap: 5px;
    font-size: 11px;
    color: var(--text-muted);

    .code-mono {
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    }

    .warn-mini {
      color: var(--color-seal);
      font-weight: 600;
    }

    .curve-btn.is-inline {
      border: 1px solid var(--border-color);
      background: var(--bg-subtle);
      color: var(--color-accent);
      border-radius: 3px;
      padding: 0 5px;
      font-size: 10.5px;
      font-weight: 600;
      line-height: 16px;
      cursor: pointer;

      &:hover {
        background: var(--color-accent);
        border-color: var(--color-accent);
        color: #fff;
      }
    }
  }
}

.live-status-pill {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 2px 8px;
  border-radius: 999px;
  font-size: 11.5px;
  font-weight: 600;
  background: var(--bg-subtle);
  border: 1px solid var(--border-color);
  color: var(--text-secondary);

  &.is-live {
    background: var(--badge-red-bg);
    border-color: rgba(220, 38, 38, 0.35);
    color: var(--color-up);
  }

  .pulse-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--color-up);
    display: inline-block;
    animation: livePulse 1.3s infinite;
  }

  .sync-ts {
    font-style: normal;
    font-weight: 600;
    color: var(--text-muted);
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  }
}

.auto-refresh-ctrl {
  display: inline-flex;
  align-items: center;
  gap: 4px;

  .countdown-tag {
    font-size: 11.5px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    color: var(--color-accent);
    font-weight: 700;
    min-width: 22px;
  }
}

@keyframes livePulse {
  0% { opacity: 1; transform: scale(1); }
  50% { opacity: 0.35; transform: scale(0.8); }
  100% { opacity: 1; transform: scale(1); }
}

.two-line-num {
  display: flex;
  flex-direction: column;
  line-height: 1.25;
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;

  .num-prefix {
    font-style: normal;
    font-size: 10px;
    margin-right: 3px;
    opacity: 0.72;
  }
}

.lhb-cell {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}

.concept-str {
  font-size: 12px;
  color: var(--tag-fg);
}

.star-btn {
  font-size: 13px;
  color: var(--text-muted);
  cursor: pointer;
  flex-shrink: 0;

  &.starred,
  &:hover {
    color: #f59e0b;
  }
}

.is-up {
  color: var(--color-up);
  font-weight: 700;
}

.is-down {
  color: var(--color-down);
  font-weight: 700;
}

.is-amber {
  color: var(--color-seal);
  font-weight: 700;
}

.muted {
  color: var(--text-muted);
}

/* Below 1680px, stack 4-column 3-day comparison on top (full width, ~290px/col) and 10-tab ranking below (full width) */
@media (max-width: 1680px) {
  .workbench.mode-three-day {
    grid-template-columns: 1fr;
  }

  .workbench.mode-three-day .day-column {
    height: 430px;
    min-height: 390px;
  }
}

@media (max-width: 1180px) {
  .workbench {
    grid-template-columns: 1fr;
  }

  .day-column {
    height: 420px;
    min-height: 360px;
  }

  .zones-grid.grid-4 {
    grid-template-columns: repeat(2, minmax(220px, 1fr));
  }
}

@media (max-width: 820px) {
  .zones-grid.grid-4,
  .zones-grid.grid-2 {
    grid-template-columns: 1fr;
  }

  .tab-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
</style>
