<template>
  <div class="auction-page" :class="{ 'theme-dark': darkMode }">
    <!-- 顶部控制栏 -->
    <div class="top-bar">
      <div class="top-left">
        <h3>集合竞价异动</h3>
        <el-tag size="small" type="primary" effect="plain">同花顺官方 + 本地三节点演进</el-tag>
        <div class="date-nav">
          <el-button size="small" :disabled="!prevAvailableDate" @click="stepDate(1)">前一日</el-button>
          <el-select
            v-model="selectedDate"
            size="small"
            class="date-select"
            placeholder="最新交易日"
            @change="handleDateChange"
          >
            <el-option
              v-for="d in availableDates"
              :key="d"
              :label="d"
              :value="d"
            />
          </el-select>
          <el-button size="small" :disabled="!nextAvailableDate" @click="stepDate(-1)">后一日</el-button>
        </div>
      </div>

      <div class="top-right">
        <el-switch
          v-model="darkMode"
          size="small"
          active-text="深蓝模式"
          inactive-text="亮色"
          @change="persistTheme"
        />
        <el-button size="small" :loading="capturing" @click="handleManualCapture">
          采样落库
        </el-button>
        <el-button size="small" type="primary" :icon="Refresh" :loading="overviewLoading || rankingLoading" @click="refreshAll(true)">
          刷新
        </el-button>
      </div>
    </div>

    <!-- 短线风向标竞价基准条 -->
    <div v-if="benchmark.length > 0" class="benchmark-strip">
      <span class="bench-title">短线风向标</span>
      <div class="bench-items">
        <button
          v-for="b in benchmark"
          :key="b.ticker"
          type="button"
          class="bench-chip"
          @click="goStock(b.ticker)"
        >
          <span class="bench-name">{{ b.name }}</span>
          <span class="bench-pct" :class="numClass(b.auction_pct)">
            {{ formatSignedPct(b.auction_pct) }}
          </span>
          <span v-if="b.tags && b.tags.length" class="bench-tag">{{ b.tags[0] }}</span>
        </button>
      </div>
    </div>

    <!-- 主工作区：左中红绿四列 + 右侧 10 维排行榜 -->
    <div class="workbench">
      <!-- 左侧四区：3列红区 + 1列绿区 -->
      <div class="zones-panel" v-loading="overviewLoading">
        <div class="zones-grid">
          <!-- 红区（近 3 交易日多头竞价） -->
          <div
            v-for="zone in redZones"
            :key="`red-${zone.trade_date}`"
            class="day-column is-red"
            :class="{ 'is-live': zone.is_active }"
          >
            <div class="day-head head-red">
              <div class="day-head-date">
                <span>{{ zone.trade_date }}</span>
                <span v-if="zone.is_active" class="live-pill">当日</span>
              </div>
              <div class="day-head-kpi">
                一字: <strong>{{ zone.one_word_count }}</strong>个 | 封单: <strong>{{ formatYuan(zone.total_seal_yuan) }}</strong>
              </div>
              <div class="day-head-cols" :class="{ 'cols-4': zone.is_active, 'cols-3': !zone.is_active }">
                <span>9:15</span>
                <span>9:20</span>
                <span>9:25</span>
                <span v-if="zone.is_active">当前涨幅</span>
              </div>
            </div>

            <div class="zone-list">
              <div v-if="zone.items.length === 0" class="zone-empty">暂无多头竞价异动</div>
              <div
                v-for="item in zone.items"
                :key="`${zone.trade_date}-${item.stock_code}`"
                class="zone-row"
                @click="goStock(item.stock_code)"
              >
                <div class="zone-row-top">
                  <div class="zone-name-wrap">
                    <el-icon
                      class="star-btn"
                      :class="{ starred: watchlistStore.has(item.stock_code) }"
                      @click.stop="toggleStar(item.stock_code, item.stock_name)"
                    >
                      <StarFilled v-if="watchlistStore.has(item.stock_code)" />
                      <Star v-else />
                    </el-icon>
                    <span class="st-name">{{ item.stock_name }}</span>
                    <span
                      v-for="c in (item.concepts || []).slice(0, 1)"
                      :key="c"
                      class="mini-gn"
                    >
                      {{ c }}
                    </span>
                    <span v-if="item.board_label" class="mini-board is-red-tag">{{ item.board_label }}</span>
                    <span v-if="item.withdraw_warning" class="mini-warn">9:20撤单</span>
                  </div>
                </div>
                <div class="zone-row-metrics" :class="{ 'cols-4': zone.is_active, 'cols-3': !zone.is_active }">
                  <span class="m-seal">{{ formatYuanShort(item.seal_0915) }}</span>
                  <span class="m-seal" :class="{ 'is-withdraw': item.withdraw_warning }">
                    {{ formatYuanShort(item.seal_0920) }}
                  </span>
                  <span class="m-seal m-strong">{{ formatYuanShort(item.seal_0925) }}</span>
                  <span v-if="zone.is_active" class="m-pct" :class="numClass(item.current_change_pct ?? item.auction_pct)">
                    {{ formatSignedPct(item.current_change_pct ?? item.auction_pct) }}
                  </span>
                </div>
              </div>
            </div>
          </div>

          <!-- 绿区（当日空头/跌停核按钮） -->
          <div v-if="greenZone" class="day-column is-green is-live">
            <div class="day-head head-green">
              <div class="day-head-date">
                <span>{{ greenZone.trade_date }}</span>
                <span class="live-pill green-pill">空头/核按钮</span>
              </div>
              <div class="day-head-kpi">
                一字跌: <strong>{{ greenZone.one_word_count }}</strong>个 | 抛压: <strong>{{ formatYuan(greenZone.total_seal_yuan) }}</strong>
              </div>
              <div class="day-head-cols cols-4">
                <span>9:15</span>
                <span>9:20</span>
                <span>9:25</span>
                <span>当前涨幅</span>
              </div>
            </div>

            <div class="zone-list">
              <div v-if="greenZone.items.length === 0" class="zone-empty">暂无跌停/核按钮异动</div>
              <div
                v-for="item in greenZone.items"
                :key="`g-${item.stock_code}`"
                class="zone-row"
                @click="goStock(item.stock_code)"
              >
                <div class="zone-row-top">
                  <div class="zone-name-wrap">
                    <el-icon
                      class="star-btn"
                      :class="{ starred: watchlistStore.has(item.stock_code) }"
                      @click.stop="toggleStar(item.stock_code, item.stock_name)"
                    >
                      <StarFilled v-if="watchlistStore.has(item.stock_code)" />
                      <Star v-else />
                    </el-icon>
                    <span class="st-name">{{ item.stock_name }}</span>
                    <span
                      v-for="c in (item.concepts || []).slice(0, 1)"
                      :key="c"
                      class="mini-gn"
                    >
                      {{ c }}
                    </span>
                    <span v-if="item.board_label" class="mini-board is-green-tag">{{ item.board_label }}</span>
                  </div>
                </div>
                <div class="zone-row-metrics cols-4">
                  <span class="m-seal-green">{{ formatYuanShort(item.seal_0915) }}</span>
                  <span class="m-seal-green">{{ formatYuanShort(item.seal_0920) }}</span>
                  <span class="m-seal-green m-strong">{{ formatYuanShort(item.seal_0925) }}</span>
                  <span class="m-pct" :class="numClass(item.current_change_pct ?? item.auction_pct)">
                    {{ formatSignedPct(item.current_change_pct ?? item.auction_pct) }}
                  </span>
                </div>
              </div>
            </div>
          </div>
        </div>
      </div>

      <!-- 右侧：10 宫格竞价排行榜 -->
      <div class="ranking-panel">
        <!-- 2 行 × 5 宫格 Tab -->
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

        <!-- 榜单工具条 -->
        <div class="rank-toolbar">
          <div class="rank-toolbar-left">
            <strong class="active-tab-name">{{ activeTabLabel }}</strong>
            <span class="rank-count">({{ filteredRankingRows.length }})</span>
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
            <el-select v-model="marketFilter" size="small" style="width: 96px" @change="loadRanking(false)">
              <el-option value="a_share" label="全市场" />
              <el-option value="sh_sz_main" label="沪深主板" />
              <el-option value="gem" label="创业板" />
              <el-option value="star" label="科创板" />
            </el-select>
            <el-switch v-model="excludeSt" size="small" active-text="去ST" @change="loadRanking(false)" />
            <el-button
              size="small"
              :type="batchMode ? 'warning' : 'default'"
              plain
              @click="toggleBatchMode"
            >
              {{ batchMode ? '退出批量' : '批量操作' }}
            </el-button>
          </div>
        </div>

        <!-- 批量操作栏 -->
        <div v-if="batchMode" class="batch-bar">
          <span>已选 <strong>{{ selectedCodes.length }}</strong> 只</span>
          <el-button size="small" :disabled="selectedCodes.length === 0" @click="copySelectedCodes">
            复制 6 位代码
          </el-button>
          <el-button size="small" type="primary" :disabled="selectedCodes.length === 0" @click="batchAddWatchlist">
            一键加入自选池
          </el-button>
        </div>

        <!-- 榜单数据表格 -->
        <el-table
          :data="filteredRankingRows"
          v-loading="rankingLoading"
          size="small"
          class="rank-table"
          height="calc(100vh - 295px)"
          @selection-change="handleSelectionChange"
          @row-click="handleRankRowClick"
        >
          <el-table-column v-if="batchMode" type="selection" width="38" />

          <el-table-column label="名称 / 代码" min-width="148" fixed>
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
                    <span v-if="row.warn_name" class="warn-mini">{{ row.warn_name }}</span>
                  </div>
                </div>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="auction_pct" label="竞涨" width="76" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.auction_pct)">{{ formatSignedPct(row.auction_pct) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="current_change_pct" label="涨幅" width="76" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.current_change_pct)">{{ formatSignedPct(row.current_change_pct) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="seal_amount_yuan" label="封单/撮合" width="90" align="right" sortable>
            <template #default="{ row }">
              <div class="two-line-num">
                <strong class="is-up">{{ formatYuan(row.seal_amount_yuan) }}</strong>
                <small class="muted">{{ formatYuan(row.auction_amount) }}</small>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="auction_yesterday_ratio_pct" label="竞昨比" width="78" align="right" sortable>
            <template #default="{ row }">
              <span :class="(row.auction_yesterday_ratio_pct || 0) >= 8 ? 'is-up' : ''">
                {{ row.auction_yesterday_ratio_pct != null ? `${row.auction_yesterday_ratio_pct.toFixed(1)}%` : '—' }}
              </span>
            </template>
          </el-table-column>

          <el-table-column prop="auction_turnover_pct" label="竞换" width="68" align="right" sortable>
            <template #default="{ row }">
              {{ row.auction_turnover_pct != null ? `${row.auction_turnover_pct.toFixed(2)}%` : '—' }}
            </template>
          </el-table-column>

          <el-table-column prop="float_market_cap" label="实际流通" width="84" align="right" sortable>
            <template #default="{ row }">
              {{ formatYuan(row.float_market_cap) }}
            </template>
          </el-table-column>

          <el-table-column v-if="activeTab === 'yesterday_lhb'" label="龙虎榜" width="118" align="right">
            <template #default="{ row }">
              <div class="lhb-cell">
                <span :class="numClass(row.lhb_net_value)">{{ formatYuan(row.lhb_net_value) }}</span>
                <el-button
                  size="small"
                  type="primary"
                  link
                  @click.stop="openLhbDrawer(row)"
                >
                  席位
                </el-button>
              </div>
            </template>
          </el-table-column>

          <el-table-column label="概念" min-width="115" show-overflow-tooltip>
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
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Refresh, Search, Star, StarFilled } from '@element-plus/icons-vue'
import {
  captureAuctionCheckpoint,
  getAuctionOverview,
  getAuctionRanking,
  type AuctionBenchmarkItem,
  type AuctionDayZone,
  type AuctionRankingRow,
  type AuctionRankingTab
} from '@/api/auction-monitor'
import DragonTigerSeatDrawer from '@/components/DragonTigerSeatDrawer.vue'
import { useWatchlistStore } from '@/stores/watchlist'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const THEME_KEY = 'auction-monitor-dark-v1'
const darkMode = ref(localStorage.getItem(THEME_KEY) !== 'light')

const overviewLoading = ref(false)
const rankingLoading = ref(false)
const capturing = ref(false)

const selectedDate = ref('')
const availableDates = ref<string[]>([])
const benchmark = ref<AuctionBenchmarkItem[]>([])
const redZones = ref<AuctionDayZone[]>([])
const greenZone = ref<AuctionDayZone | null>(null)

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

function formatSignedPct(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

function formatYuan(val?: number | null): string {
  if (val == null || Number.isNaN(val) || val === 0) return '—'
  const abs = Math.abs(val)
  const sign = val < 0 ? '-' : ''
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(0)}万`
  return `${sign}${abs.toFixed(0)}`
}

function formatYuanShort(val?: number | null): string {
  if (val == null || Number.isNaN(val) || val === 0) return '—'
  const abs = Math.abs(val)
  if (abs >= 1e8) return `${(abs / 1e8).toFixed(1)}亿`
  if (abs >= 1e4) return `${(abs / 1e4).toFixed(0)}万`
  return `${abs.toFixed(0)}`
}

function goStock(code: string) {
  router.push(`/stock/${code}`)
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

async function loadOverview(force = false) {
  overviewLoading.value = true
  try {
    const res = await getAuctionOverview({
      trade_date: selectedDate.value || undefined,
      force
    })
    if (!selectedDate.value && res.active_date) {
      selectedDate.value = res.active_date
    }
    availableDates.value = res.available_dates || []
    benchmark.value = res.benchmark || []
    redZones.value = res.red_zones || []
    greenZone.value = res.green_zone || null
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '加载集合竞价总览失败')
  } finally {
    overviewLoading.value = false
  }
}

async function loadRanking(force = false) {
  rankingLoading.value = true
  try {
    const res = await getAuctionRanking({
      tab: activeTab.value,
      trade_date: selectedDate.value || undefined,
      market: marketFilter.value,
      exclude_st: excludeSt.value,
      force
    })
    rankingRows.value = res.items || []
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '加载竞价榜单失败')
  } finally {
    rankingLoading.value = false
  }
}

function selectTab(tab: AuctionRankingTab) {
  if (activeTab.value === tab) return
  activeTab.value = tab
  selectedRows.value = []
  void loadRanking(false)
}

function stepDate(delta: 1 | -1) {
  const target = delta > 0 ? prevAvailableDate.value : nextAvailableDate.value
  if (!target) return
  selectedDate.value = target
  void refreshAll(false)
}

function handleDateChange() {
  void refreshAll(false)
}

async function handleManualCapture() {
  capturing.value = true
  try {
    const res = await captureAuctionCheckpoint({
      checkpoint: '0925',
      trade_date: selectedDate.value || undefined
    })
    ElMessage.success(`已完成 09:25 节点采样落库（${res.captured} 只标的）`)
    await loadOverview(true)
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '采样落库失败')
  } finally {
    capturing.value = false
  }
}

async function refreshAll(force = false) {
  await Promise.all([loadOverview(force), loadRanking(force)])
}

onMounted(() => {
  void watchlistStore.ensureLoaded()
  void refreshAll(false)
})
</script>

<style lang="scss" scoped>
.auction-page {
  --bg-page: #f0f2f5;
  --bg-card: #ffffff;
  --bg-subtle: #f8fafc;
  --border-color: #e5eaf3;
  --text-main: #111827;
  --text-muted: #64748b;
  --row-hover: #f1f5f9;

  display: flex;
  flex-direction: column;
  gap: 10px;
  color: var(--text-main);

  &.theme-dark {
    --bg-page: #0b1220;
    --bg-card: #121c2e;
    --bg-subtle: #18253d;
    --border-color: #243554;
    --text-main: #e2e8f0;
    --text-muted: #94a3b8;
    --row-hover: #1c2c47;

    background: var(--bg-page);
    padding: 10px;
    border-radius: 10px;

    :deep(.el-table) {
      --el-table-bg-color: #121c2e;
      --el-table-tr-bg-color: #121c2e;
      --el-table-header-bg-color: #18253d;
      --el-table-row-hover-bg-color: #1c2c47;
      --el-table-border-color: #243554;
      --el-table-text-color: #e2e8f0;
      --el-table-header-text-color: #cbd5e1;
    }
  }
}

.top-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px;
  padding: 10px 14px;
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
    font-size: 16px;
    font-weight: 700;
  }

  .date-nav {
    display: inline-flex;
    align-items: center;
    gap: 4px;

    .date-select {
      width: 132px;
    }
  }
}

.benchmark-strip {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 8px 14px;
  background: var(--bg-card);
  border: 1px solid var(--border-color);
  border-radius: 8px;
  overflow-x: auto;

  .bench-title {
    flex-shrink: 0;
    font-size: 12px;
    font-weight: 700;
    color: #f59e0b;
  }

  .bench-items {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: nowrap;
  }

  .bench-chip {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 4px 10px;
    border-radius: 6px;
    border: 1px solid var(--border-color);
    background: var(--bg-subtle);
    color: var(--text-main);
    font-size: 12px;
    cursor: pointer;
    white-space: nowrap;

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

.workbench {
  display: grid;
  grid-template-columns: minmax(0, 1.38fr) minmax(420px, 1fr);
  gap: 10px;
  align-items: start;
}

.zones-panel {
  min-width: 0;
}

.zones-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 8px;
}

.day-column {
  background: var(--bg-card);
  border: 1px solid var(--border-color);
  border-radius: 8px;
  overflow: hidden;
  display: flex;
  flex-direction: column;
  height: calc(100vh - 200px);
  min-height: 540px;
}

.day-head {
  padding: 8px 10px 6px;
  color: #fff;

  &.head-red {
    background: linear-gradient(135deg, #c53030 0%, #9b2c2c 100%);
  }

  &.head-green {
    background: linear-gradient(135deg, #0f766e 0%, #065f46 100%);
  }

  .day-head-date {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 13px;
    font-weight: 700;
  }

  .live-pill {
    font-size: 10px;
    padding: 1px 6px;
    border-radius: 999px;
    background: rgba(255, 255, 255, 0.22);
  }

  .day-head-kpi {
    margin-top: 3px;
    font-size: 11.5px;
    opacity: 0.94;
  }

  .day-head-cols {
    margin-top: 6px;
    padding-top: 4px;
    border-top: 1px solid rgba(255, 255, 255, 0.2);
    display: grid;
    font-size: 11px;
    opacity: 0.85;

    &.cols-4 {
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }

    &.cols-3 {
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }
  }
}

.zone-list {
  flex: 1;
  overflow-y: auto;
  padding: 4px 6px;
}

.zone-empty {
  text-align: center;
  padding: 28px 8px;
  font-size: 12px;
  color: var(--text-muted);
}

.zone-row {
  padding: 7px 6px;
  border-bottom: 1px dashed var(--border-color);
  cursor: pointer;
  border-radius: 4px;

  &:hover {
    background: var(--row-hover);
  }

  &:last-child {
    border-bottom: none;
  }

  .zone-row-top {
    margin-bottom: 4px;
  }

  .zone-name-wrap {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 4px;
  }

  .st-name {
    font-size: 13px;
    font-weight: 700;
  }

  .mini-gn {
    font-size: 10.5px;
    padding: 0 4px;
    border-radius: 3px;
    background: var(--bg-subtle);
    color: var(--text-muted);
    border: 1px solid var(--border-color);
  }

  .mini-board {
    font-size: 10.5px;
    padding: 0 4px;
    border-radius: 3px;
    font-weight: 600;

    &.is-red-tag {
      background: rgba(239, 68, 68, 0.16);
      color: #f87171;
    }

    &.is-green-tag {
      background: rgba(16, 185, 129, 0.16);
      color: #34d399;
    }
  }

  .mini-warn {
    font-size: 10px;
    padding: 0 4px;
    border-radius: 3px;
    background: rgba(245, 158, 11, 0.22);
    color: #f59e0b;
    font-weight: 600;
  }

  .zone-row-metrics {
    display: grid;
    font-size: 11.5px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;

    &.cols-4 {
      grid-template-columns: repeat(4, minmax(0, 1fr));
    }

    &.cols-3 {
      grid-template-columns: repeat(3, minmax(0, 1fr));
    }

    .m-seal {
      color: #f59e0b;

      &.m-strong {
        font-weight: 700;
        color: #ef4444;
      }

      &.is-withdraw {
        color: var(--text-muted);
        text-decoration: line-through;
      }
    }

    .m-seal-green {
      color: #34d399;

      &.m-strong {
        font-weight: 700;
      }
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
  padding: 10px;
  display: flex;
  flex-direction: column;
  gap: 8px;
  min-width: 0;
}

.tab-grid {
  display: grid;
  grid-template-columns: repeat(5, minmax(0, 1fr));
  gap: 6px;

  .tab-pill {
    border: 1px solid var(--border-color);
    background: var(--bg-subtle);
    color: var(--text-main);
    border-radius: 6px;
    padding: 6px 4px;
    font-size: 12px;
    font-weight: 600;
    cursor: pointer;
    transition: all 0.15s ease;

    &:hover {
      border-color: #ef4444;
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
  gap: 8px;

  .rank-toolbar-left,
  .rank-toolbar-right {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
  }

  .active-tab-name {
    font-size: 13.5px;
  }

  .rank-count {
    font-size: 12px;
    color: var(--text-muted);
  }

  .rank-search {
    width: 150px;
  }
}

.batch-bar {
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 6px 10px;
  border-radius: 6px;
  background: rgba(245, 158, 11, 0.14);
  font-size: 12.5px;
}

.rank-table {
  width: 100%;
  cursor: pointer;
}

.rank-stock-cell {
  display: flex;
  align-items: center;
  gap: 5px;

  .rank-stock-text {
    display: flex;
    flex-direction: column;
    line-height: 1.3;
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
      color: #f59e0b;
    }
  }
}

.two-line-num {
  display: flex;
  flex-direction: column;
  line-height: 1.25;
}

.lhb-cell {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}

.concept-str {
  font-size: 11.5px;
  color: var(--text-muted);
}

.star-btn {
  font-size: 13px;
  color: #64748b;
  cursor: pointer;
  flex-shrink: 0;

  &.starred,
  &:hover {
    color: #f59e0b;
  }
}

.is-up {
  color: #ef4444;
  font-weight: 600;
}

.is-down {
  color: #10b981;
  font-weight: 600;
}

.muted {
  color: var(--text-muted);
}

@media (max-width: 1440px) {
  .workbench {
    grid-template-columns: 1fr;
  }

  .day-column {
    height: 460px;
    min-height: 420px;
  }
}

@media (max-width: 900px) {
  .zones-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  .tab-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}
</style>
