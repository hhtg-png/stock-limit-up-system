<template>
  <div class="limit-up-list">
    <!-- 今日 3 秒作战快览（竞价最强 / 龙虎榜精选 / 自选动态，可折叠） -->
    <DailyCommandStrip />

    <!-- 顶部盘中情绪 KPI 概览条（含悬停梯队与板块分布浮层） -->
    <div v-if="kpiStats.total > 0" class="monitor-kpi-strip">
      <div class="kpi-tile">
        <div class="kpi-tile-label">封板 / 炸板</div>
        <div class="kpi-tile-value">
          <span class="is-up">{{ kpiStats.sealedCount }}</span>
          <span class="kpi-sep"> / </span>
          <span class="is-down">{{ kpiStats.openedCount }}</span>
        </div>
        <div class="kpi-tile-sub">总计 {{ kpiStats.total }} 只触板</div>
      </div>

      <div class="kpi-tile">
        <div class="kpi-tile-label">封板率</div>
        <div class="kpi-tile-value" :class="sealRateClass">
          {{ kpiStats.sealRateText }}
        </div>
        <div class="kpi-tile-sub">{{ kpiStats.sealedCount }} 封 / {{ kpiStats.openedCount }} 炸</div>
      </div>

      <el-popover placement="bottom-start" :width="340" trigger="hover">
        <template #reference>
          <div class="kpi-tile is-interactive">
            <div class="kpi-tile-label">连板家数 / 最高</div>
            <div class="kpi-tile-value">
              <span class="is-up">{{ kpiStats.continuousCount }}只</span>
              <span class="kpi-sep"> / </span>
              <span>{{ kpiStats.maxBoard }}板</span>
            </div>
            <div class="kpi-tile-sub">首板 {{ kpiStats.firstBoardCount }} 只 · 悬停看梯队</div>
          </div>
        </template>
        <div class="popover-panel">
          <div class="popover-title">连板梯队（按封单排序）</div>
          <div v-if="ladderGroups.length === 0" class="popover-empty">当前无 2 板及以上连板股</div>
          <div v-else class="ladder-list">
            <div v-for="group in ladderGroups" :key="group.boards" class="ladder-group">
              <div class="ladder-head">
                <el-tag size="small" type="danger" effect="dark">{{ group.boards }}板</el-tag>
                <span class="ladder-cnt">{{ group.items.length }} 只</span>
              </div>
              <div class="ladder-items">
                <div
                  v-for="st in group.items"
                  :key="st.stock_code"
                  class="ladder-stock"
                  @click="handleRowClick(st)"
                >
                  <span class="ladder-name">
                    {{ st.stock_name }}
                    <el-tag v-if="st.is_one_word" size="small" type="danger" effect="plain">一字</el-tag>
                  </span>
                  <span class="ladder-meta">
                    {{ monitorSealTime(st) || '—' }} · {{ formatSealInYi(st.seal_amount) }}
                  </span>
                </div>
              </div>
            </div>
          </div>
          <div class="popover-footer">
            一字连板 {{ kpiStats.oneWordContinuousCount }} 只 · 首板 {{ kpiStats.firstBoardCount }} 只
          </div>
        </div>
      </el-popover>

      <el-popover placement="bottom" :width="330" trigger="hover">
        <template #reference>
          <div class="kpi-tile is-interactive">
            <div class="kpi-tile-label">全市场涨跌</div>
            <div class="kpi-tile-value">
              <template v-if="marketBreadth?.available">
                <span class="is-up">{{ marketBreadth.up_count }}</span>
                <span class="kpi-sep">/</span>
                <span class="is-down">{{ marketBreadth.down_count }}</span>
              </template>
              <span v-else class="muted">加载中</span>
            </div>
            <div class="kpi-tile-sub">
              {{ marketBreadth?.available ? `上涨占比 ${marketBreadth.up_ratio}% · 悬停看分布` : '悬停看9档分布' }}
            </div>
          </div>
        </template>
        <div class="popover-panel">
          <div class="popover-title">
            全市场涨跌分布（共 {{ marketBreadth?.total_count || 0 }} 只 · 平盘 {{ marketBreadth?.flat_count || 0 }}）
          </div>
          <div v-if="!marketBreadth?.available" class="popover-empty">全市场实时快照暂未就绪</div>
          <div v-else class="sector-bars">
            <div v-for="b in marketBreadth.buckets" :key="b.key" class="sector-bar-row">
              <span class="sector-bar-name">{{ b.label }}</span>
              <div class="sector-bar-track">
                <div
                  class="sector-bar-fill"
                  :class="`tone-${b.tone}`"
                  :style="{ width: `${breadthBarPct(b.count)}%` }"
                />
              </div>
              <span class="sector-bar-cnt">{{ b.count }}</span>
            </div>
          </div>
        </div>
      </el-popover>

      <div
        class="kpi-tile is-interactive"
        :class="{ 'is-active': filters.onlyOneWord }"
        @click="toggleOnlyOneWord"
      >
        <div class="kpi-tile-label">一字板</div>
        <div class="kpi-tile-value is-up">{{ kpiStats.oneWordCount }}只</div>
        <div class="kpi-tile-sub">{{ filters.onlyOneWord ? '已筛选仅看一字板' : '点击筛选一字板' }}</div>
      </div>

      <div class="kpi-tile">
        <div class="kpi-tile-label">封单总额</div>
        <div class="kpi-tile-value">{{ kpiStats.totalSealYi }}亿</div>
        <div class="kpi-tile-sub">当前封板买一封单合计</div>
      </div>

      <el-popover placement="bottom-end" :width="340" trigger="hover">
        <template #reference>
          <div class="kpi-tile is-interactive">
            <div class="kpi-tile-label">题材涨停分布</div>
            <div class="kpi-tile-value kpi-sector-top">
              {{ topSectorSummary }}
            </div>
            <div class="kpi-tile-sub">{{ sectorDistribution.length }} 个题材 · 悬停看全部</div>
          </div>
        </template>
        <div class="popover-panel">
          <div class="popover-title">题材涨停家数（点击快速筛选）</div>
          <div class="sector-bars">
            <div
              v-for="sec in sectorDistribution.slice(0, 12)"
              :key="sec.name"
              class="sector-bar-row"
              @click="selectSectorFromPopover(sec.name)"
            >
              <span class="sector-bar-name">{{ sec.name }}</span>
              <div class="sector-bar-track">
                <div class="sector-bar-fill" :style="{ width: `${sec.pct}%` }" />
              </div>
              <span class="sector-bar-cnt">{{ sec.count }}</span>
            </div>
          </div>
          <div v-if="sectorDistribution.length > 12" class="sector-pills-more">
            <el-tag
              v-for="sec in sectorDistribution.slice(12, 30)"
              :key="sec.name"
              size="small"
              type="info"
              effect="plain"
              class="sector-pill-click"
              @click="selectSectorFromPopover(sec.name)"
            >
              {{ sec.name }} {{ sec.count }}
            </el-tag>
          </div>
        </div>
      </el-popover>
    </div>

    <!-- 筛选区 -->
    <div class="filter-bar card">
      <el-form class="filter-form" inline>
        <el-form-item label="交易日期" class="date-filter">
          <div class="date-navigation">
            <el-button
              :icon="ArrowLeft"
              aria-label="前一交易日"
              title="前一交易日"
              :disabled="datesLoading || loading || !previousDate"
              @click="moveDate(-1)"
            />
            <el-date-picker
            v-model="selectedDate"
            type="date"
            value-format="YYYY-MM-DD"
            format="YYYY-MM-DD"
            :clearable="false"
            :editable="false"
            :disabled="!calendarReady"
            :disabled-date="isDateDisabled"
            style="width: 150px"
            @change="handleDateChange"
            />
            <el-button
              :icon="ArrowRight"
              aria-label="后一交易日"
              title="后一交易日"
              :disabled="datesLoading || loading || !nextDate"
              @click="moveDate(1)"
            />
            <el-button v-if="calendarError" class="calendar-retry" link type="primary" :loading="datesLoading" @click="loadNavigationDates()">
              重试交易日历
            </el-button>
          </div>
        </el-form-item>
        <el-form-item label="连板天数" class="board-filter">
          <el-select v-model="filters.boardScope" placeholder="全部" clearable style="width: 120px" @change="applyFilters">
            <el-option label="首板" value="first" />
            <el-option label="二板" value="exact-2" />
            <el-option label="三板" value="exact-3" />
            <el-option label="四板" value="exact-4" />
            <el-option label="五板" value="exact-5" />
            <el-option label="2板以上" value="min-2" />
            <el-option label="3板以上" value="min-3" />
            <el-option label="4板以上" value="min-4" />
            <el-option label="5板以上" value="min-5" />
          </el-select>
        </el-form-item>
        <el-form-item label="昨日连板天数" class="board-filter">
          <el-select v-model="filters.yesterdayBoardScope" placeholder="全部" clearable style="width: 120px" @change="applyFilters">
            <el-option label="首板" value="first" />
            <el-option label="二板" value="exact-2" />
            <el-option label="三板" value="exact-3" />
            <el-option label="四板" value="exact-4" />
            <el-option label="五板" value="exact-5" />
            <el-option label="2板以上" value="min-2" />
            <el-option label="3板以上" value="min-3" />
            <el-option label="4板以上" value="min-4" />
            <el-option label="5板以上" value="min-5" />
          </el-select>
        </el-form-item>
        <el-form-item label="涨停原因">
          <el-select v-model="filters.reasonCategory" placeholder="全部" clearable style="width: 140px" @change="applyFilters">
            <el-option v-for="r in reasonCategories" :key="r" :label="r" :value="r" />
          </el-select>
        </el-form-item>
        <el-form-item label="状态">
          <el-select v-model="filters.status" placeholder="全部" clearable style="width: 100px" @change="applyFilters">
            <el-option label="封板" value="sealed" />
            <el-option label="开板" value="opened" />
          </el-select>
        </el-form-item>
        <el-form-item label="价格" class="price-filter">
          <div class="price-filter__content">
            <div class="price-presets">
              <el-button
                v-for="range in priceRanges"
                :key="range.label"
                size="small"
                :type="filters.activePriceRange === range.label ? 'primary' : 'default'"
                @click="applyPriceRange(range)"
              >
                {{ range.label }}
              </el-button>
            </div>
            <div class="price-inputs">
              <el-input
                v-model="filters.minPrice"
                class="price-input"
                type="number"
                placeholder="最低"
                size="small"
                clearable
                @input="handleCustomPriceChange"
              />
              <span class="price-separator">-</span>
              <el-input
                v-model="filters.maxPrice"
                class="price-input"
                type="number"
                placeholder="最高"
                size="small"
                clearable
                @input="handleCustomPriceChange"
              />
            </div>
          </div>
        </el-form-item>
        <span class="filter-break" aria-hidden="true"></span>
        <el-form-item label="排序" class="filter-sort">
          <el-button-group size="small">
            <el-button :type="sortBy === 'time' ? 'primary' : 'default'" @click="setSortBy('time')">首封</el-button>
            <el-button :type="sortBy === 'reseal_time' ? 'primary' : 'default'" @click="setSortBy('reseal_time')">回封</el-button>
            <el-button :type="sortBy === 'yesterday_final_seal_time' ? 'primary' : 'default'" @click="setSortBy('yesterday_final_seal_time')">昨日终封</el-button>
            <el-button :type="sortBy === 'yesterday_open_change_pct' ? 'primary' : 'default'" @click="setSortBy('yesterday_open_change_pct')">昨日竞价</el-button>
            <el-button :type="sortBy === 'today_open_change_pct' ? 'primary' : 'default'" @click="setSortBy('today_open_change_pct')">今日竞价</el-button>
            <el-button :type="sortBy === 'seal_amount' ? 'primary' : 'default'" @click="setSortBy('seal_amount')">封单</el-button>
            <el-button :type="sortBy === 'continuous_days' ? 'primary' : 'default'" @click="setSortBy('continuous_days')">连板</el-button>
          </el-button-group>
        </el-form-item>
        <el-form-item label="方向" class="filter-sort filter-sort-direction">
          <el-button-group size="small">
            <el-button :type="effectiveOrder === 'asc' ? 'primary' : 'default'" @click="setSortOrder('asc')">顺序</el-button>
            <el-button :type="effectiveOrder === 'desc' ? 'primary' : 'default'" @click="setSortOrder('desc')">倒序</el-button>
          </el-button-group>
        </el-form-item>
        <el-form-item v-if="displayTradeDate" class="filter-date-tag">
          <el-tag :type="isFallbackDate ? 'warning' : 'info'" size="small">
            数据日期 {{ displayTradeDate }}
          </el-tag>
        </el-form-item>
        <el-form-item v-if="previousTradeDate" class="filter-date-tag">
          <el-tag type="info" size="small">昨日日期 {{ previousTradeDate }}</el-tag>
        </el-form-item>
        <el-form-item class="filter-actions">
          <el-button
            size="small"
            :type="filters.onlyOneWord ? 'danger' : 'default'"
            :plain="!filters.onlyOneWord"
            @click="toggleOnlyOneWord"
          >
            仅看一字板
          </el-button>
          <el-button @click="resetFilters">重置</el-button>
          <el-button type="warning" @click="refreshData" :loading="refreshing">刷新数据</el-button>
          <el-button @click="exportData">导出</el-button>
        </el-form-item>
      </el-form>
    </div>

    <!-- 数据表格 -->
    <div class="data-table card">
      <el-table 
        ref="tableRef"
        :data="tableData" 
        v-loading="loading"
        stripe
        height="calc(100vh - 260px)"
        @row-click="handleRowClick"
        :header-cell-style="{ background: '#fafafa', fontWeight: 500 }"
      >
        <el-table-column prop="stock_code" label="代码" width="95" fixed />
        <el-table-column prop="stock_name" label="名称" width="215" fixed>
          <template #default="{ row }">
            <div class="name-badge-cell">
              <el-icon
                class="star-btn"
                :class="{ starred: watchlistStore.has(row.stock_code) }"
                @click.stop="toggleStar(row.stock_code, row.stock_name)"
              >
                <StarFilled v-if="watchlistStore.has(row.stock_code)" />
                <Star v-else />
              </el-icon>
              <span>{{ row.stock_name }}</span>
              <el-tag
                v-if="hotBadge(row.stock_code)"
                size="small"
                :type="hotBadge(row.stock_code)!.type"
                effect="light"
                class="break-mini-tag"
              >
                {{ hotBadge(row.stock_code)!.label }}
              </el-tag>
              <el-tooltip
                v-if="lhbBadge(row.stock_code)"
                :content="`${lhbBadge(row.stock_code)!.tooltip}（点击直看席位明细）`"
                placement="top"
              >
                <el-tag
                  size="small"
                  :type="lhbBadge(row.stock_code)!.type"
                  effect="plain"
                  class="break-mini-tag clickable-lhb-tag"
                  @click.stop="openLhbDrawer(row)"
                >
                  {{ lhbBadge(row.stock_code)!.label }}
                </el-tag>
              </el-tooltip>
              <el-tooltip
                v-if="auctionBadge(row.stock_code)"
                :content="auctionBadge(row.stock_code)!.tooltip"
                placement="top"
              >
                <el-tag
                  size="small"
                  type="danger"
                  effect="plain"
                  class="break-mini-tag"
                >
                  {{ auctionBadge(row.stock_code)!.label }}
                </el-tag>
              </el-tooltip>
              <el-tag
                v-if="row.open_count > 0"
                size="small"
                type="warning"
                effect="plain"
                class="break-mini-tag"
              >
                炸{{ row.open_count }}
              </el-tag>
            </div>
          </template>
        </el-table-column>
        <el-table-column prop="continuous_limit_up_days" label="连板" width="75" align="center">
          <template #default="{ row }">
            <el-tag 
              v-if="row.continuous_limit_up_days > 1" 
              type="info" 
              size="small"
            >{{ row.continuous_limit_up_days }}板</el-tag>
            <span v-else>{{ getTodayBoardCount(row) === 1 ? '首板' : '—' }}</span>
          </template>
        </el-table-column>
        <el-table-column label="盘中首封" width="95">
          <template #default="{ row }">{{ monitorSealTime(row) || '—' }}</template>
        </el-table-column>
        <el-table-column label="状态" width="80" align="center">
          <template #default="{ row }">
            <el-tag :type="getLimitUpStatus(row) === '炸板' ? 'warning' : 'info'" size="small">
              {{ getLimitUpStatus(row) }}
            </el-tag>
            <el-tag v-if="row.is_one_word" class="one-word-tag" type="danger" size="small">
              一字
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column prop="open_count" label="开板" width="65" align="center">
          <template #default="{ row }">
            <span v-if="row.open_count > 0" class="open-count">{{ row.open_count }}次</span>
            <span v-else>-</span>
          </template>
        </el-table-column>
        <el-table-column label="首次回封" width="95" align="center">
          <template #default="{ row }">{{ firstReseal(row) || (row.open_count > 1 ? '未记录' : '—') }}</template>
        </el-table-column>
        <el-table-column label="终封时间" width="95" align="center">
          <template #default="{ row }">
            <span
              v-if="row.is_sealed && row.final_seal_time"
              :class="{ 'resealed-highlight': isResealedLater(row) }"
            >
              {{ monitorSealTime(row, true) }}
            </span>
            <span v-else>-</span>
          </template>
        </el-table-column>
        <el-table-column prop="yesterday_first_limit_up_time" label="昨日首封" width="95" align="center">
          <template #default="{ row }">
            {{ formatLimitUpContextTime(row.yesterday_first_limit_up_time) }}
          </template>
        </el-table-column>
        <el-table-column prop="yesterday_final_seal_time" label="昨日终封" width="95" align="center">
          <template #default="{ row }">
            {{ formatLimitUpContextTime(row.yesterday_final_seal_time) }}
          </template>
        </el-table-column>
        <el-table-column prop="yesterday_open_change_pct" label="昨日竞价" width="95" align="right">
          <template #default="{ row }">
            <span class="auction-change" :class="{ up: row.yesterday_open_change_pct > 0, down: row.yesterday_open_change_pct < 0 }">
              {{ formatOpeningChangePct(row.yesterday_open_change_pct) }}
            </span>
          </template>
        </el-table-column>
        <el-table-column prop="today_open_change_pct" label="今日竞价" width="95" align="right">
          <template #default="{ row }">
            <span class="auction-change" :class="{ up: row.today_open_change_pct > 0, down: row.today_open_change_pct < 0 }">
              {{ formatOpeningChangePct(row.today_open_change_pct) }}
            </span>
          </template>
        </el-table-column>
        <el-table-column prop="change_pct" label="当前涨幅" width="95" align="right">
          <template #default="{ row }">
            <span class="auction-change" :class="{ up: row.change_pct > 0, down: row.change_pct < 0 }">
              {{ formatOpeningChangePct(row.change_pct) }}
            </span>
          </template>
        </el-table-column>
        <el-table-column prop="limit_up_price" label="涨停价" width="85" align="right">
          <template #default="{ row }">
            {{ row.limit_up_price?.toFixed(2) }}
          </template>
        </el-table-column>
        <el-table-column prop="seal_amount" label="封单(万)" width="115" align="right">
          <template #default="{ row }">
            <div class="seal-amount-cell">
              <div>{{ row.seal_amount ? row.seal_amount.toFixed(0) : '-' }}</div>
              <div v-if="formatSealFloatRatio(row)" class="seal-float-ratio">
                占流通 {{ formatSealFloatRatio(row) }}
              </div>
            </div>
          </template>
        </el-table-column>
        <el-table-column prop="turnover_rate" label="换手率" width="80" align="right">
          <template #default="{ row }">
            {{ formatTurnoverRate(row.turnover_rate) }}
          </template>
        </el-table-column>
        <el-table-column prop="amount" label="成交额(亿)" width="100" align="right">
          <template #default="{ row }">
            {{ formatAmountInYi(row.amount) }}
          </template>
        </el-table-column>
        <el-table-column prop="tradable_market_value" label="实际流通值(亿)" width="120" align="right">
          <template #default="{ row }">
            {{ formatTradableMarketValue(row.tradable_market_value) }}
          </template>
        </el-table-column>
        <el-table-column prop="reason_category" label="题材" width="100" />
        <el-table-column prop="limit_up_reason" label="涨停原因" min-width="180" show-overflow-tooltip />
      </el-table>
    </div>

    <MobileLimitUpCards
      :items="tableData"
      :loading="loading"
      @select="handleRowClick"
    />

    <DragonTigerSeatDrawer
      v-model="lhbDrawerVisible"
      :stock-code="lhbDrawerCode"
      :stock-name="lhbDrawerName"
      :trade-date="hithinkSignals?.trade_date || undefined"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, ref, reactive, onMounted, onUnmounted, nextTick } from 'vue'
import DailyCommandStrip from '@/components/DailyCommandStrip.vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { ArrowLeft, ArrowRight, Star, StarFilled } from '@element-plus/icons-vue'
import { getRealtimeLimitUp, getLimitUpDates } from '@/api/limit-up'
import { getHotRankSummary, getMarketBreadth } from '@/api/hot-rank'
import { getChinaDateString } from '@/utils/chinaDate'
import { useTradingCalendar } from '@/composables/useTradingCalendar'
import { useLimitUpStore } from '@/stores/limit-up'
import { useWatchlistStore } from '@/stores/watchlist'
import type { LimitUpRealtime } from '@/types/limit-up'
import type { MarketBreadthResponse } from '@/types/hot-rank'
import { getHiThinkSignalsMap } from '@/api/dragon-tiger'
import type { HiThinkSignalsMap } from '@/types/dragon-tiger'
import DragonTigerSeatDrawer from '@/components/DragonTigerSeatDrawer.vue'
import MobileLimitUpCards from '@/components/stock/MobileLimitUpCards.vue'
import { firstReseal, monitorSealTime, buildLimitUpCsv, formatLimitUpContextTime, formatOpeningChangePct, getLimitUpStatus, getTodayBoardCount, sortByYesterdayFinalSealTime, sortByOpeningChangePct, sortByLimitUpField } from '@/utils/limitUpContext'

const router = useRouter()
const limitUpStore = useLimitUpStore()
const watchlistStore = useWatchlistStore()
const marketBreadth = ref<MarketBreadthResponse | null>(null)
const hotRankMap = ref<Record<string, { rank: number; board_count: number }>>({})
const hithinkSignals = ref<HiThinkSignalsMap | null>(null)
const lhbDrawerVisible = ref(false)
const lhbDrawerCode = ref('')
const lhbDrawerName = ref('')

function openLhbDrawer(row: LimitUpRealtime) {
  lhbDrawerCode.value = row.stock_code
  lhbDrawerName.value = row.stock_name
  lhbDrawerVisible.value = true
}

const loading = ref(false)
const refreshing = ref(false)
const tableRef = ref<any>()
const todayDate = ref(getChinaDateString())
const selectedDate = ref(todayDate.value)
const navigationDates = ref<string[]>([])
const datesLoading = ref(true)
const calendarError = ref(false)
const { calendarReady, setTradingCalendar, isTradingDate, normalizeTradingDate, isDateDisabled } = useTradingCalendar()
const sortBy = ref<MonitorSort>('time')
const sortDirection = ref<'asc' | 'desc' | null>(null)
const RESYNC_INTERVAL = 90000
const COHORT_REFRESH_INTERVAL = 15000
let refreshTimer: number | null = null
let refreshInterval = RESYNC_INTERVAL
let priceQueryTimer: number | null = null
let requestSequence = 0
let calendarSequence = 0
let disposed = false
let activeRequest: { key: string; sequence: number; promise: Promise<boolean> } | null = null

type MonitorSort = 'time' | 'reseal_time' | 'yesterday_final_seal_time' | 'yesterday_open_change_pct' | 'today_open_change_pct' | 'seal_amount' | 'continuous_days'

type BoardScope = '' | 'first' | 'exact-2' | 'exact-3' | 'exact-4' | 'exact-5' | 'min-2' | 'min-3' | 'min-4' | 'min-5'

interface PriceRange {
  label: string
  min: number
  max: number
}

const priceRanges: PriceRange[] = [
  { label: '1-20', min: 1, max: 20 },
  { label: '20-50', min: 20, max: 50 },
  { label: '50-100', min: 50, max: 100 },
  { label: '100-9999', min: 100, max: 9999 }
]

const filters = reactive({
  boardScope: '' as BoardScope,
  yesterdayBoardScope: '' as BoardScope,
  reasonCategory: '',
  status: '',
  minPrice: '',
  maxPrice: '',
  activePriceRange: '',
  onlyOneWord: false
})

interface FetchOptions {
  showLoading?: boolean
  silent?: boolean
}

const displayTradeDate = computed(() => limitUpStore.tradeDate)
const previousTradeDate = computed(() => limitUpStore.realtimeList.find(item => item.previous_trade_date)?.previous_trade_date || '')
const isSelectedToday = computed(() => selectedDate.value === todayDate.value)
// A weekend selection can show Friday. Step from that displayed session so
// "previous" reaches Thursday rather than requesting Friday a second time.
const navigationAnchor = computed(() => displayTradeDate.value || selectedDate.value)
const previousDate = computed(() => navigationDates.value.filter(day => day < navigationAnchor.value).pop() || '')
const nextDate = computed(() => navigationDates.value.find(day => day > navigationAnchor.value) || '')
const isFallbackDate = computed(
  () => Boolean(displayTradeDate.value && displayTradeDate.value !== selectedDate.value)
)

const reasonCategories = computed(() => {
  const cats = new Set<string>()
  limitUpStore.realtimeList.forEach(item => {
    if (item.reason_category) {
      cats.add(item.reason_category)
    }
  })
  return [...cats].sort()
})

const effectiveOrder = computed(() => sortDirection.value || (
  ['yesterday_open_change_pct', 'today_open_change_pct', 'seal_amount', 'continuous_days'].includes(sortBy.value) ? 'desc' : 'asc'
))

const tableData = computed(() => {
  // Realtime snapshots cover the whole market; retain both selected board scopes.
  const list = limitUpStore.realtimeList.filter(item => {
    if (filters.onlyOneWord && !item.is_one_word) return false
    const days = getTodayBoardCount(item)
    return matchesBoardFilter(days, boardFilter.value)
      && matchesBoardFilter(item.yesterday_continuous_days, yesterdayBoardFilter.value)
  })
  switch (sortBy.value) {
    case 'time':
    case 'reseal_time':
    case 'seal_amount':
    case 'continuous_days':
      return sortByLimitUpField(list, sortBy.value, effectiveOrder.value)
    case 'yesterday_final_seal_time':
      return sortByYesterdayFinalSealTime(list, effectiveOrder.value)
    case 'yesterday_open_change_pct':
    case 'today_open_change_pct':
      return sortByOpeningChangePct(list, sortBy.value, effectiveOrder.value)
  }
})

const boardFilter = computed(() => parseBoardScope(filters.boardScope))
const yesterdayBoardFilter = computed(() => parseBoardScope(filters.yesterdayBoardScope))

function parseBoardScope(value: BoardScope) {
  const scope = value || ''
  if (scope === 'first') {
    return { continuousDays: undefined, continuousDaysExact: 1 }
  }
  if (scope.startsWith('exact-')) {
    const days = Number(scope.replace('exact-', ''))
    return {
      continuousDays: undefined,
      continuousDaysExact: Number.isFinite(days) ? days : undefined
    }
  }
  if (scope.startsWith('min-')) {
    const days = Number(scope.replace('min-', ''))
    return {
      continuousDays: Number.isFinite(days) ? days : undefined,
      continuousDaysExact: undefined
    }
  }
  return { continuousDays: undefined, continuousDaysExact: undefined }
}

function matchesBoardFilter(days: number | null | undefined, filter: ReturnType<typeof parseBoardScope>) {
  if (filter.continuousDaysExact !== undefined) return days === filter.continuousDaysExact
  return filter.continuousDays === undefined
    || (days != null && Number.isFinite(days) && days >= filter.continuousDays)
}

const normalizedPriceRange = computed(() => ({
  min: parsePriceInput(filters.minPrice),
  max: parsePriceInput(filters.maxPrice)
}))

const hasInvalidPriceRange = computed(() => {
  const { min, max } = normalizedPriceRange.value
  return min !== undefined && max !== undefined && min > max
})

const apiSort = computed(() => ({
  sortBy: sortBy.value === 'reseal_time' ? 'time' : sortBy.value,
  sortOrder: effectiveOrder.value
}))

function parsePriceInput(value: string): number | undefined {
  const text = String(value ?? '').trim()
  if (!text) return undefined
  const parsed = Number(text)
  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined
}

function validatePriceRange(silent: boolean): boolean {
  if (!hasInvalidPriceRange.value) return true
  if (!silent) {
    ElMessage.warning('价格区间最低价不能大于最高价')
  }
  return false
}

function cancelPriceQuery() {
  if (priceQueryTimer !== null) {
    window.clearTimeout(priceQueryTimer)
    priceQueryTimer = null
  }
}

async function fetchData(options: FetchOptions = {}): Promise<boolean> {
  cancelPriceQuery()
  if (disposed || !calendarReady.value) return false
  const tradeDate = normalizeTradingDate(selectedDate.value)
  if (!tradeDate) return false
  selectedDate.value = tradeDate
  updateRealtimeMode()
  const { showLoading = limitUpStore.realtimeList.length === 0, silent = false } = options
  const params = {
    trade_date: selectedDate.value,
    continuous_days: boardFilter.value.continuousDays,
    continuous_days_exact: boardFilter.value.continuousDaysExact,
    yesterday_continuous_days: yesterdayBoardFilter.value.continuousDays,
    yesterday_continuous_days_exact: yesterdayBoardFilter.value.continuousDaysExact,
    reason_category: filters.reasonCategory || undefined,
    status: filters.status || undefined,
    min_price: normalizedPriceRange.value.min,
    max_price: normalizedPriceRange.value.max,
    sort_by: apiSort.value.sortBy,
    sort_order: apiSort.value.sortOrder
  }
  const key = JSON.stringify(params)
  if (activeRequest?.key === key && activeRequest.sequence === requestSequence) return activeRequest.promise
  const sequence = ++requestSequence
  if (!validatePriceRange(silent)) {
    loading.value = false
    return false
  }
  loading.value = showLoading
  const promise = Promise.resolve().then(async () => {
    if (disposed || sequence !== requestSequence) return false
    try {
      const response = await getRealtimeLimitUp(params)
      if (disposed || sequence !== requestSequence) return false
      limitUpStore.setSnapshot(response.trade_date, response.data || [])
      if (response.is_fallback && !silent) {
        ElMessage.warning(`未找到 ${params.trade_date} 数据，已显示 ${response.trade_date}`)
      }
      return true
    } catch (e) {
      if (disposed || sequence !== requestSequence) return false
      console.error('Fetch error:', e)
      if (!silent) ElMessage.error('获取数据失败')
      return false
    } finally {
      if (sequence === requestSequence) loading.value = false
      if (activeRequest?.sequence === sequence) activeRequest = null
    }
  })
  activeRequest = { key, sequence, promise }
  return promise
}

function applyFilters() {
  resetTableScroll()
  return fetchData({ showLoading: true })
}

function applyPriceRange(range: PriceRange) {
  filters.minPrice = String(range.min)
  filters.maxPrice = String(range.max)
  filters.activePriceRange = range.label
  return applyFilters()
}

function handleCustomPriceChange() {
  filters.activePriceRange = ''
  cancelPriceQuery()
  requestSequence += 1
  loading.value = false
  resetTableScroll()
  priceQueryTimer = window.setTimeout(() => {
    priceQueryTimer = null
    fetchData({ showLoading: true })
  }, 300)
}

function updateRealtimeMode() {
  limitUpStore.setAcceptRealtimeUpdates(calendarReady.value && isSelectedToday.value && !filters.yesterdayBoardScope)
  const interval = filters.yesterdayBoardScope ? COHORT_REFRESH_INTERVAL : RESYNC_INTERVAL
  if (refreshTimer != null && refreshInterval === interval) return
  if (refreshTimer != null) window.clearInterval(refreshTimer)
  refreshInterval = interval
  refreshTimer = window.setInterval(refreshVisibleData, interval)
}

function handleDateChange() {
  updateRealtimeMode()
  return applyFilters()
}

async function loadNavigationDates(preferredDate?: string) {
  if (disposed) return
  const sequence = ++calendarSequence
  datesLoading.value = true
  try {
    const response = await getLimitUpDates()
    if (disposed || sequence !== calendarSequence) return
    setTradingCalendar(response.calendar_dates, response.today)
    calendarError.value = !calendarReady.value
    navigationDates.value = [...new Set(response.dates)].filter(isTradingDate).sort()
    const target = normalizeTradingDate(preferredDate ?? selectedDate.value)
    if (target) selectedDate.value = target
    await handleDateChange()
  } catch (error) {
    if (!disposed && sequence === calendarSequence) {
      calendarError.value = true
      ElMessage.warning('交易日历加载失败，请点击重试交易日历')
    }
  } finally {
    if (!disposed && sequence === calendarSequence) datesLoading.value = false
  }
}

function moveDate(direction: -1 | 1) {
  if (datesLoading.value || loading.value) return
  const target = direction < 0 ? previousDate.value : nextDate.value
  if (!target) return
  selectedDate.value = target
  return handleDateChange()
}

function setSortOrder(order: 'asc' | 'desc') {
  if (sortDirection.value === order) return
  const changed = effectiveOrder.value !== order
  sortDirection.value = order
  if (changed) return applyFilters()
}

function resetFilters() {
  filters.boardScope = ''
  filters.yesterdayBoardScope = ''
  filters.reasonCategory = ''
  filters.status = ''
  filters.minPrice = ''
  filters.maxPrice = ''
  filters.activePriceRange = ''
  filters.onlyOneWord = false
  return applyFilters()
}

function toggleOnlyOneWord() {
  filters.onlyOneWord = !filters.onlyOneWord
}

function selectSectorFromPopover(sectorName: string) {
  filters.reasonCategory = filters.reasonCategory === sectorName ? '' : sectorName
  applyFilters()
}

const kpiStats = computed(() => {
  const all = limitUpStore.realtimeList
  const sealed = all.filter(item => getLimitUpStatus(item) !== '炸板')
  const opened = all.filter(item => getLimitUpStatus(item) === '炸板')
  const total = all.length
  const sealRate = total > 0 ? (sealed.length / total) * 100 : 0
  const continuous = sealed.filter(item => (item.continuous_limit_up_days || 0) >= 2)
  const maxBoard = sealed.reduce((max, item) => Math.max(max, getTodayBoardCount(item) || 0), 0)
  const firstBoardCount = sealed.filter(item => (getTodayBoardCount(item) || 0) === 1).length
  const oneWordCount = sealed.filter(item => Boolean(item.is_one_word)).length
  const oneWordContinuousCount = continuous.filter(item => Boolean(item.is_one_word)).length
  const totalSealWan = sealed.reduce((sum, item) => sum + (item.seal_amount || 0), 0)

  return {
    total,
    sealedCount: sealed.length,
    openedCount: opened.length,
    sealRate,
    sealRateText: total > 0 ? `${sealRate.toFixed(1)}%` : '—',
    continuousCount: continuous.length,
    maxBoard,
    firstBoardCount,
    oneWordCount,
    oneWordContinuousCount,
    totalSealYi: (totalSealWan / 10000).toFixed(2)
  }
})

const sealRateClass = computed(() => {
  const r = kpiStats.value.sealRate
  if (r >= 70) return 'is-up'
  if (r >= 50) return 'is-warn'
  return 'is-down'
})

const ladderGroups = computed(() => {
  const map = new Map<number, LimitUpRealtime[]>()
  limitUpStore.realtimeList.forEach(item => {
    if (getLimitUpStatus(item) === '炸板') return
    const boards = item.continuous_limit_up_days || 0
    if (boards < 2) return
    const arr = map.get(boards) || []
    arr.push(item)
    map.set(boards, arr)
  })
  return [...map.entries()]
    .sort((a, b) => b[0] - a[0])
    .map(([boards, items]) => ({
      boards,
      items: items.slice().sort((a, b) => (b.seal_amount || 0) - (a.seal_amount || 0))
    }))
})

const sectorDistribution = computed(() => {
  const counts = new Map<string, number>()
  limitUpStore.realtimeList.forEach(item => {
    if (getLimitUpStatus(item) === '炸板') return
    const cat = (item.reason_category || '').trim() || '其他'
    counts.set(cat, (counts.get(cat) || 0) + 1)
  })
  const sorted = [...counts.entries()].sort((a, b) => b[1] - a[1])
  const maxCnt = sorted[0]?.[1] || 1
  return sorted.map(([name, count]) => ({
    name,
    count,
    pct: Math.max(12, Math.round((count / maxCnt) * 100))
  }))
})

const topSectorSummary = computed(() => {
  const top = sectorDistribution.value.slice(0, 2)
  if (top.length === 0) return '—'
  return top.map(s => `${s.name} ${s.count}家`).join(' · ')
})

function formatSealInYi(wan: number | undefined | null): string {
  if (!wan || wan <= 0) return '—'
  if (wan >= 10000) return `${(wan / 10000).toFixed(2)}亿`
  return `${wan.toFixed(0)}万`
}

function formatSealFloatRatio(row: LimitUpRealtime): string {
  if (!row.seal_amount || !row.tradable_market_value || row.tradable_market_value <= 0) return ''
  const pct = (row.seal_amount / row.tradable_market_value) * 100
  if (!Number.isFinite(pct) || pct <= 0) return ''
  return `${pct.toFixed(2)}%`
}

function isResealedLater(row: LimitUpRealtime): boolean {
  const first = monitorSealTime(row)
  const final = monitorSealTime(row, true)
  return Boolean(first && final && first !== final)
}

function breadthBarPct(count: number): number {
  const maxVal = Math.max(...(marketBreadth.value?.buckets.map(b => b.count) || [1]), 1)
  return count > 0 ? Math.max(6, Math.round((count / maxVal) * 100)) : 0
}

function hotBadge(code: string): { label: string; type: 'danger' | 'warning' } | null {
  const info = hotRankMap.value[code]
  if (!info) return null
  if (info.board_count >= 3) return { label: `${info.board_count}榜`, type: 'danger' }
  if (info.rank <= 30) return { label: `热#${info.rank}`, type: 'warning' }
  return null
}

function lhbBadge(code: string): { label: string; type: 'danger' | 'success' | 'primary'; tooltip: string } | null {
  const info = hithinkSignals.value?.lhb_map?.[code]
  if (!info) return null
  const netWan = Math.round((info.net_value || 0) / 10000)
  const orgWan = Math.round((info.org_net_value || 0) / 10000)
  const tooltip = `龙虎榜(${hithinkSignals.value?.trade_date || '最近'}) 净买 ${netWan}万 | 机构 ${orgWan}万${info.reason ? ' · ' + info.reason : ''}`
  if (info.org_net_value > 0) return { label: '机构', type: 'danger', tooltip }
  if (info.hot_money_net_value > 0) return { label: '游资', type: 'primary', tooltip }
  return { label: '榜', type: info.net_value >= 0 ? 'primary' : 'success', tooltip }
}

function auctionBadge(code: string): { label: string; tooltip: string } | null {
  const info = hithinkSignals.value?.auction_map?.[code]
  if (!info) return null
  const pct = info.bid_change_ratio != null ? `${(info.bid_change_ratio * 100).toFixed(1)}%` : ''
  const label = (info.warn_name || '竞价').slice(0, 4)
  return {
    label,
    tooltip: `同花顺竞价异动：${info.warn_name}${pct ? ` (${pct})` : ''}`
  }
}

async function toggleStar(code: string, name: string) {
  try {
    const added = await watchlistStore.toggle(code, name, 'limit-up')
    ElMessage.success(added ? `已收藏 ${name}` : `已取消收藏 ${name}`)
  } catch {
    ElMessage.error('更新自选失败')
  }
}

async function loadSupplementalSignals() {
  void watchlistStore.ensureLoaded()
  getHotRankSummary(false)
    .then(res => {
      const next: Record<string, { rank: number; board_count: number }> = {}
      ;(res.stocks || []).forEach(s => {
        next[s.code] = { rank: s.rank, board_count: s.board_count }
      })
      hotRankMap.value = next
    })
    .catch(() => {})
  getMarketBreadth()
    .then(res => {
      marketBreadth.value = res
    })
    .catch(() => {})
  getHiThinkSignalsMap()
    .then(res => {
      if (res.configured) hithinkSignals.value = res
    })
    .catch(() => {})
}

async function refreshData() {
  try {
    refreshing.value = true
    if (await fetchData({ showLoading: false, silent: false })) {
      resetTableScroll()
      ElMessage.success('数据已刷新')
    }
  } catch (e: any) {
    console.error('Refresh error:', e)
    ElMessage.error('刷新失败')
  } finally {
    refreshing.value = false
  }
}

function setSortBy(type: MonitorSort) {
  if (sortBy.value === type) return
  sortBy.value = type
  return applyFilters()
}

function resetTableScroll() {
  nextTick(() => {
    tableRef.value?.setScrollTop?.(0)
  })
}

function handleRowClick(row: LimitUpRealtime) {
  router.push(`/stock/${row.stock_code}`)
}

function formatTurnoverRate(rate: number | undefined | null): string {
  if (rate == null || rate === 0) return '-'
  return rate.toFixed(2) + '%'
}

function formatAmountInYi(value: number | undefined | null): string {
  if (value == null || value === 0) return '-'
  return (value / 10000).toFixed(2)
}

function formatTradableMarketValue(value: number | undefined | null): string {
  if (value == null || value === 0) return '-'
  return (value / 10000).toFixed(2)
}

function exportData() {
  const csv = buildLimitUpCsv(tableData.value)
  const blob = new Blob(['\ufeff' + csv], { type: 'text/csv;charset=utf-8' })
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = `涨停列表_${displayTradeDate.value || selectedDate.value}.csv`
  a.click()
  URL.revokeObjectURL(url)
}

function refreshVisibleData() {
  if (disposed || document.visibilityState !== 'visible') return
  const today = getChinaDateString()
  if (today !== todayDate.value) {
    const wasViewingLatest = selectedDate.value === (normalizeTradingDate(todayDate.value) || todayDate.value)
    todayDate.value = today
    updateRealtimeMode()
    void loadNavigationDates(wasViewingLatest ? today : undefined)
    return
  }
  if (!isSelectedToday.value || (filters.yesterdayBoardScope && activeRequest)) return
  void fetchData({ showLoading: false, silent: true })
}

onMounted(() => {
  loadNavigationDates()
  updateRealtimeMode()
  void loadSupplementalSignals()
})


onUnmounted(() => {
  disposed = true
  requestSequence += 1
  cancelPriceQuery()
  limitUpStore.setAcceptRealtimeUpdates(true)
  if (refreshTimer) {
    clearInterval(refreshTimer)
    refreshTimer = null
  }
})
</script>

<style lang="scss" scoped>
.limit-up-list {
  .filter-bar {
    margin-bottom: 16px;
    
    .filter-form {
      display: flex;
      flex-wrap: wrap;
      align-items: flex-start;
      gap: 12px 14px;
    }

    .date-navigation {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 6px;

      :deep(.el-button) {
        width: 32px;
        flex: 0 0 32px;
        margin-left: 0;
        padding: 8px;
      }

      :deep(.calendar-retry) {
        width: auto;
        flex: none;
      }
    }

    :deep(.el-form-item) {
      margin-bottom: 0;
      margin-right: 0;
    }

    :deep(.el-form-item__label) {
      padding-right: 8px;
      color: #606266;
    }

    .price-filter {
      flex: 1 1 480px;
      min-width: 420px;

      :deep(.el-form-item__content) {
        align-items: flex-start;
        width: 100%;
      }
    }

    .price-filter__content {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
      width: 100%;
    }

    .price-presets {
      display: grid;
      grid-template-columns: repeat(4, minmax(62px, 1fr));
      gap: 6px;
      flex: 1 1 280px;

      :deep(.el-button) {
        margin-left: 0;
        padding: 5px 0;
      }
    }

    .price-inputs {
      display: flex;
      align-items: center;
      gap: 4px;
      flex: 0 0 160px;
    }

    .price-input {
      width: 68px;

      :deep(.el-input__inner) {
        text-align: right;
      }
    }

    .price-separator {
      color: #909399;
      line-height: 24px;
    }

    .filter-break {
      flex: 1 0 100%;
      height: 0;
    }

    .filter-actions {
      margin-left: auto;

      :deep(.el-form-item__content) {
        display: flex;
        gap: 8px;
        flex-wrap: nowrap;
      }

      :deep(.el-button) {
        margin-left: 0;
      }
    }

    .filter-date-tag,
    .filter-sort {
      align-self: center;
    }
  }

  .data-table {
    .auction-change.up {
      color: #ef232a;
    }

    .auction-change.down {
      color: #14a058;
    }

    :deep(.el-table) {
      cursor: pointer;
      
      .el-table__row:hover {
        background-color: #fafafa;
      }
    }

    :deep(.one-word-tag) {
      margin-left: 4px;
    }
  }
}

@media (max-width: 767px) {
  .limit-up-list {
    .filter-bar {
      margin-bottom: 10px;
      padding: 12px;
      overflow: hidden;

      .filter-form {
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 8px;
        min-width: 0;
        width: 100%;
      }

      :deep(.el-form-item) {
        margin: 0;
      }

      :deep(.el-form-item__label) {
        display: none;
      }

      .board-filter {
        flex-direction: column;
        align-items: stretch;
        min-width: 0;
      }

      .board-filter :deep(.el-form-item__label) {
        display: flex;
        justify-content: flex-start;
        height: auto;
        padding: 0 0 2px;
        font-size: 12px;
        line-height: 18px;
      }

      :deep(.el-form-item__content),
      :deep(.el-date-editor),
      :deep(.el-select) {
        margin-left: 0 !important;
        max-width: 100%;
        min-width: 0 !important;
        width: 100% !important;
      }

      :deep(.el-button-group) {
        display: grid;
        grid-template-columns: repeat(4, minmax(0, 1fr));
        width: 100%;
      }

      .filter-sort-direction :deep(.el-button-group) {
        grid-template-columns: repeat(2, minmax(0, 1fr));
      }

      .filter-sort :deep(.el-form-item__content) {
        display: block;
        width: 100%;
      }

      .filter-sort :deep(.el-button) {
        padding: 8px 4px;
      }

      .filter-sort :deep(.el-button-group::before),
      .filter-sort :deep(.el-button-group::after) {
        display: none;
        content: none;
      }

      :deep(.el-button) {
        min-width: 0;
        padding: 8px 10px;
        width: 100%;
      }

      .filter-actions,
      .filter-sort,
      .filter-date-tag,
      .date-filter,
      .price-filter {
        grid-column: 1 / -1;
        min-width: 0;
      }

      .date-navigation {
        width: 100%;

        :deep(.el-date-editor) {
          flex: 1;
        }

        :deep(.el-button) {
          width: 36px;
          flex-basis: 36px;
        }
      }

      .filter-break {
        display: none;
      }

      :deep(.filter-actions .el-form-item__content) {
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        gap: 6px;
      }

      .price-filter__content {
        display: grid;
        grid-template-columns: minmax(0, 1fr);
        width: 100%;
        align-items: stretch;
        gap: 8px;
      }

      .price-presets {
        display: grid;
        grid-template-columns: repeat(2, minmax(0, 1fr));
        flex: none;
        min-width: 0;
        width: 100%;
        gap: 6px;

        :deep(.el-button) {
          padding: 6px 0;
        }
      }

      .price-inputs {
        display: grid;
        grid-template-columns: minmax(0, 1fr) auto minmax(0, 1fr);
        width: 100%;
        flex: none;
      }

      .price-input {
        flex: 1;
        width: auto;
      }
    }

    .data-table {
      display: none;
    }

    .monitor-kpi-strip {
      grid-template-columns: repeat(2, minmax(0, 1fr));
    }
  }
}

.monitor-kpi-strip {
  display: grid;
  grid-template-columns: repeat(7, minmax(0, 1fr));
  gap: 10px;
  margin-bottom: 12px;

  .kpi-tile {
    background: #fff;
    border-radius: 8px;
    padding: 10px 12px;
    border: 1px solid #edf0f5;
    transition: border-color 0.16s ease, box-shadow 0.16s ease;

    &.is-interactive {
      cursor: pointer;

      &:hover {
        border-color: #93c5fd;
        box-shadow: 0 2px 8px rgba(22, 119, 255, 0.08);
      }
    }

    &.is-active {
      border-color: #ef4444;
      background: #fff5f5;
    }

    .kpi-tile-label {
      font-size: 12px;
      color: #6b7280;
      margin-bottom: 4px;
    }

    .kpi-tile-value {
      font-size: 18px;
      font-weight: 700;
      color: #111827;
      line-height: 1.25;

      &.kpi-sector-top {
        font-size: 13.5px;
        white-space: nowrap;
        overflow: hidden;
        text-overflow: ellipsis;
      }

      .kpi-sep {
        color: #9ca3af;
        font-weight: 400;
        font-size: 14px;
      }
    }

    .kpi-tile-sub {
      margin-top: 3px;
      font-size: 11px;
      color: #9ca3af;
    }
  }
}

.name-badge-cell {
  display: inline-flex;
  align-items: center;
  gap: 4px;

  .star-btn {
    font-size: 14px;
    color: #cbd5e1;
    cursor: pointer;

    &.starred,
    &:hover {
      color: #f59e0b;
    }
  }

  .break-mini-tag {
    padding: 0 4px;
    height: 18px;
    line-height: 16px;
    font-size: 11px;
  }
}

.resealed-highlight {
  color: #d97706;
  font-weight: 600;
}

.seal-amount-cell {
  line-height: 1.25;

  .seal-float-ratio {
    font-size: 11px;
    color: #6b7280;
  }
}

.popover-panel {
  .popover-title {
    font-size: 13px;
    font-weight: 600;
    color: #111827;
    margin-bottom: 8px;
  }

  .popover-empty {
    font-size: 12px;
    color: #9ca3af;
    padding: 8px 0;
  }

  .ladder-list {
    max-height: 260px;
    overflow-y: auto;
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .ladder-group {
    .ladder-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 4px;

      .ladder-cnt {
        font-size: 11px;
        color: #6b7280;
      }
    }

    .ladder-items {
      display: flex;
      flex-direction: column;
      gap: 3px;
    }

    .ladder-stock {
      display: flex;
      align-items: center;
      justify-content: space-between;
      padding: 4px 6px;
      border-radius: 4px;
      font-size: 12px;
      cursor: pointer;

      &:hover {
        background: #f3f4f6;
      }

      .ladder-name {
        font-weight: 600;
        color: #1f2937;
        display: inline-flex;
        align-items: center;
        gap: 4px;
      }

      .ladder-meta {
        color: #6b7280;
        font-variant-numeric: tabular-nums;
      }
    }
  }

  .popover-footer {
    margin-top: 8px;
    padding-top: 6px;
    border-top: 1px solid #f0f2f5;
    font-size: 11px;
    color: #6b7280;
  }

  .sector-bars {
    display: flex;
    flex-direction: column;
    gap: 6px;
    max-height: 240px;
    overflow-y: auto;
  }

  .sector-bar-row {
    display: grid;
    grid-template-columns: 92px minmax(0, 1fr) 26px;
    align-items: center;
    gap: 8px;
    font-size: 12px;
    cursor: pointer;
    padding: 2px 4px;
    border-radius: 4px;

    &:hover {
      background: #f3f4f6;
    }

    .sector-bar-name {
      color: #1f2937;
      white-space: nowrap;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .sector-bar-track {
      height: 7px;
      border-radius: 4px;
      background: #f1f5f9;
      overflow: hidden;
    }

    .sector-bar-fill {
      height: 100%;
      border-radius: 4px;
      background: linear-gradient(90deg, #60a5fa, #ef4444);

      &.tone-up {
        background: #ef4444;
      }

      &.tone-flat {
        background: #9ca3af;
      }

      &.tone-down {
        background: #10b981;
      }
    }

    .sector-bar-cnt {
      text-align: right;
      font-weight: 600;
      color: #374151;
    }
  }

  .sector-pills-more {
    margin-top: 8px;
    padding-top: 6px;
    border-top: 1px solid #f0f2f5;
    display: flex;
    flex-wrap: wrap;
    gap: 4px;

    .sector-pill-click {
      cursor: pointer;
    }
  }
}

.is-up {
  color: #ef4444;
}

.is-down {
  color: #10b981;
}

.is-warn {
  color: #d97706;
}

@media (max-width: 1200px) {
  .monitor-kpi-strip {
    grid-template-columns: repeat(3, minmax(0, 1fr));
  }
}
</style>
