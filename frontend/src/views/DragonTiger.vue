<template>
  <div class="dragon-tiger-page">
    <!-- 顶部栏 -->
    <div class="toolbar">
      <div class="toolbar-left">
        <h3>龙虎榜</h3>
        <el-tag size="small" type="primary" effect="plain">同花顺官方 + 席位金额融合</el-tag>
        <el-tag v-if="activeTradeDate" size="small" type="info" effect="plain">
          交易日 {{ activeTradeDate }}
        </el-tag>
        <el-tooltip
          v-if="telemetry"
          :content="`今日实调 ${telemetry.api_calls_today} 次 · 内存命中 ${telemetry.cache_hits_today} · 数据库归档命中 ${telemetry.db_hits_today}`"
          placement="bottom"
        >
          <el-tag size="small" type="success" effect="plain">
            缓存命中 {{ telemetry.cache_hit_rate }}% · 调用 {{ telemetry.api_calls_today }}
          </el-tag>
        </el-tooltip>
      </div>
      <div class="toolbar-right">
        <el-switch
          v-model="excludeSt"
          size="small"
          active-text="去ST"
          @change="handleExcludeStChange"
        />
        <el-date-picker
          v-model="selectedDate"
          type="date"
          size="small"
          value-format="YYYY-MM-DD"
          format="YYYY-MM-DD"
          placeholder="默认最新交易日"
          clearable
          class="date-input"
          @change="handleDateChange"
        />
        <el-input
          v-model="keyword"
          size="small"
          clearable
          placeholder="搜索代码 / 名称 / 游资 / 原因"
          :prefix-icon="Search"
          class="search-input"
        />
        <el-button size="small" type="warning" plain @click="router.push('/auction-monitor')">
          集合竞价异动 →
        </el-button>
        <el-button size="small" :loading="archiving" @click="handleArchiveSync">
          归档入库
        </el-button>
        <el-button size="small" type="primary" :icon="Refresh" :loading="loading" @click="refreshActive(true)">
          刷新
        </el-button>
      </div>
    </div>

    <!-- 当日龙虎榜资金汇总 + 官方涨停晋级统计 -->
    <div class="kpi-strip">
      <div v-if="lhbSummary.count > 0" class="stat-pill stat-pill--strong">
        <span class="stat-label">龙虎榜总买</span>
        <strong class="is-up">{{ formatYuan(lhbSummary.totalBuy) }}</strong>
        <span class="stat-sub">共 {{ lhbSummary.count }} 条</span>
      </div>
      <div v-if="lhbSummary.count > 0" class="stat-pill stat-pill--strong">
        <span class="stat-label">龙虎榜总卖</span>
        <strong class="is-down">{{ formatYuan(lhbSummary.totalSell) }}</strong>
      </div>
      <div v-if="lhbSummary.count > 0" class="stat-pill stat-pill--strong">
        <span class="stat-label">龙虎榜总净买</span>
        <strong :class="numClass(lhbSummary.totalNet)">{{ formatYuan(lhbSummary.totalNet) }}</strong>
      </div>
      <div v-if="lhbSummary.count > 0" class="stat-pill">
        <span class="stat-label">机构净买合计</span>
        <strong :class="numClass(lhbSummary.orgNet)">{{ formatYuan(lhbSummary.orgNet) }}</strong>
      </div>
      <div v-if="lhbSummary.count > 0" class="stat-pill">
        <span class="stat-label">游资净买合计</span>
        <strong :class="numClass(lhbSummary.hotMoneyNet)">{{ formatYuan(lhbSummary.hotMoneyNet) }}</strong>
      </div>
      <template v-if="limitStats">
        <div class="stat-pill">
          <span class="stat-label">官方封板率</span>
          <strong :class="sealRateClass(limitStats.seal_rate)">
            {{ formatRatioPct(limitStats.seal_rate) }}
          </strong>
          <span class="stat-sub">
            封 {{ limitStats.limit_up_stock_count }} / 炸 {{ limitStats.open_stock_count }}
          </span>
        </div>
        <div
          v-for="b in limitStats.page_boards"
          :key="b.board_level"
          class="stat-pill"
        >
          <span class="stat-label">{{ boardLevelLabel(b.board_level) }}</span>
          <strong>{{ b.stock_count }}家</strong>
          <span v-if="b.promotion_rate != null" class="stat-sub">
            晋级 {{ formatRatioPct(b.promotion_rate) }}
          </span>
        </div>
      </template>
    </div>

    <!-- 主内容卡片 -->
    <div class="main-card" v-loading="loading">
      <el-tabs v-model="activeTab" @tab-change="handleTabChange">
        <el-tab-pane :label="`全部龙虎榜 (${visibleAllItems.length})`" name="all" />
        <el-tab-pane :label="`题材资金排行 (${themeFlowRows.length})`" name="themes" />
        <el-tab-pane :label="`机构榜 (${visibleOrgItems.length})`" name="org" />
        <el-tab-pane :label="`知名游资榜 (${filteredHotMoneyGroups.length})`" name="hot_money" />
      </el-tabs>

      <!-- 全部榜 / 机构榜 -->
      <template v-if="activeTab === 'all' || activeTab === 'org'">
        <div class="quick-filter-bar">
          <el-button
            v-for="pill in quickFilterOptions"
            :key="pill.key"
            size="small"
            :type="quickFilter === pill.key ? 'primary' : 'default'"
            :plain="quickFilter !== pill.key"
            @click="quickFilter = pill.key"
          >
            {{ pill.label }}
          </el-button>
          <span class="filter-count">当前显示 {{ filteredStockItems.length }} 条（点击行或「席位明细」查看买卖前五金额）</span>
        </div>

        <el-table
          :data="filteredStockItems"
          stripe
          size="small"
          class="dt-table"
          @row-click="openSeatDrawer"
        >
          <el-table-column label="代码 / 名称" min-width="228" fixed>
            <template #default="{ row }">
              <div class="stock-cell">
                <el-icon
                  class="star-btn"
                  :class="{ starred: watchlistStore.has(row.ticker) }"
                  @click.stop="toggleStar(row.ticker, row.name)"
                >
                  <StarFilled v-if="watchlistStore.has(row.ticker)" />
                  <Star v-else />
                </el-icon>
                <div class="stock-cell-main">
                  <div class="stock-title-row">
                    <span class="stock-name">{{ row.name }}</span>
                    <a class="code-link" @click.stop="goStock(row.ticker)">{{ row.ticker }}</a>
                    <el-tag
                      v-if="row.range_days === 3"
                      size="small"
                      type="warning"
                      effect="plain"
                      class="mini-tag"
                    >
                      3日
                    </el-tag>
                  </div>
                  <div v-if="row.chip_hints && row.chip_hints.length" class="stock-tags-row">
                    <el-tag
                      v-for="hint in row.chip_hints"
                      :key="hint"
                      size="small"
                      :type="hint.includes('共振') ? 'danger' : 'warning'"
                      effect="light"
                      class="mini-tag"
                    >
                      {{ hint }}
                    </el-tag>
                  </div>
                </div>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="change" label="涨跌幅" width="84" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.change)">{{ formatSignedRatioPct(row.change) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="buy_value" label="买入额" width="96" align="right" sortable>
            <template #default="{ row }">
              <span class="is-up">{{ formatYuan(row.buy_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="sell_value" label="卖出额" width="96" align="right" sortable>
            <template #default="{ row }">
              <span class="is-down">{{ formatYuan(row.sell_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="net_value" label="龙虎榜净买" width="102" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.net_value)">{{ formatYuan(row.net_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="net_rate" label="净买占比" width="88" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.net_rate)">{{ formatSignedRatioPct(row.net_rate) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="org_net_value" label="机构净买" width="100" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.org_net_value)">{{ formatYuan(row.org_net_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column label="机构买/卖" width="78" align="center">
            <template #default="{ row }">
              <span v-if="row.org_buy_num || row.org_sell_num">
                <span class="is-up">{{ row.org_buy_num || 0 }}</span>
                <span class="muted">/</span>
                <span class="is-down">{{ row.org_sell_num || 0 }}</span>
              </span>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>

          <el-table-column prop="hot_money_net_value" label="游资净买" width="100" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.hot_money_net_value)">{{ formatYuan(row.hot_money_net_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="hot_rank" label="人气" width="70" align="right" sortable>
            <template #default="{ row }">
              <el-tag v-if="row.hot_rank && row.hot_rank <= 50" size="small" type="danger" effect="light">
                #{{ row.hot_rank }}
              </el-tag>
              <span v-else-if="row.hot_rank" class="muted">#{{ row.hot_rank }}</span>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>

          <el-table-column label="上榜原因 / 概念" min-width="200" show-overflow-tooltip>
            <template #default="{ row }">
              <span>{{ row.limit_reason || formatConcepts(row.concept_list) || '—' }}</span>
            </template>
          </el-table-column>

          <el-table-column label="操作" width="84" align="center" fixed="right">
            <template #default="{ row }">
              <el-button size="small" type="primary" link @click.stop="openSeatDrawer(row)">
                席位明细
              </el-button>
            </template>
          </el-table-column>
        </el-table>
      </template>

      <!-- 题材资金排行 Tab -->
      <template v-else-if="activeTab === 'themes'">
        <div class="theme-flow-wrap">
          <div v-if="themeFlowRows.length > 0" ref="themeChartRef" class="theme-chart-box"></div>
          <el-table :data="themeFlowRows" stripe size="small" class="dt-table">
            <el-table-column label="题材 / 概念" min-width="155">
              <template #default="{ row }">
                <a class="code-link theme-name-link" @click="filterByTheme(row.name)">{{ row.name }}</a>
              </template>
            </el-table-column>
            <el-table-column prop="stock_count" label="上榜家数" width="88" align="right" sortable />
            <el-table-column prop="net_value_sum" label="龙虎榜净买" width="110" align="right" sortable>
              <template #default="{ row }">
                <span :class="numClass(row.net_value_sum)">{{ formatYuan(row.net_value_sum) }}</span>
              </template>
            </el-table-column>
            <el-table-column prop="buy_sum" label="总买入" width="102" align="right" sortable>
              <template #default="{ row }">
                <span class="is-up">{{ formatYuan(row.buy_sum) }}</span>
              </template>
            </el-table-column>
            <el-table-column prop="sell_sum" label="总卖出" width="102" align="right" sortable>
              <template #default="{ row }">
                <span class="is-down">{{ formatYuan(row.sell_sum) }}</span>
              </template>
            </el-table-column>
            <el-table-column prop="org_net_sum" label="机构净买" width="102" align="right" sortable>
              <template #default="{ row }">
                <span :class="numClass(row.org_net_sum)">{{ formatYuan(row.org_net_sum) }}</span>
              </template>
            </el-table-column>
            <el-table-column prop="hot_money_net_sum" label="游资净买" width="102" align="right" sortable>
              <template #default="{ row }">
                <span :class="numClass(row.hot_money_net_sum)">{{ formatYuan(row.hot_money_net_sum) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="代表上榜标的（点击看席位）" min-width="240">
              <template #default="{ row }">
                <div class="theme-stocks">
                  <el-tag
                    v-for="st in row.stocks.slice(0, 4)"
                    :key="st.ticker"
                    size="small"
                    :type="(st.net_value || 0) >= 0 ? 'danger' : 'success'"
                    effect="plain"
                    class="theme-stock-pill"
                    @click="openSeatDrawer(st)"
                  >
                    {{ st.name }} {{ formatYuan(st.net_value) }}
                  </el-tag>
                </div>
              </template>
            </el-table-column>
          </el-table>
        </div>
      </template>

      <!-- 知名游资榜 -->
      <template v-else-if="activeTab === 'hot_money'">
        <div class="quick-filter-bar">
          <el-switch v-model="onlyNetBuyHotMoney" active-text="仅看净买入席位" />
          <span class="filter-count">共 {{ filteredHotMoneyGroups.length }} 位知名游资上榜</span>
        </div>
        <el-empty v-if="!loading && filteredHotMoneyGroups.length === 0" description="暂无游资上榜记录" />
        <div v-else class="hot-money-grid">
          <el-card
            v-for="group in filteredHotMoneyGroups"
            :key="group.name"
            shadow="never"
            class="youzi-card"
          >
            <template #header>
              <div class="youzi-header">
                <span class="youzi-name">{{ group.name }}</span>
                <span class="youzi-total" :class="numClass(group.buying)">
                  净买 {{ formatYuan(group.buying) }}
                </span>
              </div>
            </template>
            <div class="youzi-rows">
              <div
                v-for="(st, idx) in group.rows"
                :key="`${group.name}-${st.ticker}-${idx}`"
                class="youzi-stock-block"
              >
                <div class="youzi-stock-row">
                  <div class="youzi-stock-left">
                    <el-icon
                      class="star-btn"
                      :class="{ starred: watchlistStore.has(st.ticker) }"
                      @click.stop="toggleStar(st.ticker, st.name)"
                    >
                      <StarFilled v-if="watchlistStore.has(st.ticker)" />
                      <Star v-else />
                    </el-icon>
                    <a class="code-link" @click="goStock(st.ticker)">{{ st.ticker }}</a>
                    <span class="stock-name">{{ st.name }}</span>
                    <span :class="numClass(st.change)" class="mini-pct">{{ formatSignedRatioPct(st.change) }}</span>
                  </div>
                  <div class="youzi-stock-right">
                    <span :class="numClass(st.hot_money_item_net_value ?? st.net_value)">
                      {{ formatYuan(st.hot_money_item_net_value ?? st.net_value) }}
                    </span>
                    <el-button size="small" type="primary" link @click="openSeatDrawer(st)">席位</el-button>
                  </div>
                </div>
                <div class="youzi-stock-sub">
                  <span>买 <b class="is-up">{{ formatYuan(st.buy_value) }}</b> / 卖 <b class="is-down">{{ formatYuan(st.sell_value) }}</b></span>
                  <span v-if="st.amount">成交 {{ formatYuan(st.amount) }}</span>
                  <span v-if="st.limit_reason" class="youzi-reason">{{ st.limit_reason }}</span>
                </div>
              </div>
            </div>
          </el-card>
        </div>
      </template>

      <!-- 集合竞价机会 -->
      <template v-else-if="activeTab === 'auction'">
        <div class="auction-controls">
          <el-radio-group v-model="auctionMarket" size="small" @change="loadAuction(1)">
            <el-radio-button value="a_share">全市场</el-radio-button>
            <el-radio-button value="sh_sz_main">沪深主板</el-radio-button>
            <el-radio-button value="gem">创业板</el-radio-button>
            <el-radio-button value="star">科创板</el-radio-button>
          </el-radio-group>
          <el-switch
            v-model="auctionExcludeSt"
            active-text="排除ST"
            @change="loadAuction(1)"
          />
          <el-select
            v-model="selectedAuctionWarn"
            size="small"
            clearable
            placeholder="按异动类型筛选"
            style="width: 145px"
          >
            <el-option v-for="w in auctionWarnOptions" :key="w" :label="w" :value="w" />
          </el-select>
          <span class="muted">共 {{ auctionTotal ?? auctionItems.length }} 条竞价机会</span>
        </div>

        <el-table :data="filteredAuctionItems" stripe size="small" class="dt-table">
          <el-table-column label="代码 / 名称" min-width="170">
            <template #default="{ row }">
              <div class="stock-cell">
                <el-icon
                  class="star-btn"
                  :class="{ starred: watchlistStore.has(row.ticker) }"
                  @click.stop="toggleStar(row.ticker, row.name)"
                >
                  <StarFilled v-if="watchlistStore.has(row.ticker)" />
                  <Star v-else />
                </el-icon>
                <a class="code-link" @click="goStock(row.ticker)">{{ row.ticker }}</a>
                <span class="stock-name">{{ row.name }}</span>
              </div>
            </template>
          </el-table-column>

          <el-table-column label="异动类型" width="120">
            <template #default="{ row }">
              <el-tag size="small" type="danger" effect="light">
                {{ row.warn_name || row.warn_type }}
              </el-tag>
            </template>
          </el-table-column>

          <el-table-column label="触发时间" width="90" align="center">
            <template #default="{ row }">{{ formatTsTime(row.warn_timestamp) }}</template>
          </el-table-column>

          <el-table-column prop="bid_price" label="匹配价" width="80" align="right">
            <template #default="{ row }">{{ row.bid_price != null ? row.bid_price.toFixed(2) : '—' }}</template>
          </el-table-column>

          <el-table-column prop="bid_change_ratio" label="竞价涨幅" width="92" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.bid_change_ratio)">{{ formatSignedRatioPct(row.bid_change_ratio) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="bid_amount" label="竞价金额" width="102" align="right" sortable>
            <template #default="{ row }">{{ formatYuan(row.bid_amount) }}</template>
          </el-table-column>

          <el-table-column prop="previous_amount" label="昨日成交额" width="108" align="right" sortable>
            <template #default="{ row }">{{ formatYuan(row.previous_amount) }}</template>
          </el-table-column>

          <el-table-column label="竞昨比" width="86" align="right">
            <template #default="{ row }">
              <span :class="bidPrevRatioNum(row) >= 10 ? 'is-up' : 'muted'">
                {{ formatBidPrevRatio(row) }}
              </span>
            </template>
          </el-table-column>
        </el-table>

        <div class="auction-pager">
          <el-button size="small" :disabled="auctionPage <= 1" @click="loadAuction(auctionPage - 1)">
            上一页
          </el-button>
          <span class="muted">第 {{ auctionPage }} 页</span>
          <el-button size="small" :disabled="!auctionHasNext" @click="loadAuction(auctionPage + 1)">
            下一页
          </el-button>
        </div>
      </template>
    </div>

    <!-- 共享个股机构与买卖席位抽屉 -->
    <DragonTigerSeatDrawer
      v-model="seatDrawerVisible"
      :stock-code="seatStockCode"
      :stock-name="seatStockName"
      :trade-date="activeTradeDate || selectedDate || undefined"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, nextTick, onMounted, onUnmounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Refresh, Search, Star, StarFilled } from '@element-plus/icons-vue'
import dayjs from 'dayjs'
import * as echarts from 'echarts'
import {
  getAuctionOpportunities,
  getDragonTigerList,
  getHiThinkStatus,
  getOfficialLimitUpStats,
  syncHiThinkArchive
} from '@/api/dragon-tiger'
import DragonTigerSeatDrawer from '@/components/DragonTigerSeatDrawer.vue'
import { useWatchlistStore } from '@/stores/watchlist'
import type {
  AuctionOpportunityItem,
  DragonTigerConcept,
  DragonTigerHotMoneyGroup,
  DragonTigerStockItem,
  HiThinkTelemetry,
  OfficialLimitUpStatsData
} from '@/types/dragon-tiger'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const loading = ref(false)
const activeTab = ref<'all' | 'themes' | 'org' | 'hot_money' | 'auction'>('all')
const selectedDate = ref<string>('')
const activeTradeDate = ref<string>('')
const keyword = ref('')
const quickFilter = ref<'all' | 'net_buy' | 'org_buy' | 'hot_buy' | 'resonance' | 'limit_up' | '3day'>('all')
const EXCLUDE_ST_KEY = 'dragon-tiger-exclude-st'
const excludeSt = ref(localStorage.getItem(EXCLUDE_ST_KEY) !== 'false')
const onlyNetBuyHotMoney = ref(false)
const selectedAuctionWarn = ref('')

function isStStock(name?: string | null): boolean {
  const up = String(name || '').toUpperCase()
  return up.includes('ST') || up.includes('退')
}

function handleExcludeStChange() {
  localStorage.setItem(EXCLUDE_ST_KEY, excludeSt.value ? 'true' : 'false')
  if (activeTab.value === 'themes') {
    void nextTick(() => renderThemeChart())
  }
}

const quickFilterOptions = [
  { key: 'all', label: '全部' },
  { key: 'net_buy', label: '龙虎榜净买' },
  { key: 'resonance', label: '机构+游资共振' },
  { key: 'org_buy', label: '机构净买' },
  { key: 'hot_buy', label: '游资净买' },
  { key: 'limit_up', label: '涨停上榜' },
  { key: '3day', label: '3日榜' }
] as const

const limitStats = ref<OfficialLimitUpStatsData | null>(null)
const allItems = ref<DragonTigerStockItem[]>([])
const orgItems = ref<DragonTigerStockItem[]>([])
const hotMoneyGroups = ref<DragonTigerHotMoneyGroup[]>([])

const auctionMarket = ref('a_share')
const auctionExcludeSt = ref(true)
const auctionPage = ref(1)
const auctionTotal = ref<number | null>(null)
const auctionHasNext = ref(false)
const auctionItems = ref<AuctionOpportunityItem[]>([])

const seatDrawerVisible = ref(false)
const seatStockCode = ref('')
const seatStockName = ref('')

const telemetry = ref<HiThinkTelemetry | null>(null)
const archiving = ref(false)

const themeChartRef = ref<HTMLElement>()
let themeChart: echarts.ECharts | null = null

const visibleAllItems = computed(() =>
  excludeSt.value ? allItems.value.filter(item => !isStStock(item.name)) : allItems.value
)

const visibleOrgItems = computed(() =>
  excludeSt.value ? orgItems.value.filter(item => !isStStock(item.name)) : orgItems.value
)

const themeFlowRows = computed(() => {
  const map = new Map<
    string,
    {
      name: string
      stock_count: number
      net_value_sum: number
      buy_sum: number
      sell_sum: number
      org_net_sum: number
      hot_money_net_sum: number
      stocks: DragonTigerStockItem[]
      seen: Set<string>
    }
  >()
  visibleAllItems.value.forEach(item => {
    const concepts = (item.concept_list || []).map(c => c.name).filter(Boolean)
    concepts.forEach(name => {
      let bucket = map.get(name)
      if (!bucket) {
        bucket = {
          name,
          stock_count: 0,
          net_value_sum: 0,
          buy_sum: 0,
          sell_sum: 0,
          org_net_sum: 0,
          hot_money_net_sum: 0,
          stocks: [],
          seen: new Set<string>()
        }
        map.set(name, bucket)
      }
      if (bucket.seen.has(item.ticker)) return
      bucket.seen.add(item.ticker)
      bucket.stock_count += 1
      bucket.net_value_sum += Number(item.net_value || 0)
      bucket.buy_sum += Number(item.buy_value || 0)
      bucket.sell_sum += Number(item.sell_value || 0)
      bucket.org_net_sum += Number(item.org_net_value || 0)
      bucket.hot_money_net_sum += Number(item.hot_money_net_value || 0)
      bucket.stocks.push(item)
    })
  })
  return [...map.values()]
    .map(({ seen: _seen, ...rest }) => ({
      ...rest,
      stocks: rest.stocks.sort((a, b) => Number(b.net_value || 0) - Number(a.net_value || 0))
    }))
    .sort((a, b) => b.net_value_sum - a.net_value_sum)
})

const lhbSummary = computed(() => {
  const source = activeTab.value === 'org' ? visibleOrgItems.value : visibleAllItems.value
  let totalBuy = 0
  let totalSell = 0
  let totalNet = 0
  let orgNet = 0
  let hotMoneyNet = 0
  source.forEach(item => {
    totalBuy += Number(item.buy_value || 0)
    totalSell += Number(item.sell_value || 0)
    totalNet += Number(item.net_value || 0)
    orgNet += Number(item.org_net_value || 0)
    hotMoneyNet += Number(item.hot_money_net_value || 0)
  })
  return { count: source.length, totalBuy, totalSell, totalNet, orgNet, hotMoneyNet }
})

const filteredStockItems = computed(() => {
  const source = activeTab.value === 'org' ? visibleOrgItems.value : visibleAllItems.value
  let list = source.slice()

  if (quickFilter.value === 'net_buy') list = list.filter(s => (s.net_value || 0) > 0)
  else if (quickFilter.value === 'resonance') list = list.filter(s => (s.org_net_value || 0) > 0 && (s.hot_money_net_value || 0) > 0)
  else if (quickFilter.value === 'org_buy') list = list.filter(s => (s.org_net_value || 0) > 0)
  else if (quickFilter.value === 'hot_buy') list = list.filter(s => (s.hot_money_net_value || 0) > 0)
  else if (quickFilter.value === 'limit_up') list = list.filter(s => (s.change || 0) >= 0.095)
  else if (quickFilter.value === '3day') list = list.filter(s => s.range_days === 3)

  const kw = keyword.value.trim().toLowerCase()
  if (!kw) return list
  return list.filter(
    s =>
      (s.ticker || '').toLowerCase().includes(kw) ||
      (s.name || '').toLowerCase().includes(kw) ||
      (s.limit_reason || '').toLowerCase().includes(kw) ||
      (s.concept_list || []).some(c => (c.name || '').toLowerCase().includes(kw))
  )
})

const filteredHotMoneyGroups = computed(() => {
  let list = hotMoneyGroups.value.map(g =>
    excludeSt.value
      ? {
          ...g,
          rows: (g.rows || []).filter(s => !isStStock(s.name))
        }
      : g
  )
  if (excludeSt.value) {
    list = list.filter(g => (g.rows || []).length > 0)
  }
  if (onlyNetBuyHotMoney.value) {
    list = list.filter(g => (g.buying || 0) > 0)
  }
  const kw = keyword.value.trim().toLowerCase()
  if (!kw) return list
  return list.filter(
    g =>
      (g.name || '').toLowerCase().includes(kw) ||
      (g.rows || []).some(
        r => (r.ticker || '').toLowerCase().includes(kw) || (r.name || '').toLowerCase().includes(kw)
      )
  )
})

const auctionWarnOptions = computed(() => {
  const set = new Set<string>()
  auctionItems.value.forEach(item => {
    const label = item.warn_name || item.warn_type
    if (label) set.add(label)
  })
  return [...set]
})

const filteredAuctionItems = computed(() => {
  let list = auctionItems.value.slice()
  if (selectedAuctionWarn.value) {
    list = list.filter(item => (item.warn_name || item.warn_type) === selectedAuctionWarn.value)
  }
  const kw = keyword.value.trim().toLowerCase()
  if (!kw) return list
  return list.filter(
    item =>
      (item.ticker || '').toLowerCase().includes(kw) ||
      (item.name || '').toLowerCase().includes(kw) ||
      (item.warn_name || '').toLowerCase().includes(kw)
  )
})

function filterByTheme(name: string) {
  keyword.value = name
  activeTab.value = 'all'
}

function renderThemeChart() {
  if (!themeChartRef.value || themeFlowRows.value.length === 0) return
  if (!themeChart) {
    themeChart = echarts.init(themeChartRef.value)
  }
  const topIn = themeFlowRows.value.filter(r => r.net_value_sum > 0).slice(0, 8)
  const topOut = themeFlowRows.value.filter(r => r.net_value_sum < 0).slice(-5)
  const combined = [...topIn, ...topOut].reverse()
  const labels = combined.map(r => `${r.name} (${r.stock_count})`)
  const values = combined.map(r => Number((r.net_value_sum / 1e8).toFixed(2)))

  themeChart.setOption({
    title: {
      text: '当日龙虎榜题材净流入 / 净流出 TOP（亿元）',
      left: 8,
      top: 4,
      textStyle: { fontSize: 13, fontWeight: 600, color: '#1e293b' }
    },
    grid: { left: 135, right: 32, top: 34, bottom: 24 },
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'shadow' },
      formatter: (params: any) => {
        const pt = Array.isArray(params) ? params[0] : params
        const v = Number(pt.value || 0)
        return `${pt.name}<br/>龙虎榜净买：<strong>${v > 0 ? '+' : ''}${v.toFixed(2)} 亿元</strong>`
      }
    },
    xAxis: {
      type: 'value',
      axisLabel: { formatter: '{value}亿', fontSize: 11, color: '#64748b' },
      splitLine: { lineStyle: { color: '#f1f5f9' } }
    },
    yAxis: {
      type: 'category',
      data: labels,
      axisLabel: { fontSize: 12, color: '#334155' }
    },
    series: [
      {
        type: 'bar',
        data: values.map(v => ({
          value: v,
          itemStyle: { color: v >= 0 ? '#ef4444' : '#10b981', borderRadius: v >= 0 ? [0, 4, 4, 0] : [4, 0, 0, 4] }
        })),
        barMaxWidth: 18
      }
    ]
  })
  themeChart.resize()
}

function formatYuan(val: number | null | undefined): string {
  if (val == null || Number.isNaN(val)) return '—'
  const abs = Math.abs(val)
  const sign = val < 0 ? '-' : ''
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(0)}万`
  return `${sign}${abs.toFixed(0)}`
}

function formatRatioPct(val: number | null | undefined): string {
  if (val == null || Number.isNaN(val)) return '—'
  return `${(val * 100).toFixed(1)}%`
}

function formatSignedRatioPct(val: number | null | undefined): string {
  if (val == null || Number.isNaN(val)) return '—'
  const pct = val * 100
  return `${pct > 0 ? '+' : ''}${pct.toFixed(2)}%`
}

function bidPrevRatioNum(row: AuctionOpportunityItem): number {
  if (!row.bid_amount || !row.previous_amount || row.previous_amount <= 0) return 0
  return (row.bid_amount / row.previous_amount) * 100
}

function formatBidPrevRatio(row: AuctionOpportunityItem): string {
  const ratio = bidPrevRatioNum(row)
  return ratio > 0 ? `${ratio.toFixed(1)}%` : '—'
}

function formatTsTime(ts: number | null | undefined): string {
  if (!ts) return '—'
  return dayjs(ts).format('HH:mm:ss')
}

function formatConcepts(list?: DragonTigerConcept[]): string {
  if (!list || list.length === 0) return ''
  return list.slice(0, 3).map(c => c.name).join(' / ')
}

function numClass(val: number | null | undefined): string {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

function sealRateClass(val: number | null | undefined): string {
  if (val == null) return ''
  if (val >= 0.7) return 'is-up'
  if (val >= 0.5) return 'is-warn'
  return 'is-down'
}

function boardLevelLabel(level: string): string {
  const map: Record<string, string> = {
    one: '首板',
    two: '二板',
    three: '三板',
    four: '四板',
    five_plus: '五板+'
  }
  return map[level] || level
}

function goStock(code: string) {
  router.push(`/stock/${code}`)
}

async function toggleStar(code: string, name: string) {
  try {
    const added = await watchlistStore.toggle(code, name, 'dragon-tiger')
    ElMessage.success(added ? `已收藏 ${name}` : `已取消收藏 ${name}`)
  } catch {
    ElMessage.error('更新自选失败')
  }
}

async function loadTelemetry() {
  try {
    const res = await getHiThinkStatus()
    telemetry.value = res.telemetry
  } catch {
    // Non-blocking
  }
}

async function handleArchiveSync() {
  archiving.value = true
  try {
    const res = await syncHiThinkArchive({
      trade_date: selectedDate.value || undefined,
      force: false
    })
    ElMessage.success(`已归档 ${res.archived?.length || 0} 项同花顺官方快照，历史查询将 0 消耗额度`)
    await loadTelemetry()
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '归档同步失败')
  } finally {
    archiving.value = false
  }
}

async function loadLimitStats(force = false) {
  try {
    const res = await getOfficialLimitUpStats({
      trade_date: selectedDate.value || undefined,
      force
    })
    limitStats.value = res.data
    if (!activeTradeDate.value && res.data?.trade_date) {
      activeTradeDate.value = res.data.trade_date
    }
  } catch {
    // Non-blocking
  }
}

async function loadBoard(boardType: 'all' | 'org' | 'hot_money', force = false) {
  loading.value = true
  try {
    const res = await getDragonTigerList({
      board_type: boardType,
      trade_date: selectedDate.value || undefined,
      force
    })
    const d = res.data
    if (d?.trade_date) activeTradeDate.value = d.trade_date
    if (boardType === 'all') allItems.value = d?.stock_items || []
    else if (boardType === 'org') orgItems.value = d?.stock_items || []
    else hotMoneyGroups.value = d?.hot_money_items || []
    void loadTelemetry()
  } catch (err: any) {
    const msg = err?.response?.data?.detail || '加载同花顺龙虎榜失败'
    ElMessage.error(msg)
  } finally {
    loading.value = false
  }
}

async function loadAuction(page = 1, force = false) {
  loading.value = true
  try {
    const res = await getAuctionOpportunities({
      trade_date: selectedDate.value || undefined,
      market: auctionMarket.value,
      exclude_st: auctionExcludeSt.value,
      page,
      size: 20,
      force
    })
    const d = res.data
    if (d?.trade_date) activeTradeDate.value = d.trade_date
    auctionItems.value = d?.item || []
    auctionPage.value = d?.pagination?.page || page
    auctionTotal.value = d?.pagination?.total ?? null
    auctionHasNext.value = Boolean(d?.pagination?.has_next)
    void loadTelemetry()
  } catch (err: any) {
    const msg = err?.response?.data?.detail || '加载集合竞价机会失败'
    ElMessage.error(msg)
  } finally {
    loading.value = false
  }
}

function openSeatDrawer(row: DragonTigerStockItem) {
  seatStockCode.value = row.ticker
  seatStockName.value = row.name
  seatDrawerVisible.value = true
}

function handleTabChange(name: string | number) {
  if (name === 'all' && allItems.value.length === 0) void loadBoard('all')
  else if (name === 'themes') {
    if (allItems.value.length === 0) {
      void loadBoard('all').then(() => nextTick(() => renderThemeChart()))
    } else {
      void nextTick(() => renderThemeChart())
    }
  }
  else if (name === 'org' && orgItems.value.length === 0) void loadBoard('org')
  else if (name === 'hot_money' && hotMoneyGroups.value.length === 0) void loadBoard('hot_money')
  else if (name === 'auction' && auctionItems.value.length === 0) void loadAuction(1)
}

function handleDateChange() {
  allItems.value = []
  orgItems.value = []
  hotMoneyGroups.value = []
  auctionItems.value = []
  activeTradeDate.value = selectedDate.value || ''
  void loadLimitStats(false)
  void refreshActive(false)
}

function refreshActive(force = false) {
  if (force) void loadLimitStats(true)
  if (activeTab.value === 'auction') {
    void loadAuction(auctionPage.value, force)
  } else if (activeTab.value === 'themes') {
    void loadBoard('all', force).then(() => nextTick(() => renderThemeChart()))
  } else {
    void loadBoard(activeTab.value, force)
  }
}

onMounted(() => {
  void watchlistStore.ensureLoaded()
  void loadTelemetry()
  void loadLimitStats(false)
  void loadBoard('all', false)
})

onUnmounted(() => {
  themeChart?.dispose()
  themeChart = null
})
</script>

<style lang="scss" scoped>
.dragon-tiger-page {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px;
  padding: 12px 16px;
  background: #fff;
  border-radius: 8px;

  .toolbar-left,
  .toolbar-right {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;

    h3 {
      margin: 0;
      font-size: 16px;
      font-weight: 600;
      color: #111827;
    }
  }

  .date-input {
    width: 150px;
  }

  .search-input {
    width: 220px;
  }
}

.kpi-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;

  .stat-pill {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    padding: 8px 12px;
    background: #fff;
    border: 1px solid #edf0f5;
    border-radius: 8px;
    font-size: 13px;

    &--strong {
      background: #fafcff;
      border-color: #dbeafe;
    }

    .stat-label {
      color: #6b7280;
    }

    .stat-sub {
      font-size: 12px;
      color: #9ca3af;
    }
  }
}

.main-card {
  background: #fff;
  border-radius: 8px;
  padding: 8px 16px 16px;
}

.quick-filter-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 10px;

  .filter-count {
    margin-left: auto;
    font-size: 12px;
    color: #94a3b8;
  }
}

.dt-table {
  width: 100%;
  cursor: pointer;

  :deep(.cell) {
    font-variant-numeric: tabular-nums;
  }
}

.stock-cell {
  display: flex;
  align-items: flex-start;
  gap: 6px;
  padding: 2px 0;
}

.stock-cell-main {
  display: flex;
  flex-direction: column;
  min-width: 0;
}

.stock-title-row {
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: nowrap;
  white-space: nowrap;
  line-height: 20px;
}

.stock-tags-row {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 4px;
  margin-top: 3px;
}

.mini-tag {
  height: 18px;
  line-height: 16px;
  padding: 0 5px;
  font-size: 11px;
}

.star-btn {
  font-size: 14px;
  color: #cbd5e1;
  cursor: pointer;
  margin-top: 3px;
  flex-shrink: 0;

  &.starred,
  &:hover {
    color: #f59e0b;
  }
}

.code-link {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-size: 12px;
  color: #2563eb;
  cursor: pointer;
  white-space: nowrap;
  flex-shrink: 0;

  &:hover {
    text-decoration: underline;
  }
}

.stock-name {
  font-weight: 700;
  font-size: 13px;
  color: #0f172a;
  white-space: nowrap;
  flex-shrink: 0;
}

.hot-money-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(380px, 1fr));
  gap: 12px;
}

.youzi-card {
  border-radius: 8px;

  .youzi-header {
    display: flex;
    align-items: center;
    justify-content: space-between;

    .youzi-name {
      font-size: 14px;
      font-weight: 700;
      color: #111827;
    }

    .youzi-total {
      font-size: 13px;
      font-weight: 600;
    }
  }

  .youzi-rows {
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .youzi-stock-block {
    padding-bottom: 6px;
    border-bottom: 1px dashed #f1f5f9;

    &:last-child {
      border-bottom: none;
      padding-bottom: 0;
    }
  }

  .youzi-stock-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 12.5px;

    .youzi-stock-left,
    .youzi-stock-right {
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }

    .mini-pct {
      font-size: 12px;
    }
  }

  .youzi-stock-sub {
    margin-top: 3px;
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
    font-size: 11.5px;
    color: #64748b;

    .youzi-reason {
      color: #475569;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
      max-width: 240px;
    }
  }
}

.auction-controls {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 12px;
  margin-bottom: 12px;
}

.auction-pager {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 10px;
  margin-top: 12px;
}

.seat-drawer-body {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.seat-block {
  border: 1px solid #edf0f5;
  border-radius: 8px;
  padding: 12px;

  .seat-block-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 8px;

    .seat-head-left {
      display: flex;
      align-items: center;
      gap: 8px;
      flex-wrap: wrap;
    }
  }

  .seat-reason {
    padding: 6px 10px;
    border-radius: 6px;
    background: #f8fafc;
    color: #334155;
    font-size: 12.5px;
    margin-bottom: 10px;
  }

  .seat-kpi-grid {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(130px, 1fr));
    gap: 8px;
    margin-bottom: 12px;

    .seat-kpi-box {
      padding: 8px 10px;
      border-radius: 6px;
      background: #fafcff;
      border: 1px solid #edf0f5;
      font-size: 12px;
      color: #64748b;

      strong {
        display: block;
        margin-top: 3px;
        font-size: 14px;
      }
    }
  }

  .dept-table-wrap {
    margin-top: 10px;

    .dept-title {
      font-size: 12.5px;
      font-weight: 600;
      margin-bottom: 6px;
    }
  }

  .seat-sub-table {
    width: 100%;
  }

  .dept-name-cell {
    display: flex;
    align-items: center;
    gap: 6px;
    font-size: 12px;

    .dept-idx {
      color: #9ca3af;
      width: 24px;
      flex-shrink: 0;
    }

    .dept-link-btn {
      border: none;
      background: none;
      padding: 0;
      text-align: left;
      color: #1677ff;
      font: inherit;
      cursor: pointer;

      &:hover {
        text-decoration: underline;
      }
    }
  }
}

.theme-flow-wrap {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.theme-chart-box {
  width: 100%;
  height: 340px;
  background: #fafcff;
  border: 1px solid #edf0f5;
  border-radius: 8px;
}

.theme-name-link {
  font-weight: 600;
}

.theme-stocks {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}

.theme-stock-pill {
  cursor: pointer;
}

.is-up {
  color: #d92d20;
  font-weight: 600;
}

.is-down {
  color: #047857;
  font-weight: 600;
}

.is-warn {
  color: #b45309;
  font-weight: 600;
}

.muted {
  color: #9ca3af;
}
</style>
