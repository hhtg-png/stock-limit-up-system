<template>
  <div class="dragon-tiger-page">
    <!-- 顶部栏 -->
    <div class="toolbar">
      <div class="toolbar-left">
        <h3>龙虎榜与竞价机会</h3>
        <el-tag size="small" type="primary" effect="plain">同花顺官方数据源</el-tag>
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
        <el-button size="small" :loading="archiving" @click="handleArchiveSync">
          归档入库
        </el-button>
        <el-button size="small" type="primary" :icon="Refresh" :loading="loading" @click="refreshActive(true)">
          刷新
        </el-button>
      </div>
    </div>

    <!-- 同花顺官方涨停强度与晋级率校验条 -->
    <div v-if="limitStats" class="stats-strip">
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
    </div>

    <!-- 主内容卡片 -->
    <div class="main-card" v-loading="loading">
      <el-tabs v-model="activeTab" @tab-change="handleTabChange">
        <el-tab-pane :label="`全部龙虎榜 (${allItems.length})`" name="all" />
        <el-tab-pane :label="`机构榜 (${orgItems.length})`" name="org" />
        <el-tab-pane :label="`知名游资榜 (${hotMoneyGroups.length})`" name="hot_money" />
        <el-tab-pane label="集合竞价机会" name="auction" />
      </el-tabs>

      <!-- 全部榜 / 机构榜 -->
      <template v-if="activeTab === 'all' || activeTab === 'org'">
        <el-table :data="filteredStockItems" stripe size="small" class="dt-table">
          <el-table-column label="代码 / 名称" min-width="175" fixed>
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
                <el-tag v-if="row.range_days === 3" size="small" type="warning" effect="plain">3日</el-tag>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="change" label="涨跌幅" width="90" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.change)">{{ formatSignedRatioPct(row.change) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="net_value" label="龙虎榜净买" width="110" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.net_value)">{{ formatYuan(row.net_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="org_net_value" label="机构净买" width="110" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.org_net_value)">{{ formatYuan(row.org_net_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column label="机构买/卖" width="90" align="center">
            <template #default="{ row }">
              <span v-if="row.org_buy_num || row.org_sell_num">
                <span class="is-up">{{ row.org_buy_num || 0 }}</span>
                <span class="muted"> / </span>
                <span class="is-down">{{ row.org_sell_num || 0 }}</span>
              </span>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>

          <el-table-column prop="hot_money_net_value" label="游资净买" width="110" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.hot_money_net_value)">{{ formatYuan(row.hot_money_net_value) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="hot_rank" label="人气" width="75" align="right" sortable>
            <template #default="{ row }">
              <el-tag v-if="row.hot_rank && row.hot_rank <= 50" size="small" type="danger" effect="light">
                #{{ row.hot_rank }}
              </el-tag>
              <span v-else-if="row.hot_rank" class="muted">#{{ row.hot_rank }}</span>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>

          <el-table-column label="上榜原因 / 概念" min-width="220" show-overflow-tooltip>
            <template #default="{ row }">
              <span>{{ row.limit_reason || formatConcepts(row.concept_list) || '—' }}</span>
            </template>
          </el-table-column>

          <el-table-column label="操作" width="90" align="center" fixed="right">
            <template #default="{ row }">
              <el-button size="small" type="primary" link @click="openSeatDrawer(row)">
                席位明细
              </el-button>
            </template>
          </el-table-column>
        </el-table>
      </template>

      <!-- 知名游资榜 -->
      <template v-else-if="activeTab === 'hot_money'">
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
                class="youzi-stock-row"
              >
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

          <el-table-column label="异动类型" width="125">
            <template #default="{ row }">
              <el-tag size="small" type="danger" effect="light">
                {{ row.warn_name || row.warn_type }}
              </el-tag>
            </template>
          </el-table-column>

          <el-table-column label="触发时间" width="95" align="center">
            <template #default="{ row }">{{ formatTsTime(row.warn_timestamp) }}</template>
          </el-table-column>

          <el-table-column prop="bid_price" label="匹配价" width="85" align="right">
            <template #default="{ row }">{{ row.bid_price != null ? row.bid_price.toFixed(2) : '—' }}</template>
          </el-table-column>

          <el-table-column prop="bid_change_ratio" label="竞价涨幅" width="95" align="right" sortable>
            <template #default="{ row }">
              <span :class="numClass(row.bid_change_ratio)">{{ formatSignedRatioPct(row.bid_change_ratio) }}</span>
            </template>
          </el-table-column>

          <el-table-column prop="bid_amount" label="竞价金额" width="110" align="right" sortable>
            <template #default="{ row }">{{ formatYuan(row.bid_amount) }}</template>
          </el-table-column>

          <el-table-column prop="previous_amount" label="昨日成交额" width="115" align="right" sortable>
            <template #default="{ row }">{{ formatYuan(row.previous_amount) }}</template>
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

    <!-- 个股机构与买卖席位抽屉 -->
    <el-drawer
      v-model="seatDrawerVisible"
      :title="seatDrawerTitle"
      size="460px"
    >
      <div v-loading="seatLoading" class="seat-drawer-body">
        <el-empty v-if="!seatLoading && seatEntries.length === 0" description="暂无该股龙虎榜机构席位明细" />
        <div v-for="(entry, idx) in seatEntries" :key="idx" class="seat-block">
          <div class="seat-block-head">
            <el-tag size="small" :type="entry.range_days === 3 ? 'warning' : 'primary'">
              {{ entry.range_days === 3 ? '3日榜' : '当日榜' }}
            </el-tag>
            <span class="muted">{{ entry.start_date }} ~ {{ entry.end_date }}</span>
          </div>
          <div class="seat-metrics">
            <span>机构买：<strong class="is-up">{{ formatYuan(entry.org_buy_value) }}</strong> ({{ entry.org_buy_num || 0 }}家)</span>
            <span>机构卖：<strong class="is-down">{{ formatYuan(entry.org_sell_value) }}</strong> ({{ entry.org_sell_num || 0 }}家)</span>
            <span>净买：<strong :class="numClass(entry.org_net_value)">{{ formatYuan(entry.org_net_value) }}</strong></span>
          </div>
          <div class="dept-list">
            <div class="dept-title is-up">买入前五席位（点击营业部查历史战绩）</div>
            <div v-for="(d, i) in entry.buy_departments || []" :key="`b-${i}`" class="dept-row">
              <span class="dept-idx">买{{ i + 1 }}</span>
              <button
                v-if="isClickableDept(d.department_id)"
                type="button"
                class="dept-link-btn"
                @click="openDeptDrawer(d.department_id!, d.name)"
              >
                {{ d.name }}
              </button>
              <span v-else>{{ d.name }}</span>
            </div>
          </div>
          <div class="dept-list">
            <div class="dept-title is-down">卖出前五席位（点击营业部查历史战绩）</div>
            <div v-for="(d, i) in entry.sell_departments || []" :key="`s-${i}`" class="dept-row">
              <span class="dept-idx">卖{{ i + 1 }}</span>
              <button
                v-if="isClickableDept(d.department_id)"
                type="button"
                class="dept-link-btn"
                @click="openDeptDrawer(d.department_id!, d.name)"
              >
                {{ d.name }}
              </button>
              <span v-else>{{ d.name }}</span>
            </div>
          </div>
        </div>
      </div>
    </el-drawer>

    <DepartmentDrilldownDrawer
      v-model="deptDrawerVisible"
      :department-id="activeDeptId"
      :department-name="activeDeptName"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Refresh, Search, Star, StarFilled } from '@element-plus/icons-vue'
import dayjs from 'dayjs'
import {
  getAuctionOpportunities,
  getDragonTigerList,
  getDragonTigerStockDetail,
  getHiThinkStatus,
  getOfficialLimitUpStats,
  syncHiThinkArchive
} from '@/api/dragon-tiger'
import DepartmentDrilldownDrawer from '@/components/DepartmentDrilldownDrawer.vue'
import { useWatchlistStore } from '@/stores/watchlist'
import type {
  AuctionOpportunityItem,
  DragonTigerConcept,
  DragonTigerHotMoneyGroup,
  DragonTigerStockInstitutionEntry,
  DragonTigerStockItem,
  HiThinkTelemetry,
  OfficialLimitUpStatsData
} from '@/types/dragon-tiger'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const loading = ref(false)
const activeTab = ref<'all' | 'org' | 'hot_money' | 'auction'>('all')
const selectedDate = ref<string>('')
const activeTradeDate = ref<string>('')
const keyword = ref('')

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
const seatDrawerTitle = ref('')
const seatLoading = ref(false)
const seatEntries = ref<DragonTigerStockInstitutionEntry[]>([])

const telemetry = ref<HiThinkTelemetry | null>(null)
const archiving = ref(false)
const deptDrawerVisible = ref(false)
const activeDeptId = ref('')
const activeDeptName = ref('')

function isClickableDept(depId?: string): boolean {
  return Boolean(depId && depId !== 'THS59')
}

function openDeptDrawer(depId: string, name: string) {
  activeDeptId.value = depId
  activeDeptName.value = name
  deptDrawerVisible.value = true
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

const filteredStockItems = computed(() => {
  const source = activeTab.value === 'org' ? orgItems.value : allItems.value
  const kw = keyword.value.trim().toLowerCase()
  if (!kw) return source
  return source.filter(
    s =>
      (s.ticker || '').toLowerCase().includes(kw) ||
      (s.name || '').toLowerCase().includes(kw) ||
      (s.limit_reason || '').toLowerCase().includes(kw) ||
      (s.concept_list || []).some(c => (c.name || '').toLowerCase().includes(kw))
  )
})

const filteredHotMoneyGroups = computed(() => {
  const kw = keyword.value.trim().toLowerCase()
  if (!kw) return hotMoneyGroups.value
  return hotMoneyGroups.value.filter(
    g =>
      (g.name || '').toLowerCase().includes(kw) ||
      (g.rows || []).some(
        r => (r.ticker || '').toLowerCase().includes(kw) || (r.name || '').toLowerCase().includes(kw)
      )
  )
})

const filteredAuctionItems = computed(() => {
  const kw = keyword.value.trim().toLowerCase()
  if (!kw) return auctionItems.value
  return auctionItems.value.filter(
    item =>
      (item.ticker || '').toLowerCase().includes(kw) ||
      (item.name || '').toLowerCase().includes(kw) ||
      (item.warn_name || '').toLowerCase().includes(kw)
  )
})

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
  } catch (err: any) {
    const msg = err?.response?.data?.detail || '加载集合竞价机会失败'
    ElMessage.error(msg)
  } finally {
    loading.value = false
  }
}

async function openSeatDrawer(row: DragonTigerStockItem) {
  seatDrawerVisible.value = true
  seatDrawerTitle.value = `${row.name} (${row.ticker}) 龙虎榜席位明细`
  seatLoading.value = true
  seatEntries.value = []
  try {
    const res = await getDragonTigerStockDetail(row.ticker, activeTradeDate.value || selectedDate.value || undefined)
    seatEntries.value = res.data?.item || []
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '获取席位明细失败')
  } finally {
    seatLoading.value = false
  }
}

function handleTabChange(name: string | number) {
  if (name === 'all' && allItems.value.length === 0) void loadBoard('all')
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

.stats-strip {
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

.dt-table {
  width: 100%;
}

.stock-cell {
  display: inline-flex;
  align-items: center;
  gap: 5px;
}

.star-btn {
  font-size: 14px;
  color: #cbd5e1;
  cursor: pointer;

  &.starred,
  &:hover {
    color: #f59e0b;
  }
}

.code-link {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  color: #1677ff;
  cursor: pointer;

  &:hover {
    text-decoration: underline;
  }
}

.stock-name {
  font-weight: 600;
  color: #111827;
}

.hot-money-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(340px, 1fr));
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
    gap: 6px;
  }

  .youzi-stock-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 12.5px;
    padding: 4px 0;
    border-bottom: 1px dashed #f1f5f9;

    &:last-child {
      border-bottom: none;
    }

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
  }

  .seat-metrics {
    display: flex;
    flex-wrap: wrap;
    gap: 10px;
    font-size: 12.5px;
    margin-bottom: 10px;
    color: #374151;
  }

  .dept-list {
    margin-top: 8px;

    .dept-title {
      font-size: 12.5px;
      font-weight: 600;
      margin-bottom: 4px;
    }

    .dept-row {
      display: flex;
      align-items: center;
      gap: 8px;
      font-size: 12px;
      color: #374151;
      padding: 3px 0;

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
}

.is-up {
  color: #ef4444;
  font-weight: 600;
}

.is-down {
  color: #10b981;
  font-weight: 600;
}

.is-warn {
  color: #d97706;
  font-weight: 600;
}

.muted {
  color: #9ca3af;
}
</style>
