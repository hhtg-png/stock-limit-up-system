<template>
  <section id="stock-intel" class="intel-panel" v-loading="loading">
    <div class="intel-header">
      <div class="intel-title">
        <h3>同花顺深度情报与财务档案</h3>
        <el-tag size="small" type="primary" effect="plain">官方数据 + 资金流融合</el-tag>
        <el-tag v-if="riskNoticeCount > 0" size="small" type="danger" effect="dark">
          {{ riskNoticeCount }} 条风险公告
        </el-tag>
        <el-tag v-if="bestRank != null" size="small" type="warning" effect="light">
          30日最高人气 #{{ bestRank }}
        </el-tag>
      </div>
      <el-button size="small" :icon="Refresh" :loading="loading" @click="loadIntel(true)">
        刷新情报
      </el-button>
    </div>

    <el-alert
      v-if="loadError"
      type="info"
      :closable="false"
      :title="loadError"
      style="margin: 10px 14px 0"
    />

    <el-tabs v-model="activeTab" class="intel-tabs" @tab-change="handleTabChange">
      <!-- Tab 1: 异动解读 & 龙虎榜席位 -->
      <el-tab-pane :label="`异动与席位 (${anomalies.length + seatEntries.length})`" name="anomaly_lhb">
        <div class="split-grid">
          <div class="sub-box">
            <div class="sub-title">官方盘中异动解读</div>
            <div v-if="!anomaliesAvailable" class="empty-tip">当前非盘中或今日官方异动快照尚未生成</div>
            <div v-else-if="anomalies.length === 0" class="empty-tip">今日暂无该股官方异动分析</div>
            <div v-for="(item, idx) in anomalies" :key="idx" class="anomaly-card">
              <div class="anomaly-head">
                <el-tag size="small" type="danger" effect="light">{{ item.tag_name || '异动' }}</el-tag>
                <div class="kw-pills">
                  <el-tag
                    v-for="kw in item.keyword_list || []"
                    :key="kw"
                    size="small"
                    type="info"
                    effect="plain"
                  >
                    {{ kw }}
                  </el-tag>
                </div>
              </div>
              <p class="anomaly-text">{{ item.analysis_content || '—' }}</p>
            </div>
          </div>

          <div class="sub-box">
            <div class="sub-title">
              <span>近期龙虎榜机构与买卖席位</span>
              <span v-if="bundle?.institution?.trade_date" class="muted">{{ bundle.institution.trade_date }}</span>
            </div>
            <div v-if="seatEntries.length === 0" class="empty-tip">近一交易日无龙虎榜上榜记录</div>
            <div v-for="(entry, idx) in seatEntries" :key="idx" class="seat-card">
              <div class="seat-meta">
                <el-tag size="small" :type="entry.range_days === 3 ? 'warning' : 'primary'">
                  {{ entry.range_days === 3 ? '3日榜' : '当日榜' }}
                </el-tag>
                <span v-if="entry.buy_total != null">买五 <strong class="is-up">{{ formatYuan(entry.buy_total) }}</strong></span>
                <span v-if="entry.sell_total != null">卖五 <strong class="is-down">{{ formatYuan(entry.sell_total) }}</strong></span>
                <span v-if="entry.net_total != null">龙虎榜净 <strong :class="numClass(entry.net_total)">{{ formatYuan(entry.net_total) }}</strong></span>
                <span>机构净 <strong :class="numClass(entry.org_net_value)">{{ formatYuan(entry.org_net_value) }}</strong> ({{ entry.org_buy_num || 0 }}买/{{ entry.org_sell_num || 0 }}卖)</span>
                <el-tooltip
                  v-for="ct in entry.chip_tags || []"
                  :key="ct.label"
                  :content="ct.reason"
                  placement="top"
                >
                  <el-tag size="small" :type="ct.type" effect="dark">{{ ct.label }}</el-tag>
                </el-tooltip>
              </div>
              <div v-if="entry.explanation" class="seat-reason-tip">
                上榜原因：{{ entry.explanation }}
              </div>
              <div class="dept-columns">
                <div>
                  <div class="dept-col-title is-up">买入前五（点击营业部查历史）</div>
                  <div v-for="(d, i) in entry.buy_departments || []" :key="`b-${i}`" class="dept-line">
                    <span class="dept-badge">买{{ i + 1 }}</span>
                    <div class="dept-info">
                      <div class="dept-name-row">
                        <el-tag v-if="d.seat_tag" size="small" :type="seatTagType(d.seat_category)" effect="light">
                          {{ d.seat_tag }}
                        </el-tag>
                        <button
                          v-if="isClickableDept(d.department_id)"
                          type="button"
                          class="dept-link"
                          @click="openDepartment(d.department_id!, d.name)"
                        >
                          {{ d.name }}
                        </button>
                        <span v-else>{{ d.name }}</span>
                      </div>
                      <div v-if="d.buy_value != null" class="dept-amounts">
                        <span class="is-up">买 {{ formatYuan(d.buy_value) }}</span>
                        <span v-if="d.sell_value" class="is-down">卖 {{ formatYuan(d.sell_value) }}</span>
                        <span :class="numClass(d.net_value)">净 {{ formatYuan(d.net_value) }}</span>
                      </div>
                    </div>
                  </div>
                </div>
                <div>
                  <div class="dept-col-title is-down">卖出前五（点击营业部查历史）</div>
                  <div v-for="(d, i) in entry.sell_departments || []" :key="`s-${i}`" class="dept-line">
                    <span class="dept-badge">卖{{ i + 1 }}</span>
                    <div class="dept-info">
                      <div class="dept-name-row">
                        <el-tag v-if="d.seat_tag" size="small" :type="seatTagType(d.seat_category)" effect="light">
                          {{ d.seat_tag }}
                        </el-tag>
                        <button
                          v-if="isClickableDept(d.department_id)"
                          type="button"
                          class="dept-link"
                          @click="openDepartment(d.department_id!, d.name)"
                        >
                          {{ d.name }}
                        </button>
                        <span v-else>{{ d.name }}</span>
                      </div>
                      <div v-if="d.sell_value != null" class="dept-amounts">
                        <span v-if="d.buy_value" class="is-up">买 {{ formatYuan(d.buy_value) }}</span>
                        <span class="is-down">卖 {{ formatYuan(d.sell_value) }}</span>
                        <span :class="numClass(d.net_value)">净 {{ formatYuan(d.net_value) }}</span>
                      </div>
                    </div>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </div>
      </el-tab-pane>

      <!-- Tab 2: 公告与 AI 解读 -->
      <el-tab-pane :label="`公告与AI解读 (${notices.length})`" name="notices">
        <div v-if="notices.length === 0" class="empty-tip">暂无近期公告</div>
        <div v-else class="notice-list">
          <div v-for="n in notices" :key="n.seq" class="notice-item" :class="{ 'is-risk': n.is_risk }">
            <div class="notice-main">
              <div class="notice-left">
                <span class="notice-date">{{ n.date || n.time || '—' }}</span>
                <el-tag
                  v-for="kw in n.risk_keywords || []"
                  :key="kw"
                  size="small"
                  type="danger"
                  effect="dark"
                >
                  {{ kw }}
                </el-tag>
                <a
                  v-if="n.pc_url"
                  :href="n.pc_url"
                  target="_blank"
                  rel="noopener noreferrer"
                  class="notice-title"
                >
                  {{ n.title }}
                </a>
                <span v-else class="notice-title">{{ n.title }}</span>
              </div>
              <div class="notice-actions">
                <el-button
                  size="small"
                  type="primary"
                  plain
                  :loading="loadingNoticeSeq === n.seq"
                  @click="toggleNoticeDetail(n.seq)"
                >
                  {{ expandedSeq === n.seq ? '收起解读' : 'AI解读' }}
                </el-button>
              </div>
            </div>

            <div v-if="expandedSeq === n.seq && noticeDetailMap[n.seq]" class="notice-ai-box">
              <div v-if="noticeDetailMap[n.seq].summary?.items?.length" class="ai-items">
                <div
                  v-for="(sec, sIdx) in noticeDetailMap[n.seq].summary?.items"
                  :key="sIdx"
                  class="ai-sec"
                >
                  <strong>{{ sec.title }}：</strong>
                  <span>{{ sec.content }}</span>
                </div>
              </div>
              <div v-else class="empty-tip">
                该公告暂无结构化 AI 摘要，请点击上方标题查看原文 PDF。
              </div>
            </div>
          </div>
        </div>
      </el-tab-pane>

      <!-- Tab 3: 分时新闻 -->
      <el-tab-pane :label="`分时新闻 (${timelineNews.length})`" name="timeline">
        <div v-if="timelineNews.length === 0" class="empty-tip">暂无该股分时资讯</div>
        <div v-else class="news-list">
          <div v-for="news in timelineNews" :key="news.id" class="news-row">
            <div class="news-meta">
              <span class="news-time">{{ formatMs(news.publish_time_ms) }}</span>
              <el-tag v-if="news.source" size="small" type="info" effect="plain">{{ news.source }}</el-tag>
            </div>
            <div class="news-body">
              <a
                v-if="news.jump_url"
                :href="news.jump_url"
                target="_blank"
                rel="noopener noreferrer"
                class="news-title"
              >
                {{ news.title }}
              </a>
              <span v-else class="news-title">{{ news.title }}</span>
              <p v-if="news.summary" class="news-summary">{{ news.summary }}</p>
            </div>
          </div>
        </div>
      </el-tab-pane>

      <!-- Tab 4: 人气排名走势 -->
      <el-tab-pane :label="`人气走势 (${rankTrend.length}日)`" name="rank_trend">
        <div v-if="rankTrend.length === 0" class="empty-tip">近30日暂无官方人气排名曲线数据</div>
        <div v-else>
          <div class="rank-summary-bar">
            <span>最新排名：<strong>#{{ latestRank }}</strong></span>
            <span>30日最高：<strong class="is-up">#{{ bestRank }}</strong></span>
            <span>30日最低：<strong class="muted">#{{ worstRank }}</strong></span>
            <span class="muted">（纵轴反转，曲线越靠上代表市场人气越高）</span>
          </div>
          <div ref="rankChartRef" class="rank-chart-box"></div>
        </div>
      </el-tab-pane>

      <!-- Tab 5: 主力资金流向 -->
      <el-tab-pane label="主力资金流向" name="capital_flow">
        <div v-loading="flowLoading">
          <div v-if="!flowLoading && flowItems.length === 0" class="empty-tip">暂无近15日主力资金流向数据</div>
          <template v-else-if="flowItems.length > 0">
            <div class="metric-cards-grid">
              <div class="metric-card">
                <span>最新主力净流</span>
                <strong :class="numClass(flowSummary?.latest?.main_net)">
                  {{ formatYuan(flowSummary?.latest?.main_net) }}
                </strong>
                <small class="muted">{{ flowSummary?.latest?.date }}</small>
              </div>
              <div class="metric-card">
                <span>最新超大单</span>
                <strong :class="numClass(flowSummary?.latest?.super_large_net)">
                  {{ formatYuan(flowSummary?.latest?.super_large_net) }}
                </strong>
              </div>
              <div class="metric-card">
                <span>最新散户净流</span>
                <strong :class="numClass(flowSummary?.latest?.small_net)">
                  {{ formatYuan(flowSummary?.latest?.small_net) }}
                </strong>
              </div>
              <div class="metric-card">
                <span>近5日主力累计</span>
                <strong :class="numClass(flowSummary?.sum_5d_main)">
                  {{ formatYuan(flowSummary?.sum_5d_main) }}
                </strong>
              </div>
              <div class="metric-card">
                <span>近10日主力累计</span>
                <strong :class="numClass(flowSummary?.sum_10d_main)">
                  {{ formatYuan(flowSummary?.sum_10d_main) }}
                </strong>
              </div>
            </div>
            <div ref="flowChartRef" class="rank-chart-box" style="margin-top: 10px"></div>
          </template>
        </div>
      </el-tab-pane>

      <!-- Tab 6: 估值与财务体检 -->
      <el-tab-pane label="估值与财务体检" name="financials">
        <div v-loading="finLoading">
          <div class="fin-toolbar">
            <el-radio-group v-model="finPeriod" size="small" @change="loadFinancials(false)">
              <el-radio-button value="quarterly">季报趋势</el-radio-button>
              <el-radio-button value="annual">年报趋势</el-radio-button>
            </el-radio-group>
            <el-tag v-if="financials?.highlights?.report" size="small" type="info" effect="plain">
              最新财报期 {{ financials.highlights.report }}
            </el-tag>
            <el-button size="small" link type="primary" @click="loadFinancials(true)">刷新财务</el-button>
          </div>

          <div v-if="financials" class="metric-cards-grid">
            <div class="metric-card">
              <span>营收同比</span>
              <strong :class="numClass(financials.highlights.revenue_yoy)">
                {{ formatPctPlain(financials.highlights.revenue_yoy) }}
              </strong>
            </div>
            <div class="metric-card">
              <span>归母净利同比</span>
              <strong :class="numClass(financials.highlights.net_profit_yoy)">
                {{ formatPctPlain(financials.highlights.net_profit_yoy) }}
              </strong>
            </div>
            <div class="metric-card">
              <span>销售毛利率</span>
              <strong>{{ formatPctPlain(financials.highlights.gross_margin) }}</strong>
            </div>
            <div class="metric-card">
              <span>销售净利率</span>
              <strong :class="numClass(financials.highlights.net_margin)">
                {{ formatPctPlain(financials.highlights.net_margin) }}
              </strong>
            </div>
            <div class="metric-card">
              <span>扣非 ROE</span>
              <strong :class="numClass(financials.highlights.roe)">
                {{ formatPctPlain(financials.highlights.roe) }}
              </strong>
            </div>
            <div class="metric-card">
              <span>资产负债率</span>
              <strong :class="(financials.highlights.debt_ratio || 0) >= 70 ? 'is-down' : ''">
                {{ formatPctPlain(financials.highlights.debt_ratio) }}
              </strong>
            </div>
          </div>

          <div v-if="financials?.income_trend?.length" ref="finChartRef" class="rank-chart-box" style="margin-top: 12px"></div>
          <div v-else-if="!finLoading" class="empty-tip">暂无财务报表趋势数据</div>
        </div>
      </el-tab-pane>
    </el-tabs>

    <DepartmentDrilldownDrawer
      v-model="deptDrawerVisible"
      :department-id="activeDeptId"
      :department-name="activeDeptName"
    />
  </section>
</template>

<script setup lang="ts">
import { computed, nextTick, onUnmounted, ref, watch } from 'vue'
import { Refresh } from '@element-plus/icons-vue'
import { ElMessage } from 'element-plus'
import dayjs from 'dayjs'
import * as echarts from 'echarts'
import {
  getNoticeDetail,
  getStockCapitalFlow,
  getStockFinancialsBundle,
  getStockIntelBundle
} from '@/api/dragon-tiger'
import DepartmentDrilldownDrawer from '@/components/DepartmentDrilldownDrawer.vue'
import type {
  NoticeDetailData,
  StockCapitalFlowItem,
  StockCapitalFlowResponse,
  StockFinancialsBundle,
  StockIntelBundle
} from '@/types/dragon-tiger'

const props = defineProps<{
  stockCode: string
}>()

const loading = ref(false)
const loadError = ref('')
const activeTab = ref<'anomaly_lhb' | 'notices' | 'timeline' | 'rank_trend' | 'capital_flow' | 'financials'>('anomaly_lhb')
const bundle = ref<StockIntelBundle | null>(null)

const flowLoading = ref(false)
const flowData = ref<StockCapitalFlowResponse | null>(null)
const flowItems = computed<StockCapitalFlowItem[]>(() => flowData.value?.items || [])
const flowSummary = computed(() => flowData.value?.summary || null)

const finLoading = ref(false)
const finPeriod = ref<'quarterly' | 'annual'>('quarterly')
const financials = ref<StockFinancialsBundle | null>(null)

const expandedSeq = ref('')
const loadingNoticeSeq = ref('')
const noticeDetailMap = ref<Record<string, NoticeDetailData>>({})

const deptDrawerVisible = ref(false)
const activeDeptId = ref('')
const activeDeptName = ref('')

const rankChartRef = ref<HTMLElement>()
let rankChart: echarts.ECharts | null = null
const flowChartRef = ref<HTMLElement>()
let flowChart: echarts.ECharts | null = null
const finChartRef = ref<HTMLElement>()
let finChart: echarts.ECharts | null = null

const anomalies = computed(() => bundle.value?.anomalies || [])
const anomaliesAvailable = computed(() => bundle.value?.anomalies_available ?? true)
const seatEntries = computed(() => bundle.value?.institution?.item || [])
const notices = computed(() => bundle.value?.notices || [])
const timelineNews = computed(() => bundle.value?.timeline || [])
const rankTrend = computed(() => bundle.value?.rank_trend || [])

const riskNoticeCount = computed(() => notices.value.filter(n => n.is_risk).length)
const latestRank = computed(() => (rankTrend.value.length ? rankTrend.value[rankTrend.value.length - 1].rank : null))
const bestRank = computed(() => (rankTrend.value.length ? Math.min(...rankTrend.value.map(p => p.rank)) : null))
const worstRank = computed(() => (rankTrend.value.length ? Math.max(...rankTrend.value.map(p => p.rank)) : null))

function isClickableDept(depId?: string): boolean {
  return Boolean(depId && depId !== 'THS59')
}

function seatTagType(cat?: string): 'danger' | 'warning' | 'success' | 'info' | 'primary' {
  if (cat === 'youzi') return 'danger'
  if (cat === 'org') return 'primary'
  if (cat === 'retail') return 'warning'
  if (cat === 'northbound') return 'success'
  return 'info'
}

function openDepartment(depId: string, name: string) {
  activeDeptId.value = depId
  activeDeptName.value = name
  deptDrawerVisible.value = true
}

function numClass(val: number | null | undefined): string {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

function formatYuan(val: number | null | undefined): string {
  if (val == null || Number.isNaN(val)) return '—'
  const abs = Math.abs(val)
  const sign = val < 0 ? '-' : ''
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(0)}万`
  return `${sign}${abs.toFixed(0)}`
}

function formatMs(ms?: number): string {
  if (!ms) return '—'
  return dayjs(ms).format('MM-DD HH:mm')
}

function formatPctPlain(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

async function toggleNoticeDetail(seq: string) {
  if (expandedSeq.value === seq) {
    expandedSeq.value = ''
    return
  }
  expandedSeq.value = seq
  if (noticeDetailMap.value[seq]) return
  loadingNoticeSeq.value = seq
  try {
    const res = await getNoticeDetail(seq)
    noticeDetailMap.value = { ...noticeDetailMap.value, [seq]: res.data }
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '获取公告 AI 解读失败')
    expandedSeq.value = ''
  } finally {
    loadingNoticeSeq.value = ''
  }
}

function renderRankChart() {
  if (!rankChartRef.value || rankTrend.value.length === 0) return
  if (!rankChart) {
    rankChart = echarts.init(rankChartRef.value)
  }
  const dates = rankTrend.value.map(p => p.date.slice(5))
  const ranks = rankTrend.value.map(p => p.rank)

  rankChart.setOption({
    grid: { left: 48, right: 20, top: 20, bottom: 28 },
    tooltip: {
      trigger: 'axis',
      formatter: (params: any) => {
        const pt = Array.isArray(params) ? params[0] : params
        return `${pt.axisValue}<br/>同花顺人气排名：<strong>#${pt.value}</strong>`
      }
    },
    xAxis: {
      type: 'category',
      data: dates,
      axisLabel: { fontSize: 11, color: '#64748b' }
    },
    yAxis: {
      type: 'value',
      inverse: true,
      min: 1,
      axisLabel: {
        fontSize: 11,
        color: '#64748b',
        formatter: '#{value}'
      },
      splitLine: { lineStyle: { color: '#f1f5f9' } }
    },
    series: [
      {
        type: 'line',
        data: ranks,
        smooth: true,
        symbolSize: 6,
        lineStyle: { width: 2.5, color: '#ef4444' },
        itemStyle: { color: '#ef4444' },
        areaStyle: {
          color: new echarts.graphic.LinearGradient(0, 0, 0, 1, [
            { offset: 0, color: 'rgba(239,68,68,0.22)' },
            { offset: 1, color: 'rgba(239,68,68,0.02)' }
          ])
        }
      }
    ]
  })
  rankChart.resize()
}

function renderFlowChart() {
  if (!flowChartRef.value || flowItems.value.length === 0) return
  if (!flowChart) {
    flowChart = echarts.init(flowChartRef.value)
  }
  const dates = flowItems.value.map(i => i.date.slice(5))
  const toWan = (v: number) => Number((v / 1e4).toFixed(0))

  flowChart.setOption({
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 56, right: 20, top: 30, bottom: 26 },
    tooltip: {
      trigger: 'axis',
      axisPointer: { type: 'shadow' }
    },
    xAxis: { type: 'category', data: dates, axisLabel: { fontSize: 11, color: '#64748b' } },
    yAxis: {
      type: 'value',
      axisLabel: { fontSize: 11, color: '#64748b', formatter: '{value}万' },
      splitLine: { lineStyle: { color: '#f1f5f9' } }
    },
    series: [
      {
        name: '主力净流(万)',
        type: 'bar',
        data: flowItems.value.map(i => ({
          value: toWan(i.main_net),
          itemStyle: { color: i.main_net >= 0 ? '#ef4444' : '#10b981' }
        })),
        barMaxWidth: 20
      },
      {
        name: '超大单(万)',
        type: 'line',
        smooth: true,
        symbolSize: 5,
        data: flowItems.value.map(i => toWan(i.super_large_net)),
        lineStyle: { width: 2, color: '#f59e0b' },
        itemStyle: { color: '#f59e0b' }
      },
      {
        name: '散户净流(万)',
        type: 'line',
        smooth: true,
        symbolSize: 4,
        data: flowItems.value.map(i => toWan(i.small_net)),
        lineStyle: { width: 1.5, type: 'dashed', color: '#6366f1' },
        itemStyle: { color: '#6366f1' }
      }
    ]
  })
  flowChart.resize()
}

function renderFinChart() {
  const trend = financials.value?.income_trend || []
  if (!finChartRef.value || trend.length === 0) return
  if (!finChart) {
    finChart = echarts.init(finChartRef.value)
  }
  const labels = trend.map(t => t.label)
  const toYi = (v?: number | null) => (v != null ? Number((v / 1e8).toFixed(2)) : null)

  finChart.setOption({
    legend: { top: 0, textStyle: { fontSize: 11 } },
    grid: { left: 54, right: 20, top: 30, bottom: 26 },
    tooltip: { trigger: 'axis', axisPointer: { type: 'shadow' } },
    xAxis: { type: 'category', data: labels, axisLabel: { fontSize: 11, color: '#64748b' } },
    yAxis: {
      type: 'value',
      axisLabel: { fontSize: 11, color: '#64748b', formatter: '{value}亿' },
      splitLine: { lineStyle: { color: '#f1f5f9' } }
    },
    series: [
      {
        name: '营业收入(亿)',
        type: 'bar',
        barMaxWidth: 26,
        data: trend.map(t => toYi(t.operating_income)),
        itemStyle: { color: '#3b82f6', borderRadius: [4, 4, 0, 0] }
      },
      {
        name: '归母净利润(亿)',
        type: 'bar',
        barMaxWidth: 26,
        data: trend.map(t => {
          const val = toYi(t.parent_net_profit)
          return {
            value: val,
            itemStyle: { color: (val ?? 0) >= 0 ? '#ef4444' : '#10b981', borderRadius: [4, 4, 0, 0] }
          }
        })
      }
    ]
  })
  finChart.resize()
}

async function loadCapitalFlow() {
  if (!props.stockCode) return
  flowLoading.value = true
  try {
    flowData.value = await getStockCapitalFlow(props.stockCode, 15)
    await nextTick()
    renderFlowChart()
  } catch {
    flowData.value = null
  } finally {
    flowLoading.value = false
  }
}

async function loadFinancials(force = false) {
  if (!props.stockCode) return
  finLoading.value = true
  try {
    financials.value = await getStockFinancialsBundle(props.stockCode, { period: finPeriod.value, force })
    await nextTick()
    renderFinChart()
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '获取财务体检数据失败')
  } finally {
    finLoading.value = false
  }
}

function handleTabChange(name: string | number) {
  if (name === 'rank_trend') {
    nextTick(() => renderRankChart())
  } else if (name === 'capital_flow') {
    if (!flowData.value) void loadCapitalFlow()
    else nextTick(() => renderFlowChart())
  } else if (name === 'financials') {
    if (!financials.value) void loadFinancials(false)
    else nextTick(() => renderFinChart())
  }
}

async function loadIntel(force = false) {
  if (!props.stockCode) return
  loading.value = true
  loadError.value = ''
  expandedSeq.value = ''
  flowData.value = null
  financials.value = null
  try {
    bundle.value = await getStockIntelBundle(props.stockCode, { force })
    if (activeTab.value === 'rank_trend') {
      await nextTick()
      renderRankChart()
    } else if (activeTab.value === 'capital_flow') {
      void loadCapitalFlow()
    } else if (activeTab.value === 'financials') {
      void loadFinancials(force)
    }
  } catch (err: any) {
    loadError.value = err?.response?.data?.detail || '暂未获取到同花顺情报档案'
  } finally {
    loading.value = false
  }
}

watch(
  () => props.stockCode,
  code => {
    if (code) void loadIntel(false)
  },
  { immediate: true }
)

onUnmounted(() => {
  rankChart?.dispose()
  rankChart = null
  flowChart?.dispose()
  flowChart = null
  finChart?.dispose()
  finChart = null
})
</script>

<style lang="scss" scoped>
.intel-panel {
  background: #fff;
  border: 1px solid #e5eaf3;
  border-radius: 8px;
  box-shadow: 0 1px 2px rgba(15, 23, 42, 0.04);
  overflow: hidden;
}

.intel-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 12px 14px;
  border-bottom: 1px solid #edf1f7;

  .intel-title {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;

    h3 {
      margin: 0;
      font-size: 15px;
      color: #111827;
    }
  }
}

.intel-tabs {
  padding: 4px 14px 14px;
}

.split-grid {
  display: grid;
  grid-template-columns: minmax(260px, 1fr) minmax(360px, 1.35fr);
  gap: 14px;
}

.sub-box {
  border: 1px solid #f1f5f9;
  border-radius: 8px;
  padding: 12px;
  background: #fafcff;

  .sub-title {
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 13px;
    font-weight: 600;
    color: #1e293b;
    margin-bottom: 10px;
  }
}

.anomaly-card {
  padding: 8px 10px;
  background: #fff;
  border: 1px solid #e2e8f0;
  border-radius: 6px;
  margin-bottom: 8px;

  .anomaly-head {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
    margin-bottom: 6px;
  }

  .kw-pills {
    display: flex;
    gap: 4px;
    flex-wrap: wrap;
  }

  .anomaly-text {
    margin: 0;
    font-size: 13px;
    line-height: 1.55;
    color: #334155;
  }
}

.seat-card {
  background: #fff;
  border: 1px solid #e2e8f0;
  border-radius: 6px;
  padding: 10px;
  margin-bottom: 8px;

  .seat-meta {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;
    font-size: 12.5px;
    margin-bottom: 8px;
  }

  .seat-reason-tip {
    font-size: 12px;
    color: #475569;
    background: #f8fafc;
    padding: 4px 8px;
    border-radius: 4px;
    margin-bottom: 8px;
  }
}

.dept-columns {
  display: grid;
  grid-template-columns: 1fr 1fr;
  gap: 12px;

  .dept-col-title {
    font-size: 12px;
    font-weight: 600;
    margin-bottom: 6px;
  }

  .dept-line {
    display: flex;
    align-items: flex-start;
    gap: 6px;
    font-size: 12px;
    line-height: 1.5;
    padding: 4px 0;
    border-bottom: 1px dashed #f1f5f9;

    &:last-child {
      border-bottom: none;
    }
  }

  .dept-info {
    display: flex;
    flex-direction: column;
    gap: 2px;
    min-width: 0;
  }

  .dept-name-row {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 4px;
  }

  .dept-amounts {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    font-size: 11.5px;
  }

  .dept-badge {
    flex-shrink: 0;
    font-size: 11px;
    color: #64748b;
    width: 26px;
  }

  .dept-link {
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

.notice-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.notice-item {
  border: 1px solid #edf1f7;
  border-radius: 6px;
  padding: 8px 12px;
  background: #fff;

  &.is-risk {
    border-color: #fecaca;
    background: #fff8f8;
  }

  .notice-main {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }

  .notice-left {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
    min-width: 0;
  }

  .notice-date {
    font-size: 12px;
    color: #64748b;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  }

  .notice-title {
    font-size: 13px;
    color: #111827;
    text-decoration: none;
    font-weight: 500;

    &:hover {
      color: #1677ff;
      text-decoration: underline;
    }
  }

  .notice-ai-box {
    margin-top: 8px;
    padding: 10px 12px;
    border-radius: 6px;
    background: #f8fafc;
    border-left: 3px solid #1677ff;
    font-size: 12.5px;
    line-height: 1.6;

    .ai-sec {
      margin-bottom: 4px;

      &:last-child {
        margin-bottom: 0;
      }
    }
  }
}

.news-list {
  display: flex;
  flex-direction: column;
  gap: 10px;
}

.news-row {
  padding-bottom: 10px;
  border-bottom: 1px dashed #e2e8f0;

  &:last-child {
    border-bottom: none;
    padding-bottom: 0;
  }

  .news-meta {
    display: flex;
    align-items: center;
    gap: 8px;
    margin-bottom: 4px;
  }

  .news-time {
    font-size: 12px;
    color: #64748b;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  }

  .news-title {
    font-size: 13.5px;
    font-weight: 600;
    color: #111827;
    text-decoration: none;

    &:hover {
      color: #1677ff;
      text-decoration: underline;
    }
  }

  .news-summary {
    margin: 4px 0 0;
    font-size: 12.5px;
    color: #475569;
    line-height: 1.5;
  }
}

.rank-summary-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 16px;
  font-size: 13px;
  margin-bottom: 8px;
}

.rank-chart-box {
  width: 100%;
  height: 240px;
}

.fin-toolbar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px;
  margin-bottom: 12px;
}

.metric-cards-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(135px, 1fr));
  gap: 8px;

  .metric-card {
    padding: 8px 10px;
    border-radius: 6px;
    background: #fafcff;
    border: 1px solid #edf0f5;
    font-size: 12px;
    color: #64748b;

    strong {
      display: block;
      margin-top: 3px;
      font-size: 15px;
      color: #111827;
    }

    small {
      display: block;
      margin-top: 2px;
      font-size: 11px;
    }
  }
}

.empty-tip {
  color: #94a3b8;
  font-size: 12.5px;
  padding: 12px 4px;
}

.is-up {
  color: #dc2626;
}

.is-down {
  color: #16a34a;
}

.muted {
  color: #94a3b8;
  font-size: 12px;
}

@media (max-width: 900px) {
  .split-grid,
  .dept-columns {
    grid-template-columns: 1fr;
  }
}
</style>
