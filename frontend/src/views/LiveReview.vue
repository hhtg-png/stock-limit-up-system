<template>
  <div class="live-review-page">
    <div class="toolbar">
      <div class="toolbar-title">
        <h3>直播复盘</h3>
        <el-tag v-if="totalCount > 0" size="small" type="info" effect="plain">
          共 {{ totalCount }} 期
        </el-tag>
      </div>
      <div class="toolbar-actions">
        <el-select
          v-model="selectedAnchor"
          placeholder="选择主播"
          clearable
          class="anchor-select"
          @change="handleAnchorChange"
        >
          <el-option
            v-for="item in anchorOptions"
            :key="item.anchor_name"
            :label="`${item.anchor_name} (${item.count})`"
            :value="item.anchor_name"
          />
        </el-select>
        <el-input
          v-model="searchKeyword"
          class="search-input"
          clearable
          placeholder="搜索观点/板块/个股/关键词"
          :prefix-icon="Search"
          @keyup.enter="loadList"
          @clear="loadList"
        />
        <el-button :icon="Search" :loading="loading" @click="loadList">搜索</el-button>
        <el-button :icon="Refresh" :loading="loading" @click="refreshAll">刷新</el-button>
        <el-button
          v-if="activeItem"
          :icon="CopyDocument"
          plain
          @click="copyMarkdown"
        >
          复制复盘
        </el-button>
      </div>
    </div>

    <div v-loading="loading" class="content-layout">
      <!-- 左侧历史列表 -->
      <aside class="history-panel">
        <div class="panel-header">
          <span>复盘记录</span>
          <span class="panel-sub">{{ items.length }} 条</span>
        </div>
        <div v-if="items.length === 0" class="empty-list">
          <el-empty description="暂无直播复盘记录" :image-size="72" />
        </div>
        <div v-else class="history-list">
          <div
            v-for="item in items"
            :key="item.id"
            class="history-item"
            :class="{ active: activeItem?.id === item.id }"
            @click="selectItem(item)"
          >
            <div class="history-item-top">
              <span class="history-date">{{ item.live_date }}</span>
              <el-tag size="small" effect="plain">{{ item.anchor_name }}</el-tag>
            </div>
            <div class="history-title">{{ item.title || `${item.live_date} 直播复盘` }}</div>
            <div v-if="item.overview" class="history-overview">{{ item.overview }}</div>
          </div>
        </div>
      </aside>

      <!-- 右侧详情 -->
      <section class="detail-panel">
        <div v-if="!activeItem" class="detail-empty">
          <el-empty description="选择左侧日期查看直播复盘，或等待本地反重力定时同步" :image-size="100" />
        </div>

        <template v-else>
          <el-card shadow="never" class="hero-card">
            <div class="hero-header">
              <div>
                <div class="hero-meta">
                  <el-tag type="primary" effect="dark">{{ activeItem.anchor_name }}</el-tag>
                  <el-tag type="info" effect="plain">{{ activeItem.live_date }}</el-tag>
                  <span v-if="activeItem.transcript_chars > 0" class="meta-text">
                    原文字数 {{ activeItem.transcript_chars.toLocaleString() }}
                  </span>
                  <span v-if="activeItem.source_files.length > 0" class="meta-text">
                    分片 {{ activeItem.source_files.length }} 个
                  </span>
                  <span v-if="activeItem.updated_at" class="meta-text">
                    更新于 {{ formatDateTime(activeItem.updated_at) }}
                  </span>
                </div>
                <h2 class="hero-title">{{ activeItem.title }}</h2>
              </div>
              <el-radio-group v-model="viewMode" size="small">
                <el-radio-button value="structured">结构化视图</el-radio-button>
                <el-radio-button value="markdown">完整正文</el-radio-button>
              </el-radio-group>
            </div>

            <div v-if="activeItem.overview" class="overview-banner">
              <span class="overview-label">核心总览</span>
              <p class="overview-text">{{ activeItem.overview }}</p>
            </div>
          </el-card>

          <template v-if="viewMode === 'structured'">
            <div class="insight-grid">
              <el-card v-if="activeItem.index_view" shadow="never" class="insight-card">
                <template #header>
                  <div class="card-title">📈 大盘 / 指数观点</div>
                </template>
                <div class="pre-text">{{ activeItem.index_view }}</div>
              </el-card>

              <el-card v-if="activeItem.sentiment_view" shadow="never" class="insight-card">
                <template #header>
                  <div class="card-title">🔥 市场情绪判断</div>
                </template>
                <div class="pre-text">{{ activeItem.sentiment_view }}</div>
              </el-card>

              <el-card v-if="activeItem.next_day_plan" shadow="never" class="insight-card">
                <template #header>
                  <div class="card-title">🧭 次日预判与思路</div>
                </template>
                <div class="pre-text">{{ activeItem.next_day_plan }}</div>
              </el-card>

              <el-card v-if="activeItem.risk_warning" shadow="never" class="insight-card risk-card">
                <template #header>
                  <div class="card-title">⚠️ 风险提示</div>
                </template>
                <div class="pre-text">{{ activeItem.risk_warning }}</div>
              </el-card>
            </div>

            <!-- 板块点评 -->
            <el-card v-if="activeItem.sectors.length > 0" shadow="never" class="section-card">
              <template #header>
                <div class="card-title">🧩 板块与题材点评 ({{ activeItem.sectors.length }})</div>
              </template>
              <div class="sector-grid">
                <div v-for="(sec, idx) in activeItem.sectors" :key="`${sec.name}-${idx}`" class="sector-item">
                  <div class="sector-head">
                    <span class="sector-name">{{ sec.name }}</span>
                    <el-tag :type="attitudeTagType(sec.attitude)" size="small" effect="light">
                      {{ sec.attitude || '中性' }}
                    </el-tag>
                  </div>
                  <p v-if="sec.summary" class="sector-summary">{{ sec.summary }}</p>
                  <div v-if="sec.stocks && sec.stocks.length > 0" class="sector-stocks">
                    <el-tag
                      v-for="stock in sec.stocks"
                      :key="stock"
                      size="small"
                      type="info"
                      effect="plain"
                    >
                      {{ stock }}
                    </el-tag>
                  </div>
                </div>
              </div>
            </el-card>

            <!-- 个股点评 -->
            <el-card v-if="activeItem.stocks.length > 0" shadow="never" class="section-card">
              <template #header>
                <div class="card-header-flex">
                  <div class="card-title">🎯 重点个股点评 ({{ activeItem.stocks.length }})</div>
                  <el-button
                    size="small"
                    type="primary"
                    plain
                    :loading="checkingNextDay"
                    @click="handleCheckNextDay"
                  >
                    次日行情验证
                  </el-button>
                </div>
              </template>
              <el-table :data="activeItem.stocks" size="small" stripe>
                <el-table-column prop="name" label="个股" width="180">
                  <template #default="{ row }">
                    <div class="stock-link-cell">
                      <el-icon
                        v-if="row.code && /^\d{6}$/.test(row.code)"
                        class="star-btn"
                        :class="{ starred: watchlistStore.has(row.code) }"
                        @click.stop="toggleStar(row.code, row.name)"
                      >
                        <StarFilled v-if="watchlistStore.has(row.code)" />
                        <Star v-else />
                      </el-icon>
                      <a
                        v-if="row.code && /^\d{6}$/.test(row.code)"
                        class="stock-name stock-link"
                        @click="goStock(row.code)"
                      >
                        {{ row.name }}
                      </a>
                      <span v-else class="stock-name">{{ row.name }}</span>
                      <span v-if="row.code" class="stock-code">{{ row.code }}</span>
                    </div>
                  </template>
                </el-table-column>
                <el-table-column prop="attitude" label="态度" width="90">
                  <template #default="{ row }">
                    <el-tag :type="attitudeTagType(row.attitude)" size="small">
                      {{ row.attitude || '中性' }}
                    </el-tag>
                  </template>
                </el-table-column>
                <el-table-column v-if="hasNextDayResults" label="次日实盘验证" width="145" align="right">
                  <template #default="{ row }">
                    <template v-if="row.code && nextDayResults[row.code]">
                      <div v-if="nextDayResults[row.code].status === 'verified'" class="verify-cell">
                        <span :class="verifyPctClass(nextDayResults[row.code].next_change_pct)">
                          {{ formatVerifyPct(nextDayResults[row.code].next_change_pct) }}
                        </span>
                        <el-tag
                          v-if="nextDayResults[row.code].is_limit_up"
                          size="small"
                          type="danger"
                          effect="dark"
                        >
                          涨停
                        </el-tag>
                        <span class="verify-date">{{ nextDayResults[row.code].next_trade_date?.slice(5) }}</span>
                      </div>
                      <span v-else class="muted">待开盘</span>
                    </template>
                    <span v-else class="muted">—</span>
                  </template>
                </el-table-column>
                <el-table-column prop="summary" label="点评要点" />
              </el-table>
            </el-card>

            <!-- 金句摘录 -->
            <el-card v-if="activeItem.key_quotes.length > 0" shadow="never" class="section-card">
              <template #header>
                <div class="card-title">💬 关键原话摘录</div>
              </template>
              <ul class="quote-list">
                <li v-for="(q, idx) in activeItem.key_quotes" :key="idx">{{ q }}</li>
              </ul>
            </el-card>

            <!-- 源文件 -->
            <el-card v-if="activeItem.source_files.length > 0" shadow="never" class="section-card">
              <template #header>
                <div class="card-title">📁 关联转写文件</div>
              </template>
              <div class="source-files">
                <el-tag v-for="file in activeItem.source_files" :key="file" size="small" type="info" effect="plain">
                  {{ file }}
                </el-tag>
              </div>
            </el-card>
          </template>

          <el-card v-else shadow="never" class="section-card">
            <template #header>
              <div class="card-title">📝 完整复盘正文</div>
            </template>
            <pre class="markdown-body">{{ activeItem.raw_markdown || buildFallbackMarkdown(activeItem) }}</pre>
          </el-card>
        </template>
      </section>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { CopyDocument, Refresh, Search, Star, StarFilled } from '@element-plus/icons-vue'
import dayjs from 'dayjs'
import {
  checkLiveReviewNextDay,
  getLiveReviewAnchors,
  getLiveReviewList,
  type LiveReviewNextDayResult
} from '@/api/live-reviews'
import { useWatchlistStore } from '@/stores/watchlist'
import type { LiveReviewAnchorStat, LiveReviewItem } from '@/types/live-review'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const loading = ref(false)
const anchorOptions = ref<LiveReviewAnchorStat[]>([])
const selectedAnchor = ref<string>('')
const searchKeyword = ref('')
const items = ref<LiveReviewItem[]>([])
const totalCount = ref(0)
const activeItem = ref<LiveReviewItem | null>(null)
const viewMode = ref<'structured' | 'markdown'>('structured')
const checkingNextDay = ref(false)
const nextDayResults = ref<Record<string, LiveReviewNextDayResult>>({})
const hasNextDayResults = computed(() => Object.keys(nextDayResults.value).length > 0)

const formatVerifyPct = (val?: number | null) => {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

const verifyPctClass = (val?: number | null) => {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'verify-up' : 'verify-down'
}

const handleCheckNextDay = async () => {
  if (!activeItem.value) return
  checkingNextDay.value = true
  try {
    const res = await checkLiveReviewNextDay(activeItem.value.live_date, activeItem.value.anchor_name)
    nextDayResults.value = res.results || {}
    const count = Object.keys(nextDayResults.value).length
    if (count === 0) {
      ElMessage.info('本期点评个股未包含 6 位股票代码，无法自动匹配行情')
    } else {
      ElMessage.success(`已完成 ${count} 只个股的次日实盘验证`)
    }
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '次日行情验证失败')
  } finally {
    checkingNextDay.value = false
  }
}

const formatDateTime = (val?: string | null) => {
  if (!val) return ''
  return dayjs(val).format('YYYY-MM-DD HH:mm')
}

const attitudeTagType = (attitude?: string): 'danger' | 'success' | 'warning' | 'info' => {
  const text = (attitude || '').trim()
  if (text.includes('看多') || text.includes('积极') || text.includes('强势') || text.includes('机会')) {
    return 'danger'
  }
  if (text.includes('看空') || text.includes('回避') || text.includes('谨慎') || text.includes('风险')) {
    return 'success'
  }
  if (text.includes('分歧') || text.includes('观察') || text.includes('震荡')) {
    return 'warning'
  }
  return 'info'
}

const buildFallbackMarkdown = (item: LiveReviewItem) => {
  const parts = [
    `# ${item.title || `${item.anchor_name} ${item.live_date} 直播复盘`}`,
    item.overview ? `\n## 核心总览\n${item.overview}` : '',
    item.index_view ? `\n## 大盘 / 指数观点\n${item.index_view}` : '',
    item.sentiment_view ? `\n## 市场情绪判断\n${item.sentiment_view}` : '',
    item.next_day_plan ? `\n## 次日预判与思路\n${item.next_day_plan}` : '',
    item.risk_warning ? `\n## 风险提示\n${item.risk_warning}` : ''
  ]
  return parts.filter(Boolean).join('\n')
}

const loadAnchors = async () => {
  try {
    const res = await getLiveReviewAnchors()
    anchorOptions.value = res.items || []
  } catch (err) {
    console.error('Failed to load live review anchors', err)
  }
}

const loadList = async () => {
  loading.value = true
  try {
    const res = await getLiveReviewList({
      anchor_name: selectedAnchor.value || undefined,
      keyword: searchKeyword.value.trim() || undefined,
      limit: 100
    })
    items.value = res.items || []
    totalCount.value = res.total || 0
    if (items.value.length === 0) {
      activeItem.value = null
    } else if (!activeItem.value || !items.value.some(i => i.id === activeItem.value?.id)) {
      activeItem.value = items.value[0]
    }
  } catch (err) {
    console.error('Failed to load live review list', err)
    ElMessage.error('加载直播复盘失败')
  } finally {
    loading.value = false
  }
}

const refreshAll = async () => {
  await Promise.all([loadAnchors(), loadList()])
}

const handleAnchorChange = () => {
  loadList()
}

const selectItem = (item: LiveReviewItem) => {
  activeItem.value = item
  nextDayResults.value = {}
}

const goStock = (code: string) => {
  router.push(`/stock/${code}`)
}

const toggleStar = async (code: string, name: string) => {
  try {
    const added = await watchlistStore.toggle(code, name, 'live-review')
    ElMessage.success(added ? `已收藏 ${name}` : `已取消收藏 ${name}`)
  } catch {
    ElMessage.error('更新自选失败')
  }
}

const copyMarkdown = async () => {
  if (!activeItem.value) return
  const text = activeItem.value.raw_markdown || buildFallbackMarkdown(activeItem.value)
  try {
    await navigator.clipboard.writeText(text)
    ElMessage.success('已复制复盘内容')
  } catch {
    ElMessage.warning('浏览器不支持直接复制，请切换到“完整正文”手动复制')
  }
}

onMounted(() => {
  watchlistStore.ensureLoaded()
  refreshAll()
})
</script>

<style lang="scss" scoped>
.live-review-page {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 12px;
  padding: 12px 16px;
  background: #fff;
  border-radius: 8px;

  .toolbar-title {
    display: flex;
    align-items: center;
    gap: 10px;

    h3 {
      margin: 0;
      font-size: 16px;
      font-weight: 600;
      color: #1f2937;
    }
  }

  .toolbar-actions {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;

    .anchor-select {
      width: 170px;
    }

    .search-input {
      width: 240px;
    }
  }
}

.content-layout {
  display: grid;
  grid-template-columns: 300px minmax(0, 1fr);
  gap: 14px;
  align-items: start;
}

.history-panel {
  background: #fff;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid #edf0f5;

  .panel-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 12px 14px;
    font-size: 14px;
    font-weight: 600;
    color: #1f2937;
    border-bottom: 1px solid #f0f2f5;

    .panel-sub {
      font-size: 12px;
      font-weight: 400;
      color: #6b7280;
    }
  }

  .history-list {
    max-height: calc(100vh - 220px);
    overflow-y: auto;
    padding: 8px;
    display: flex;
    flex-direction: column;
    gap: 8px;
  }

  .history-item {
    padding: 10px 12px;
    border-radius: 8px;
    border: 1px solid #eef0f4;
    cursor: pointer;
    transition: all 0.18s ease;
    background: #fafbfc;

    &:hover {
      border-color: #93c5fd;
      background: #f5f9ff;
    }

    &.active {
      border-color: #1890ff;
      background: #e6f4ff;
    }

    .history-item-top {
      display: flex;
      align-items: center;
      justify-content: space-between;
      margin-bottom: 6px;
    }

    .history-date {
      font-size: 13px;
      font-weight: 600;
      color: #111827;
    }

    .history-title {
      font-size: 13px;
      font-weight: 500;
      color: #1f2937;
      margin-bottom: 4px;
      line-height: 1.4;
    }

    .history-overview {
      font-size: 12px;
      color: #6b7280;
      line-height: 1.45;
      display: -webkit-box;
      -webkit-line-clamp: 2;
      -webkit-box-orient: vertical;
      overflow: hidden;
    }
  }
}

.detail-panel {
  display: flex;
  flex-direction: column;
  gap: 14px;
  min-width: 0;
}

.detail-empty {
  background: #fff;
  border-radius: 8px;
  padding: 48px 16px;
}

.hero-card {
  border-radius: 8px;

  .hero-header {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 12px;
  }

  .hero-meta {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    margin-bottom: 8px;

    .meta-text {
      font-size: 12px;
      color: #6b7280;
    }
  }

  .hero-title {
    margin: 0;
    font-size: 19px;
    font-weight: 600;
    color: #111827;
    line-height: 1.35;
  }

  .overview-banner {
    margin-top: 14px;
    padding: 12px 14px;
    border-radius: 8px;
    background: #f0f7ff;
    border-left: 4px solid #1890ff;

    .overview-label {
      display: inline-block;
      font-size: 12px;
      font-weight: 600;
      color: #1677ff;
      margin-bottom: 4px;
    }

    .overview-text {
      margin: 0;
      font-size: 14px;
      color: #1f2937;
      line-height: 1.65;
      white-space: pre-wrap;
    }
  }
}

.insight-grid {
  display: grid;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: 14px;
}

.insight-card,
.section-card {
  border-radius: 8px;

  .card-header-flex {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }

  .card-title {
    font-size: 14px;
    font-weight: 600;
    color: #1f2937;
  }
}

.verify-cell {
  display: inline-flex;
  align-items: center;
  justify-content: flex-end;
  gap: 5px;
}

.verify-up {
  color: #ef4444;
  font-weight: 600;
}

.verify-down {
  color: #10b981;
  font-weight: 600;
}

.verify-date {
  font-size: 11px;
  color: #94a3b8;
}

.muted {
  color: #94a3b8;
  font-size: 12px;
}

.risk-card {
  border-color: #fde68a;
}

.pre-text {
  font-size: 13.5px;
  color: #374151;
  line-height: 1.7;
  white-space: pre-wrap;
}

.sector-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(260px, 1fr));
  gap: 12px;
}

.sector-item {
  padding: 12px;
  border-radius: 8px;
  background: #f9fafb;
  border: 1px solid #edf0f5;

  .sector-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    margin-bottom: 6px;
  }

  .sector-name {
    font-size: 14px;
    font-weight: 600;
    color: #111827;
  }

  .sector-summary {
    margin: 0 0 8px;
    font-size: 13px;
    color: #4b5563;
    line-height: 1.55;
  }

  .sector-stocks {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }
}

.stock-link-cell {
  display: inline-flex;
  align-items: center;
  gap: 5px;

  .star-btn {
    font-size: 14px;
    color: #cbd5e1;
    cursor: pointer;

    &.starred,
    &:hover {
      color: #f59e0b;
    }
  }

  .stock-link {
    color: #1677ff;
    cursor: pointer;

    &:hover {
      text-decoration: underline;
    }
  }
}

.stock-name {
  font-weight: 600;
  color: #111827;
}

.stock-code {
  margin-left: 6px;
  font-size: 12px;
  color: #6b7280;
}

.quote-list {
  margin: 0;
  padding-left: 18px;
  display: flex;
  flex-direction: column;
  gap: 8px;

  li {
    font-size: 13.5px;
    color: #374151;
    line-height: 1.6;
  }
}

.source-files {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.markdown-body {
  margin: 0;
  font-family: inherit;
  font-size: 13.5px;
  color: #1f2937;
  line-height: 1.75;
  white-space: pre-wrap;
  word-break: break-word;
}

@media (max-width: 960px) {
  .content-layout {
    grid-template-columns: 1fr;
  }

  .history-panel .history-list {
    max-height: 240px;
  }

  .insight-grid {
    grid-template-columns: 1fr;
  }
}

@media (max-width: 767px) {
  .toolbar .toolbar-actions {
    width: 100%;

    .anchor-select,
    .search-input {
      width: 100%;
    }
  }
}
</style>
