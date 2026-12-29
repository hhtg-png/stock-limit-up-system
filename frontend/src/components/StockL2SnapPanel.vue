<template>
  <section id="stock-l2" class="l2-panel">
    <div class="l2-header">
      <div class="l2-title">
        <h3>L2 四维全景、全天大单与盘中时间机器</h3>
        <el-tag
          size="small"
          :type="status?.online ? 'success' : status?.configured ? 'warning' : 'info'"
          effect="light"
        >
          {{ statusBadgeText }}
        </el-tag>
        <el-tag v-if="status?.online && status.wine_rss_mb" size="small" type="info" effect="plain">
          容器 {{ Math.round(status.wine_rss_mb) }}MB
        </el-tag>
        <el-tag v-if="timelineData && timelineData.count > 0" size="small" type="warning" effect="plain">
          今日归档 {{ timelineData.count }} 帧
        </el-tag>
      </div>

      <div class="l2-actions">
        <el-button
          type="primary"
          size="small"
          :loading="panoLoading"
          :disabled="status !== null && !status.online"
          @click="runPanorama(true, true)"
        >
          一键四维连拍
        </el-button>
        <el-button
          size="small"
          :loading="archiveLoading"
          :disabled="status !== null && !status.online"
          @click="captureManualTimeline"
        >
          定格到时间轴
        </el-button>
        <el-button
          size="small"
          :loading="packetLoading"
          @click="copyAiPacket"
        >
          复制 AI 诊断包
        </el-button>
      </div>
    </div>

    <div v-if="errorMsg" class="l2-alert">
      <el-alert type="warning" :closable="false" :title="errorMsg" show-icon />
    </div>

    <el-tabs v-model="activeTab" class="l2-tabs" @tab-change="handleTabChange">
      <!-- Tab 1: L2 四维全景抓拍 -->
      <el-tab-pane label="L2 四维全景抓拍" name="panorama">
        <div class="l2-subbar">
          <el-radio-group v-model="selectedView" size="small" @change="onViewChange">
            <el-radio-button value="overview">全景主图 (资金博弈+十档+大委托)</el-radio-button>
            <el-radio-button value="jgjs">净挂净撤脉冲</el-radio-button>
            <el-radio-button value="price_vol">F2 全天分价表</el-radio-button>
            <el-radio-button value="orderbook">十档+50笔队列</el-radio-button>
            <el-radio-button value="big_entrust">大委托≥100万</el-radio-button>
            <el-radio-button value="deals">逐笔指标区</el-radio-button>
          </el-radio-group>
          <span v-if="panoMeta" class="l2-meta-chip">
            连拍 {{ (panoMeta.latency_ms / 1000).toFixed(2) }}s · {{ panoMeta.captured_at }}
          </span>
        </div>

        <div v-if="!currentImageUrl && !snapLoading && !panoLoading" class="l2-placeholder">
          <div class="l2-placeholder-title">
            点击「一键四维连拍」，3.5 秒内自动连拍 3 张无损 1080P 真 L2 视角（并自动归档 1 帧到时间轴）
          </div>
          <p class="l2-placeholder-desc">
            包含：① <strong>全景主图</strong>（分时 + 资金博弈超/大/中/小单曲线 + 十档盘口 + 前50笔队列 ≥500手紫字 + 底部6栏逐笔委托 ≥100万含买/卖/撤单）；
            ② <strong>净挂净撤</strong>（全天挂单增量与撤单脉冲）；
            ③ <strong>F2 全天分价表</strong>（全天每个价位的成交占比与主动竞买率）。
          </p>
        </div>

        <div
          v-else
          class="l2-image-stage"
          v-loading="snapLoading || panoLoading"
          element-loading-text="正在云端切票连拍真 L2 四维全景..."
        >
          <div v-if="currentWindowTitle" class="l2-verify-bar">
            <span>防串票窗口校验：<strong>{{ currentWindowTitle }}</strong></span>
            <span class="l2-zoom-tip">点击图片可放大查看全分辨率细节</span>
          </div>
          <el-image
            v-if="currentImageUrl"
            :src="currentImageUrl"
            :preview-src-list="previewList"
            fit="contain"
            class="l2-preview-img"
          />
        </div>
      </el-tab-pane>

      <!-- Tab 2: 全天大单分时拆解 (09:25-15:00) -->
      <el-tab-pane label="全天大单分时拆解 (09:25-15:00)" name="big_ticks">
        <div class="l2-subbar">
          <div class="l2-subbar-left">
            <span class="l2-label">大单门槛：</span>
            <el-radio-group v-model="minWan" size="small" @change="loadBigTicks(true)">
              <el-radio-button :value="100">≥100万</el-radio-button>
              <el-radio-button :value="200">≥200万</el-radio-button>
              <el-radio-button :value="500">≥500万</el-radio-button>
            </el-radio-group>
            <el-radio-group v-model="tickSortMode" size="small" style="margin-left: 8px">
              <el-radio-button value="top">按金额 TOP40</el-radio-button>
              <el-radio-button value="chrono">按时间顺排</el-radio-button>
            </el-radio-group>
          </div>
          <el-button size="small" :loading="bigTicksLoading" @click="loadBigTicks(true)">刷新全天分笔</el-button>
        </div>

        <div v-loading="bigTicksLoading" class="big-ticks-wrap">
          <template v-if="bigTicksData">
            <div class="big-summary-strip">
              <span>全天总分笔 <strong>{{ bigTicksData.total_ticks }}</strong> 笔（{{ bigTicksData.first_time || '-' }} ~ {{ bigTicksData.last_time || '-' }}）</span>
              <span>≥{{ bigTicksData.min_amount_wan }}万共 <strong>{{ bigTicksData.big_count }}</strong> 笔</span>
              <span>大单主买 <strong class="is-up">{{ fmtWan(bigTicksData.total_buy_wan) }}</strong></span>
              <span>大单主卖 <strong class="is-down">{{ fmtWan(bigTicksData.total_sell_wan) }}</strong></span>
              <span>大单净额 <strong :class="bigTicksData.total_net_wan >= 0 ? 'is-up' : 'is-down'">{{ fmtSignedWan(bigTicksData.total_net_wan) }}</strong></span>
            </div>

            <!-- 4时段拆解卡片 -->
            <div class="session-grid">
              <div v-for="s in bigTicksData.sessions" :key="s.key" class="session-card">
                <div class="session-head">
                  <strong>{{ s.label }}</strong>
                  <span class="session-range">{{ s.range }} · {{ s.count }}笔</span>
                </div>
                <div class="session-metrics">
                  <span>买 <b class="is-up">{{ fmtWan(s.buy_wan) }}</b></span>
                  <span>卖 <b class="is-down">{{ fmtWan(s.sell_wan) }}</b></span>
                  <span>净 <b :class="s.net_wan >= 0 ? 'is-up' : 'is-down'">{{ fmtSignedWan(s.net_wan) }}</b></span>
                </div>
                <div v-if="s.top_ticks.length" class="session-top-list">
                  <div v-for="(t, i) in s.top_ticks" :key="i" class="session-top-row">
                    <span>{{ t.time }}</span>
                    <span>{{ t.price.toFixed(2) }}</span>
                    <strong :class="t.side === 'B' ? 'is-up' : t.side === 'S' ? 'is-down' : ''">
                      {{ fmtWan(t.amt_wan) }} ({{ t.side_label }})
                    </strong>
                  </div>
                </div>
                <div v-else class="session-empty">该时段无大单</div>
              </div>
            </div>

            <!-- 15秒爆发扫货/砸盘簇 -->
            <div v-if="bigTicksData.burst_clusters.length" class="cluster-box">
              <div class="cluster-title">关键 15 秒爆发扫货 / 集中砸盘簇（≥1,000万）</div>
              <div class="cluster-chips">
                <div
                  v-for="(c, idx) in bigTicksData.burst_clusters.slice(0, 8)"
                  :key="idx"
                  class="cluster-chip"
                  :class="c.side === 'B' ? 'cluster-buy' : 'cluster-sell'"
                >
                  <el-tag size="small" :type="c.side === 'B' ? 'danger' : 'success'" effect="dark">
                    {{ c.side_label }}
                  </el-tag>
                  <span>{{ c.start_time }}~{{ c.end_time }}</span>
                  <strong>{{ fmtWan(c.total_wan) }}</strong>
                  <span>({{ c.total_vol }}手 · {{ c.price_start.toFixed(2) }}→{{ c.price_end.toFixed(2) }})</span>
                </div>
              </div>
            </div>

            <!-- 大单明细表 -->
            <el-table :data="displayedTicks" size="small" max-height="320" stripe class="ticks-table">
              <el-table-column prop="time" label="时间" width="95" />
              <el-table-column label="方向" width="76">
                <template #default="{ row }">
                  <el-tag size="small" :type="row.side === 'B' ? 'danger' : row.side === 'S' ? 'success' : 'info'" effect="plain">
                    {{ row.side_label }}
                  </el-tag>
                </template>
              </el-table-column>
              <el-table-column label="成交价" width="88">
                <template #default="{ row }">{{ row.price.toFixed(2) }}</template>
              </el-table-column>
              <el-table-column label="手数" width="100">
                <template #default="{ row }">{{ row.vol.toLocaleString() }} 手</template>
              </el-table-column>
              <el-table-column label="成交额" min-width="110">
                <template #default="{ row }">
                  <strong :class="row.side === 'B' ? 'is-up' : row.side === 'S' ? 'is-down' : ''">
                    {{ fmtWan(row.amt_wan) }}
                  </strong>
                </template>
              </el-table-column>
            </el-table>
          </template>
          <div v-else class="l2-placeholder">暂无全天分笔大单数据</div>
        </div>
      </el-tab-pane>

      <!-- Tab 3: 盘中 L2 时间轴回放 -->
      <el-tab-pane :label="`盘中 L2 时间轴回放 (${timelineData?.count || 0})`" name="timeline">
        <div class="l2-subbar">
          <div class="l2-subbar-left">
            <span class="l2-label">归档日期：</span>
            <el-select
              v-model="selectedTimelineDate"
              size="small"
              style="width: 145px"
              placeholder="选择日期"
              @change="loadTimeline(selectedTimelineDate)"
            >
              <el-option
                v-for="d in timelineData?.available_dates || []"
                :key="d"
                :label="d"
                :value="d"
              />
            </el-select>
            <el-button size="small" style="margin-left: 8px" @click="loadTimeline(selectedTimelineDate)">刷新列表</el-button>
          </div>
          <el-button
            type="primary"
            size="small"
            :loading="archiveLoading"
            :disabled="status !== null && !status.online"
            @click="captureManualTimeline"
          >
            立即定格当前 L2 盘口
          </el-button>
        </div>

        <div v-loading="timelineLoading">
          <div v-if="!timelineData || timelineData.items.length === 0" class="l2-placeholder">
            <div class="l2-placeholder-title">该交易日暂无 L2 时间机器归档帧</div>
            <p class="l2-placeholder-desc">
              系统将在交易日盘中自动为竞价前 8 强（09:24:15）、自选池（09:35/10:00/10:30/11:25/13:15/14:30/14:57）以及首封/炸板/回封事件自动留档；
              你现在也可以点右上角「立即定格当前 L2 盘口」或「一键四维连拍」即时写入时间轴。
            </p>
          </div>
          <template v-else>
            <div class="timeline-pills">
              <button
                v-for="item in timelineData.items"
                :key="item.id"
                type="button"
                class="timeline-pill"
                :class="{ active: selectedTimelineItem?.id === item.id }"
                @click="selectedTimelineItem = item"
              >
                <span class="pill-time">{{ item.captured_at }}</span>
                <span class="pill-label">{{ item.trigger_label }}</span>
              </button>
            </div>

            <div v-if="selectedTimelineItem" class="l2-image-stage">
              <div class="l2-verify-bar">
                <span>
                  时间轴定格：<strong>{{ selectedTimelineItem.captured_full }}</strong>
                  · {{ selectedTimelineItem.trigger_label }}
                  <template v-if="selectedTimelineItem.window_title"> · {{ selectedTimelineItem.window_title }}</template>
                </span>
                <span class="l2-zoom-tip">点击图片可放大查看全分辨率细节</span>
              </div>
              <el-image
                :src="selectedTimelineItem.image_url"
                :preview-src-list="timelineData.items.map(i => i.image_url)"
                fit="contain"
                class="l2-preview-img"
              />
            </div>
          </template>
        </div>
      </el-tab-pane>
    </el-tabs>

    <div v-if="packetData" class="l2-packet-box">
      <div class="l2-packet-head">
        <span>双源融合 AI 诊断简报（全天分时段大单 + 爆发簇 + 竞价 + 资金流 + 龙虎榜 + L2）</span>
        <el-button link type="primary" size="small" @click="showPacketText = !showPacketText">
          {{ showPacketText ? '收起文本' : '展开文本' }}
        </el-button>
      </div>
      <pre v-if="showPacketText" class="l2-packet-pre">{{ packetData.ai_prompt_markdown }}</pre>
    </div>
  </section>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import {
  captureL2Panorama,
  captureL2TimelineNow,
  fetchL2SnapshotBlob,
  getL2AgentStatus,
  getL2AnalysisPacket,
  getL2FullDayBigTicks,
  getL2Timeline,
  type L2AgentStatus,
  type L2AnalysisPacket,
  type L2FullDayBigOrders,
  type L2PanoramaResponse,
  type L2Region,
  type L2TimelineEntry,
  type L2TimelineResponse
} from '@/api/l2-agent'

const props = defineProps<{
  stockCode: string
  stockName?: string
}>()

const activeTab = ref<'panorama' | 'big_ticks' | 'timeline'>('panorama')
const status = ref<L2AgentStatus | null>(null)
const errorMsg = ref('')

// Tab 1: Panorama & Crop state
type ViewKey = 'overview' | 'jgjs' | 'price_vol' | 'orderbook' | 'big_entrust' | 'deals'
const selectedView = ref<ViewKey>('overview')
const panoLoading = ref(false)
const snapLoading = ref(false)
const panoResult = ref<L2PanoramaResponse | null>(null)
const snapBlobUrl = ref<string | null>(null)
const snapWindowTitle = ref('')

// Tab 2: Full-day big ticks
const minWan = ref(100)
const tickSortMode = ref<'top' | 'chrono'>('top')
const bigTicksLoading = ref(false)
const bigTicksData = ref<L2FullDayBigOrders | null>(null)

// Tab 3: Timeline archive
const timelineLoading = ref(false)
const archiveLoading = ref(false)
const timelineData = ref<L2TimelineResponse | null>(null)
const selectedTimelineDate = ref('')
const selectedTimelineItem = ref<L2TimelineEntry | null>(null)

// Packet
const packetLoading = ref(false)
const packetData = ref<L2AnalysisPacket | null>(null)
const showPacketText = ref(false)

const statusBadgeText = computed(() => {
  if (!status.value) return '检测节点中...'
  if (status.value.online) return '云端 L2 在线'
  if (status.value.configured) return '云端节点离线'
  return '节点未配置'
})

const panoMeta = computed(() => panoResult.value?.meta || null)

const currentImageUrl = computed(() => {
  if (selectedView.value === 'overview' || selectedView.value === 'jgjs' || selectedView.value === 'price_vol') {
    if (panoResult.value?.meta?.view_urls?.[selectedView.value]) {
      return panoResult.value.meta.view_urls[selectedView.value]
    }
  }
  return snapBlobUrl.value
})

const previewList = computed(() => {
  if (panoResult.value?.meta?.view_urls) {
    const urls = panoResult.value.meta.view_urls
    return [urls.overview, urls.jgjs, urls.price_vol]
  }
  return currentImageUrl.value ? [currentImageUrl.value] : []
})

const currentWindowTitle = computed(() => {
  return panoResult.value?.meta?.window_title || snapWindowTitle.value || ''
})

const displayedTicks = computed(() => {
  if (!bigTicksData.value) return []
  return tickSortMode.value === 'top'
    ? bigTicksData.value.top_ticks
    : [...bigTicksData.value.chronological_ticks].reverse()
})

function fmtWan(val: number): string {
  if (Math.abs(val) >= 10000) return `${(val / 10000).toFixed(2)}亿`
  return `${val.toFixed(0)}万`
}

function fmtSignedWan(val: number): string {
  const sign = val > 0 ? '+' : ''
  return `${sign}${fmtWan(val)}`
}

function revokeBlob() {
  if (snapBlobUrl.value) {
    URL.revokeObjectURL(snapBlobUrl.value)
    snapBlobUrl.value = null
  }
}

async function refreshStatus() {
  try {
    status.value = await getL2AgentStatus()
  } catch {
    status.value = { configured: false, online: false, message: '无法查询 L2 节点状态' }
  }
}

async function runPanorama(force = true, saveToTimeline = true) {
  if (!/^\d{6}$/.test(props.stockCode)) {
    ElMessage.warning('仅支持 6 位 A 股代码抓取')
    return
  }
  activeTab.value = 'panorama'
  panoLoading.value = true
  errorMsg.value = ''
  try {
    const res = await captureL2Panorama(props.stockCode, {
      force,
      save_to_timeline: saveToTimeline
    })
    panoResult.value = res
    if (!['overview', 'jgjs', 'price_vol'].includes(selectedView.value)) {
      selectedView.value = 'overview'
    }
    if (res.archived) {
      loadTimeline()
    }
    refreshStatus()
  } catch (err: any) {
    errorMsg.value = err?.response?.data?.detail || err?.message || '四维全景连拍失败'
  } finally {
    panoLoading.value = false
  }
}

async function captureRegionSnap(region: L2Region, force = false) {
  snapLoading.value = true
  errorMsg.value = ''
  try {
    const res = await fetchL2SnapshotBlob(props.stockCode, { region, force })
    revokeBlob()
    snapBlobUrl.value = res.blobUrl
    snapWindowTitle.value = res.windowTitle
  } catch (err: any) {
    errorMsg.value = err?.response?.data?.detail || err?.message || '抓取分区失败'
  } finally {
    snapLoading.value = false
  }
}

function onViewChange() {
  if (selectedView.value === 'overview' || selectedView.value === 'jgjs' || selectedView.value === 'price_vol') {
    if (!panoResult.value) {
      runPanorama(false, false)
    }
  } else {
    captureRegionSnap(selectedView.value, false)
  }
}

async function loadBigTicks(force = false) {
  if (!/^\d{6}$/.test(props.stockCode)) return
  bigTicksLoading.value = true
  try {
    bigTicksData.value = await getL2FullDayBigTicks(props.stockCode, {
      min_wan: minWan.value,
      force
    })
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '获取全天分笔大单失败')
  } finally {
    bigTicksLoading.value = false
  }
}

async function loadTimeline(tradeDate?: string) {
  if (!/^\d{6}$/.test(props.stockCode)) return
  timelineLoading.value = true
  try {
    const res = await getL2Timeline(props.stockCode, tradeDate)
    timelineData.value = res
    selectedTimelineDate.value = res.trade_date
    selectedTimelineItem.value = res.items.length ? res.items[res.items.length - 1] : null
  } catch {
    timelineData.value = null
  } finally {
    timelineLoading.value = false
  }
}

async function captureManualTimeline() {
  if (!/^\d{6}$/.test(props.stockCode)) return
  archiveLoading.value = true
  try {
    const item = await captureL2TimelineNow(props.stockCode, '手动定格')
    ElMessage.success(`已定格 ${item.captured_at} L2 盘口快照到时间轴`)
    await loadTimeline(item.trade_date)
    selectedTimelineItem.value = item
    activeTab.value = 'timeline'
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '定格失败')
  } finally {
    archiveLoading.value = false
  }
}

function handleTabChange(name: string | number) {
  if (name === 'big_ticks' && !bigTicksData.value) {
    loadBigTicks(false)
  } else if (name === 'timeline' && !timelineData.value) {
    loadTimeline()
  }
}

async function copyAiPacket() {
  packetLoading.value = true
  try {
    const data = await getL2AnalysisPacket(props.stockCode, { include_image: false })
    packetData.value = data
    showPacketText.value = true
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(data.ai_prompt_markdown)
      ElMessage.success('已复制全天大单 + L2 双源 AI 诊断数据包')
    } else {
      ElMessage.info('已生成双源诊断简报，请在下方展开复制')
    }
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '生成双源诊断数据包失败')
  } finally {
    packetLoading.value = false
  }
}

watch(
  () => props.stockCode,
  () => {
    revokeBlob()
    panoResult.value = null
    bigTicksData.value = null
    timelineData.value = null
    selectedTimelineItem.value = null
    packetData.value = null
    showPacketText.value = false
    errorMsg.value = ''
    selectedView.value = 'overview'
    loadTimeline()
    if (activeTab.value === 'big_ticks') {
      loadBigTicks(false)
    }
  }
)

onMounted(() => {
  refreshStatus()
  loadTimeline()
})

onUnmounted(() => {
  revokeBlob()
})
</script>

<style scoped>
.l2-panel {
  margin-top: 14px;
  border: 1px solid var(--border-color, #e5e7eb);
  border-radius: 10px;
  background: var(--card-bg, #ffffff);
  overflow: hidden;
}

.l2-header {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 12px 16px;
  border-bottom: 1px solid var(--border-color, #e5e7eb);
}

.l2-title {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}

.l2-title h3 {
  margin: 0;
  font-size: 15px;
  font-weight: 600;
}

.l2-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}

.l2-alert {
  padding: 10px 16px 0;
}

.l2-tabs {
  padding: 6px 16px 14px;
}

.l2-subbar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  margin-bottom: 12px;
}

.l2-subbar-left {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}

.l2-label {
  font-size: 12px;
  opacity: 0.78;
}

.l2-meta-chip {
  font-size: 12px;
  opacity: 0.75;
}

.l2-placeholder {
  padding: 18px 20px;
  border-radius: 8px;
  border: 1px dashed var(--border-color, #cbd5e1);
  background: var(--bg-subtle, rgba(148, 163, 184, 0.08));
}

.l2-placeholder-title {
  font-size: 14px;
  font-weight: 600;
  margin-bottom: 6px;
}

.l2-placeholder-desc {
  margin: 0;
  font-size: 13px;
  line-height: 1.6;
  opacity: 0.85;
}

.l2-image-stage {
  min-height: 220px;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid var(--border-color, #e5e7eb);
  background: #0b0e14;
}

.l2-verify-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 6px 12px;
  font-size: 12px;
  color: #cbd5e1;
  background: #111827;
  border-bottom: 1px solid #1f2937;
}

.l2-zoom-tip {
  color: #94a3b8;
}

.l2-preview-img {
  display: block;
  width: 100%;
  max-height: 640px;
  background: #000;
}

.big-ticks-wrap {
  min-height: 120px;
}

.big-summary-strip {
  display: flex;
  flex-wrap: wrap;
  gap: 14px;
  padding: 10px 12px;
  border-radius: 8px;
  background: var(--bg-subtle, rgba(148, 163, 184, 0.08));
  font-size: 13px;
  margin-bottom: 12px;
}

.session-grid {
  display: grid;
  grid-template-columns: repeat(4, minmax(0, 1fr));
  gap: 10px;
  margin-bottom: 12px;
}

@media (max-width: 1100px) {
  .session-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }
}

@media (max-width: 640px) {
  .session-grid {
    grid-template-columns: 1fr;
  }
}

.session-card {
  border: 1px solid var(--border-color, #e5e7eb);
  border-radius: 8px;
  padding: 10px 12px;
  background: var(--card-bg, #ffffff);
}

.session-head {
  display: flex;
  justify-content: space-between;
  align-items: center;
  font-size: 13px;
  margin-bottom: 6px;
}

.session-range {
  font-size: 11px;
  opacity: 0.7;
}

.session-metrics {
  display: flex;
  justify-content: space-between;
  font-size: 12px;
  padding-bottom: 6px;
  margin-bottom: 6px;
  border-bottom: 1px dashed var(--border-color, #e5e7eb);
}

.session-top-list {
  display: flex;
  flex-direction: column;
  gap: 3px;
  font-size: 12px;
}

.session-top-row {
  display: flex;
  justify-content: space-between;
  gap: 6px;
}

.session-empty {
  font-size: 12px;
  opacity: 0.6;
}

.cluster-box {
  margin-bottom: 12px;
  padding: 10px 12px;
  border-radius: 8px;
  border: 1px solid var(--border-color, #e5e7eb);
  background: var(--bg-subtle, rgba(148, 163, 184, 0.06));
}

.cluster-title {
  font-size: 12px;
  font-weight: 600;
  margin-bottom: 8px;
}

.cluster-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
}

.cluster-chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  border-radius: 6px;
  font-size: 12px;
  border: 1px solid var(--border-color, #e5e7eb);
  background: var(--card-bg, #ffffff);
}

.cluster-buy {
  border-color: rgba(239, 68, 68, 0.35);
}

.cluster-sell {
  border-color: rgba(16, 185, 129, 0.35);
}

.ticks-table {
  width: 100%;
}

.timeline-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 8px;
  margin-bottom: 12px;
}

.timeline-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 6px 12px;
  border-radius: 999px;
  border: 1px solid var(--border-color, #cbd5e1);
  background: var(--card-bg, #ffffff);
  color: inherit;
  cursor: pointer;
  font-size: 12px;
  transition: all 0.15s ease;
}

.timeline-pill:hover {
  border-color: #2563eb;
}

.timeline-pill.active {
  background: #2563eb;
  border-color: #2563eb;
  color: #ffffff;
}

.pill-time {
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}

.l2-packet-box {
  margin: 0 16px 14px;
  border: 1px solid var(--border-color, #e5e7eb);
  border-radius: 8px;
  padding: 10px 12px;
  background: var(--bg-subtle, rgba(148, 163, 184, 0.06));
}

.l2-packet-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 13px;
  font-weight: 500;
}

.l2-packet-pre {
  margin: 8px 0 0;
  padding: 10px 12px;
  border-radius: 6px;
  background: rgba(15, 23, 42, 0.06);
  font-size: 12px;
  line-height: 1.6;
  white-space: pre-wrap;
  word-break: break-word;
}

.is-up {
  color: #dc2626;
}

.is-down {
  color: #16a34a;
}
</style>
