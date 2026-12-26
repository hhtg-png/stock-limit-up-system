<template>
  <div class="watchlist-page" v-loading="loading">
    <div class="toolbar">
      <div class="toolbar-left">
        <h3>自选观察池</h3>
        <el-tag size="small" type="info" effect="plain">共 {{ items.length }} 只</el-tag>
        <el-radio-group v-model="selectedGroup" size="small" @change="loadQuotes">
          <el-radio-button value="">全部</el-radio-button>
          <el-radio-button value="明日核心">明日核心</el-radio-button>
          <el-radio-button value="趋势波段">趋势波段</el-radio-button>
          <el-radio-button value="观察跟踪">观察跟踪</el-radio-button>
        </el-radio-group>
      </div>
      <div class="toolbar-right">
        <el-input
          v-model="quickCode"
          size="small"
          class="quick-code-input"
          placeholder="输入6位代码快速添加"
          maxlength="6"
          clearable
          @keyup.enter="handleQuickAdd"
        />
        <el-button size="small" type="primary" :icon="Plus" @click="handleQuickAdd">添加</el-button>
        <el-button
          size="small"
          type="warning"
          plain
          :icon="Warning"
          :loading="scanningNotices"
          :disabled="items.length === 0"
          @click="handleNoticeScan"
        >
          一键公告扫雷
        </el-button>
        <el-button size="small" :icon="Refresh" :loading="loading" @click="loadQuotes">刷新行情</el-button>
      </div>
    </div>

    <!-- 自选动态脉冲条（盘中异动 + 龙虎榜 + 竞价机会） -->
    <div
      v-if="pulse && (pulse.lhb_hits.length > 0 || pulse.auction_hits.length > 0 || pulse.anomalies.length > 0)"
      class="pulse-panel"
    >
      <div class="pulse-head">
        <strong>自选股实时异动与资金动态</strong>
        <el-tag v-if="pulse.trade_date" size="small" type="info" effect="plain">{{ pulse.trade_date }}</el-tag>
        <el-tag v-if="pulse.lhb_hits.length > 0" size="small" type="primary" effect="light">
          龙虎榜 {{ pulse.lhb_hits.length }} 只
        </el-tag>
        <el-tag v-if="pulse.auction_hits.length > 0" size="small" type="danger" effect="light">
          竞价异动 {{ pulse.auction_hits.length }} 只
        </el-tag>
        <el-tag v-if="pulse.anomalies.length > 0" size="small" type="warning" effect="light">
          盘中异动 {{ pulse.anomalies.length }} 条
        </el-tag>
      </div>

      <div v-if="pulse.lhb_hits.length > 0" class="pulse-row">
        <span class="pulse-label">龙虎榜（点看席位）：</span>
        <el-tag
          v-for="hit in pulse.lhb_hits"
          :key="`lhb-${hit.stock_code}`"
          size="small"
          :type="hit.net_value >= 0 ? 'danger' : 'success'"
          effect="plain"
          class="pulse-chip"
          @click="openSeatDrawer(hit.stock_code, hit.stock_name)"
        >
          {{ hit.stock_name || hit.stock_code }} · {{ hit.tag }} ({{ formatYuan(hit.net_value) }})
        </el-tag>
      </div>

      <div v-if="pulse.auction_hits.length > 0" class="pulse-row">
        <span class="pulse-label">集合竞价：</span>
        <el-tag
          v-for="hit in pulse.auction_hits"
          :key="`auc-${hit.stock_code}`"
          size="small"
          type="danger"
          effect="light"
          class="pulse-chip"
          @click="router.push(`/stock/${hit.stock_code}`)"
        >
          {{ hit.stock_name || hit.stock_code }} · {{ hit.warn_name }}
        </el-tag>
      </div>

      <div v-if="pulse.anomalies.length > 0" class="pulse-anomalies">
        <div v-for="(ano, aIdx) in pulse.anomalies" :key="aIdx" class="pulse-ano-item">
          <a class="code-text" @click="router.push(`/stock/${ano.thscode.split('.')[0]}`)">
            {{ ano.stock_name }} ({{ ano.thscode.split('.')[0] }})
          </a>
          <el-tag v-if="ano.tag_name" size="small" type="danger" effect="light">{{ ano.tag_name }}</el-tag>
          <span class="pulse-ano-text">{{ ano.analysis_content }}</span>
        </div>
      </div>
    </div>

    <!-- 一键公告扫雷结果卡片 -->
    <div v-if="scanResult" class="scan-panel">
      <div class="scan-header">
        <div class="scan-title">
          <el-tag :type="scanResult.risk_count > 0 ? 'danger' : 'success'" effect="dark" size="small">
            {{ scanResult.risk_count > 0 ? `发现 ${scanResult.risk_count} 条风险公告` : '近3日未扫出风险公告' }}
          </el-tag>
          <span class="scan-sub">
            已扫描 {{ scanResult.scanned_count }} 只自选股 · 共检出 {{ scanResult.recent_items.length }} 条近期公告
          </span>
        </div>
        <div class="scan-actions">
          <el-switch v-model="showAllRecentNotices" active-text="显示全部近期公告" size="small" />
          <el-button size="small" link @click="scanResult = null">关闭</el-button>
        </div>
      </div>

      <div v-if="displayedScanNotices.length > 0" class="scan-list">
        <div
          v-for="n in displayedScanNotices"
          :key="`${n.stock_code}-${n.seq}`"
          class="scan-row"
          :class="{ 'is-risk': n.is_risk }"
        >
          <a class="code-text" @click="router.push(`/stock/${n.stock_code}`)">
            {{ n.stock_code }} {{ stockNameMap[n.stock_code] || '' }}
          </a>
          <span class="scan-date">{{ n.date }}</span>
          <el-tag
            v-for="kw in n.risk_keywords"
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
            class="scan-notice-link"
          >
            {{ n.title }}
          </a>
          <span v-else class="scan-notice-link">{{ n.title }}</span>
        </div>
      </div>
    </div>

    <div class="table-card">
      <el-empty v-if="!loading && items.length === 0" description="暂无自选观察股，可在涨停监控、人气热榜、龙虎榜、直播复盘中点 ⭐ 收藏" />

      <el-table v-else :data="items" stripe size="small" class="watch-table" @row-click="goDetail">
        <el-table-column prop="stock_code" label="代码" width="90" sortable>
          <template #default="{ row }">
            <span class="code-text">{{ row.stock_code }}</span>
          </template>
        </el-table-column>

        <el-table-column prop="stock_name" label="名称 / 信号" min-width="205">
          <template #default="{ row }">
            <div class="name-cell">
              <span class="stock-name">{{ row.stock_name }}</span>
              <el-tag v-if="row.board_count && row.board_count >= 3" size="small" type="danger" effect="light">
                {{ row.board_count }}榜共振
              </el-tag>
              <el-tag v-else-if="row.hot_rank" size="small" type="warning" effect="plain">
                热#{{ row.hot_rank }}
              </el-tag>
              <el-tooltip
                v-if="signalsMap?.lhb_map?.[row.stock_code]"
                content="点击查看该股龙虎榜买卖五席位金额明细"
                placement="top"
              >
                <el-tag
                  size="small"
                  :type="signalsMap.lhb_map[row.stock_code].net_value >= 0 ? 'primary' : 'success'"
                  effect="plain"
                  class="clickable-tag"
                  @click.stop="openSeatDrawer(row.stock_code, row.stock_name)"
                >
                  {{ signalsMap.lhb_map[row.stock_code].tag }}
                </el-tag>
              </el-tooltip>
              <el-tag
                v-if="signalsMap?.auction_map?.[row.stock_code]"
                size="small"
                type="danger"
                effect="plain"
              >
                {{ signalsMap.auction_map[row.stock_code].warn_name }}
              </el-tag>
            </div>
          </template>
        </el-table-column>

        <el-table-column prop="group_name" label="分组" width="110">
          <template #default="{ row }">
            <el-select
              :model-value="row.group_name"
              size="small"
              @click.stop
              @change="(val: string) => updateRow(row, { group_name: val })"
            >
              <el-option label="明日核心" value="明日核心" />
              <el-option label="趋势波段" value="趋势波段" />
              <el-option label="观察跟踪" value="观察跟踪" />
            </el-select>
          </template>
        </el-table-column>

        <el-table-column prop="price" label="最新价" width="85" align="right" sortable>
          <template #default="{ row }">
            {{ row.price != null ? row.price.toFixed(2) : '—' }}
          </template>
        </el-table-column>

        <el-table-column prop="open_change_pct" label="竞价/开盘" width="95" align="right" sortable>
          <template #default="{ row }">
            <span :class="pctClass(row.open_change_pct)">{{ formatPct(row.open_change_pct) }}</span>
          </template>
        </el-table-column>

        <el-table-column prop="change_pct" label="当前涨幅" width="95" align="right" sortable>
          <template #default="{ row }">
            <span :class="pctClass(row.change_pct)">{{ formatPct(row.change_pct) }}</span>
          </template>
        </el-table-column>

        <el-table-column prop="turnover_rate" label="换手率" width="85" align="right" sortable>
          <template #default="{ row }">
            {{ row.turnover_rate != null ? `${row.turnover_rate.toFixed(2)}%` : '—' }}
          </template>
        </el-table-column>

        <el-table-column prop="amount_wan" label="成交额(亿)" width="100" align="right" sortable>
          <template #default="{ row }">
            {{ row.amount_wan ? (row.amount_wan / 10000).toFixed(2) : '—' }}
          </template>
        </el-table-column>

        <el-table-column label="观察备注" min-width="200">
          <template #default="{ row }">
            <el-input
              v-model="row.note"
              size="small"
              placeholder="点击填写逻辑/买点备注…"
              @click.stop
              @blur="updateRow(row, { note: row.note })"
              @keyup.enter="updateRow(row, { note: row.note })"
            />
          </template>
        </el-table-column>

        <el-table-column label="操作" width="75" align="center">
          <template #default="{ row }">
            <el-button
              size="small"
              type="danger"
              link
              @click.stop="removeRow(row)"
            >
              移除
            </el-button>
          </template>
        </el-table-column>
      </el-table>
    </div>

    <DragonTigerSeatDrawer
      v-model="seatDrawerVisible"
      :stock-code="seatStockCode"
      :stock-name="seatStockName"
      :trade-date="signalsMap?.trade_date || undefined"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Plus, Refresh, Warning } from '@element-plus/icons-vue'
import { getHiThinkSignalsMap, getWatchlistPulse, scanWatchlistNotices } from '@/api/dragon-tiger'
import DragonTigerSeatDrawer from '@/components/DragonTigerSeatDrawer.vue'
import { getWatchlistWithQuotes, type WatchlistQuoteItem } from '@/api/watchlist'
import { useWatchlistStore } from '@/stores/watchlist'
import type { HiThinkSignalsMap, WatchlistNoticeScanResponse, WatchlistPulseResponse } from '@/types/dragon-tiger'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const loading = ref(false)
const selectedGroup = ref('')
const quickCode = ref('')
const items = ref<WatchlistQuoteItem[]>([])
const signalsMap = ref<HiThinkSignalsMap | null>(null)
const pulse = ref<WatchlistPulseResponse | null>(null)
const seatDrawerVisible = ref(false)
const seatStockCode = ref('')
const seatStockName = ref('')
const scanningNotices = ref(false)

const openSeatDrawer = (code: string, name?: string) => {
  seatStockCode.value = code
  seatStockName.value = name || ''
  seatDrawerVisible.value = true
}

const formatYuan = (val: number | null | undefined): string => {
  if (val == null || Number.isNaN(val)) return '—'
  const abs = Math.abs(val)
  const sign = val < 0 ? '-' : ''
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(0)}万`
  return `${sign}${abs.toFixed(0)}`
}
const scanResult = ref<WatchlistNoticeScanResponse | null>(null)
const showAllRecentNotices = ref(false)
let timer: number | null = null

const stockNameMap = computed(() => {
  const map: Record<string, string> = {}
  items.value.forEach(item => {
    map[item.stock_code] = item.stock_name
  })
  return map
})

const displayedScanNotices = computed(() => {
  if (!scanResult.value) return []
  return showAllRecentNotices.value
    ? scanResult.value.recent_items
    : scanResult.value.risk_items
})

const formatPct = (val: number | null | undefined) => {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

const pctClass = (val: number | null | undefined) => {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

const loadSignals = () => {
  getHiThinkSignalsMap()
    .then(res => {
      if (res.configured) signalsMap.value = res
    })
    .catch(() => {})
  getWatchlistPulse()
    .then(res => {
      if (res.configured) pulse.value = res
    })
    .catch(() => {})
}

const loadQuotes = async () => {
  loading.value = true
  try {
    const res = await getWatchlistWithQuotes(selectedGroup.value || undefined)
    items.value = res.items || []
    await watchlistStore.reload()
  } catch (err) {
    console.error('Failed to load watchlist quotes', err)
    ElMessage.error('加载自选行情失败')
  } finally {
    loading.value = false
  }
}

const handleNoticeScan = async () => {
  const codes = items.value.map(i => i.stock_code).slice(0, 20)
  if (codes.length === 0) return
  scanningNotices.value = true
  try {
    const res = await scanWatchlistNotices({ stock_codes: codes, days: 3 })
    scanResult.value = res
    showAllRecentNotices.value = res.risk_count === 0
    if (res.risk_count > 0) {
      ElMessage.warning(`扫描完成：发现 ${res.risk_count} 条风险关键词公告！`)
    } else {
      ElMessage.success(`扫描完成：${res.scanned_count} 只自选股近3日无风险公告`)
    }
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '公告扫雷失败')
  } finally {
    scanningNotices.value = false
  }
}

const handleQuickAdd = async () => {
  const code = quickCode.value.replace(/\D/g, '')
  if (code.length !== 6) {
    ElMessage.warning('请输入 6 位股票代码')
    return
  }
  try {
    await watchlistStore.upsert({
      stock_code: code,
      group_name: selectedGroup.value || '明日核心',
      source_page: 'watchlist'
    })
    quickCode.value = ''
    ElMessage.success(`已加入自选：${code}`)
    await loadQuotes()
  } catch {
    ElMessage.error('添加失败')
  }
}

const updateRow = async (row: WatchlistQuoteItem, patch: { group_name?: string; note?: string }) => {
  try {
    await watchlistStore.upsert({
      stock_code: row.stock_code,
      stock_name: row.stock_name,
      group_name: patch.group_name ?? row.group_name,
      note: patch.note ?? row.note,
      source_page: row.source_page
    })
    if (patch.group_name !== undefined) {
      row.group_name = patch.group_name
    }
  } catch {
    ElMessage.error('保存失败')
  }
}

const removeRow = async (row: WatchlistQuoteItem) => {
  try {
    await watchlistStore.remove(row.stock_code)
    items.value = items.value.filter(i => i.stock_code !== row.stock_code)
    ElMessage.success(`已移除 ${row.stock_name || row.stock_code}`)
  } catch {
    ElMessage.error('移除失败')
  }
}

const goDetail = (row: WatchlistQuoteItem) => {
  router.push(`/stock/${row.stock_code}`)
}

onMounted(() => {
  loadQuotes()
  loadSignals()
  timer = window.setInterval(() => {
    if (document.visibilityState === 'visible') {
      loadQuotes()
    }
  }, 30000)
})

onUnmounted(() => {
  if (timer) clearInterval(timer)
})
</script>

<style lang="scss" scoped>
.watchlist-page {
  display: flex;
  flex-direction: column;
  gap: 14px;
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
    gap: 10px;

    h3 {
      margin: 0;
      font-size: 16px;
      font-weight: 600;
      color: #111827;
    }
  }

  .quick-code-input {
    width: 170px;
  }
}

.pulse-panel {
  background: #fff;
  border: 1px solid #dbeafe;
  border-radius: 8px;
  padding: 12px 16px;
  display: flex;
  flex-direction: column;
  gap: 8px;

  .pulse-head {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    font-size: 13.5px;
    color: #1e293b;
  }

  .pulse-row {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
    font-size: 12.5px;
  }

  .pulse-label {
    color: #64748b;
  }

  .pulse-chip {
    cursor: pointer;
  }

  .pulse-anomalies {
    display: flex;
    flex-direction: column;
    gap: 6px;
    padding-top: 4px;
    border-top: 1px dashed #e2e8f0;
  }

  .pulse-ano-item {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
    font-size: 12.5px;
  }

  .pulse-ano-text {
    color: #334155;
  }
}

.clickable-tag {
  cursor: pointer;
}

.scan-panel {
  background: #fff;
  border: 1px solid #fed7aa;
  border-radius: 8px;
  padding: 12px 16px;

  .scan-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 10px;
  }

  .scan-title,
  .scan-actions {
    display: flex;
    align-items: center;
    gap: 10px;
    flex-wrap: wrap;
  }

  .scan-sub {
    font-size: 12.5px;
    color: #64748b;
  }

  .scan-list {
    margin-top: 10px;
    display: flex;
    flex-direction: column;
    gap: 6px;
    max-height: 260px;
    overflow-y: auto;
  }

  .scan-row {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 8px;
    padding: 6px 10px;
    border-radius: 6px;
    background: #f8fafc;
    font-size: 12.5px;

    &.is-risk {
      background: #fef2f2;
      border: 1px solid #fecaca;
    }

    .scan-date {
      color: #64748b;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      font-size: 12px;
    }

    .scan-notice-link {
      color: #111827;
      text-decoration: none;

      &:hover {
        color: #1677ff;
        text-decoration: underline;
      }
    }
  }
}

.table-card {
  background: #fff;
  border-radius: 8px;
  padding: 12px 16px;
}

.watch-table {
  width: 100%;
  cursor: pointer;
}

.code-text {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  color: #1677ff;
  cursor: pointer;
}

.name-cell {
  display: inline-flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 5px;

  .stock-name {
    font-weight: 600;
    color: #111827;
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
  color: #9ca3af;
}
</style>
