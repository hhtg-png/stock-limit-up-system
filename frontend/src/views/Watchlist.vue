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
        <el-button size="small" :icon="Refresh" :loading="loading" @click="loadQuotes">刷新行情</el-button>
      </div>
    </div>

    <div class="table-card">
      <el-empty v-if="!loading && items.length === 0" description="暂无自选观察股，可在涨停监控、人气热榜、直播复盘中点 ⭐ 收藏" />

      <el-table v-else :data="items" stripe size="small" class="watch-table" @row-click="goDetail">
        <el-table-column prop="stock_code" label="代码" width="90" sortable>
          <template #default="{ row }">
            <span class="code-text">{{ row.stock_code }}</span>
          </template>
        </el-table-column>

        <el-table-column prop="stock_name" label="名称" min-width="145">
          <template #default="{ row }">
            <div class="name-cell">
              <span class="stock-name">{{ row.stock_name }}</span>
              <el-tag v-if="row.board_count && row.board_count >= 3" size="small" type="danger" effect="light">
                {{ row.board_count }}榜共振
              </el-tag>
              <el-tag v-else-if="row.hot_rank" size="small" type="warning" effect="plain">
                热#{{ row.hot_rank }}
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
  </div>
</template>

<script setup lang="ts">
import { onMounted, onUnmounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Plus, Refresh } from '@element-plus/icons-vue'
import { getWatchlistWithQuotes, type WatchlistQuoteItem } from '@/api/watchlist'
import { useWatchlistStore } from '@/stores/watchlist'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const loading = ref(false)
const selectedGroup = ref('')
const quickCode = ref('')
const items = ref<WatchlistQuoteItem[]>([])
let timer: number | null = null

const formatPct = (val: number | null | undefined) => {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(2)}%`
}

const pctClass = (val: number | null | undefined) => {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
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
}

.name-cell {
  display: inline-flex;
  align-items: center;
  gap: 6px;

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
