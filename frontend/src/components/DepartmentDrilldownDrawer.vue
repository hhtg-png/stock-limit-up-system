<template>
  <el-drawer
    :model-value="modelValue"
    :title="drawerTitle"
    size="560px"
    append-to-body
    @update:model-value="emit('update:modelValue', $event)"
  >
    <div v-loading="loading" class="dept-drill-body">
      <!-- 营业部经典战绩 -->
      <div v-if="classicInfo?.classic_record" class="classic-banner">
        <div class="classic-label">代表战绩</div>
        <div class="classic-main">
          <a
            v-if="classicInfo.classic_record.thscode"
            class="code-link"
            @click="goStock(classicInfo.classic_record.thscode)"
          >
            {{ classicInfo.classic_record.name }} ({{ extractCode(classicInfo.classic_record.thscode) }})
          </a>
          <span v-else>{{ classicInfo.classic_record.name }}</span>
          <el-tag v-if="classicInfo.classic_record.board_pattern" size="small" type="danger" effect="dark">
            {{ classicInfo.classic_record.board_pattern }}
          </el-tag>
        </div>
      </div>

      <!-- 营业部统计条 -->
      <div v-if="historyItems.length > 0" class="dept-stats-bar">
        <span v-if="totalCount != null">累计上榜 <strong>{{ totalCount.toLocaleString() }}</strong> 次</span>
        <span>本页净买占比 <strong>{{ pageNetBuyRatio }}%</strong></span>
        <span>本页净买合计 <strong :class="numClass(pageNetBuySum)">{{ formatYuan(pageNetBuySum) }}</strong></span>
      </div>

      <!-- 筛选条 -->
      <div class="filter-bar">
        <el-select v-model="minNetBuy" size="small" style="width: 135px" @change="loadData(1)">
          <el-option :value="0" label="全部净买额" />
          <el-option :value="10000000" label="净买 ≥ 1000万" />
          <el-option :value="30000000" label="净买 ≥ 3000万" />
          <el-option :value="50000000" label="净买 ≥ 5000万" />
          <el-option :value="100000000" label="净买 ≥ 1亿" />
        </el-select>
        <el-select v-model="sortField" size="small" style="width: 120px" @change="loadData(1)">
          <el-option value="trade_date" label="按日期排序" />
          <el-option value="net_buy_amount" label="按净买排序" />
          <el-option value="change_ratio" label="按涨幅排序" />
        </el-select>
        <el-button size="small" @click="loadData(page, true)">刷新</el-button>
      </div>

      <!-- 历史上榜表格 -->
      <el-table :data="historyItems" stripe size="small" class="dept-table">
        <el-table-column prop="trade_date" label="日期" width="96" />
        <el-table-column label="标的" min-width="145">
          <template #default="{ row }">
            <a class="code-link" @click="goStock(row.thscode)">{{ extractCode(row.thscode) }}</a>
            <span class="st-name">{{ row.name }}</span>
          </template>
        </el-table-column>
        <el-table-column label="涨跌幅" width="84" align="right">
          <template #default="{ row }">
            <span :class="numClass(row.change_ratio)">{{ formatPct(row.change_ratio) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="营业部净买" width="102" align="right">
          <template #default="{ row }">
            <span :class="numClass(row.net_buy_amount)">{{ formatYuan(row.net_buy_amount) }}</span>
          </template>
        </el-table-column>
        <el-table-column label="榜单" width="70" align="center">
          <template #default="{ row }">
            <el-tag size="small" :type="isThreeDayRank(row.rank_type) ? 'warning' : 'info'" effect="plain">
              {{ formatRankType(row.rank_type) }}
            </el-tag>
          </template>
        </el-table-column>
      </el-table>

      <div class="pager-row">
        <el-button size="small" :disabled="page <= 1" @click="loadData(page - 1)">上一页</el-button>
        <span class="muted">第 {{ page }} 页</span>
        <el-button size="small" :disabled="!hasNext" @click="loadData(page + 1)">下一页</el-button>
      </div>
    </div>
  </el-drawer>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { getDepartmentDetail } from '@/api/dragon-tiger'
import type { DepartmentClassicRecordData, DepartmentHistoryItem } from '@/types/dragon-tiger'

const props = defineProps<{
  modelValue: boolean
  departmentId: string
  departmentName?: string
}>()

const emit = defineEmits<{
  (e: 'update:modelValue', value: boolean): void
}>()

const router = useRouter()
const loading = ref(false)
const classicInfo = ref<DepartmentClassicRecordData | null>(null)
const historyItems = ref<DepartmentHistoryItem[]>([])
const page = ref(1)
const hasNext = ref(false)
const totalCount = ref<number | null>(null)
const minNetBuy = ref<number>(0)
const sortField = ref<'trade_date' | 'change_ratio' | 'net_buy_amount'>('trade_date')

const pageNetBuySum = computed(() =>
  historyItems.value.reduce((sum, item) => sum + Number(item.net_buy_amount || 0), 0)
)
const pageNetBuyRatio = computed(() => {
  if (historyItems.value.length === 0) return '0'
  const buyCnt = historyItems.value.filter(item => Number(item.net_buy_amount || 0) > 0).length
  return Math.round((buyCnt / historyItems.value.length) * 100)
})

function isThreeDayRank(rankType: string | number | null | undefined): boolean {
  const s = String(rankType ?? '')
  return s === '1' || s === '3' || s.includes('3日') || s.includes('三日')
}

function formatRankType(rankType: string | number | null | undefined): string {
  if (rankType === 0 || rankType === '0' || rankType === '' || rankType == null) return '当日'
  if (isThreeDayRank(rankType)) return '3日'
  return String(rankType)
}

const drawerTitle = computed(() => {
  return classicInfo.value?.department_name || props.departmentName || `营业部 ${props.departmentId}`
})

function extractCode(thscode: string): string {
  return String(thscode || '').split('.')[0]
}

function goStock(thscode: string) {
  const code = extractCode(thscode)
  if (!code) return
  emit('update:modelValue', false)
  router.push(`/stock/${code}`)
}

function numClass(val: number | null | undefined): string {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

function formatPct(val: number | null | undefined): string {
  if (val == null || Number.isNaN(val)) return '—'
  const pct = Math.abs(val) <= 1 ? val * 100 : val
  return `${pct > 0 ? '+' : ''}${pct.toFixed(2)}%`
}

function formatYuan(val: number | null | undefined): string {
  if (val == null || Number.isNaN(val)) return '—'
  const abs = Math.abs(val)
  const sign = val < 0 ? '-' : ''
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(0)}万`
  return `${sign}${abs.toFixed(0)}`
}

async function loadData(targetPage = 1, force = false) {
  if (!props.departmentId) return
  loading.value = true
  try {
    const res = await getDepartmentDetail(props.departmentId, {
      page: targetPage,
      size: 25,
      min_net_buy_amount: minNetBuy.value > 0 ? minNetBuy.value : undefined,
      sort_field: sortField.value,
      sort_dir: 'desc',
      force
    })
    classicInfo.value = res.classic || null
    historyItems.value = res.history?.item || []
    page.value = res.history?.pagination?.page || targetPage
    totalCount.value = res.history?.pagination?.total ?? null
    hasNext.value = Boolean(res.history?.pagination?.has_next)
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '获取营业部历史战绩失败')
  } finally {
    loading.value = false
  }
}

watch(
  () => [props.modelValue, props.departmentId] as const,
  ([visible, depId]) => {
    if (visible && depId) {
      page.value = 1
      minNetBuy.value = 0
      sortField.value = 'trade_date'
      void loadData(1, false)
    }
  }
)
</script>

<style lang="scss" scoped>
.dept-drill-body {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.classic-banner {
  padding: 10px 12px;
  border-radius: 8px;
  background: linear-gradient(135deg, #fff5f5 0%, #fffbeb 100%);
  border: 1px solid #fecaca;

  .classic-label {
    font-size: 12px;
    color: #b91c1c;
    font-weight: 600;
    margin-bottom: 4px;
  }

  .classic-main {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
    font-weight: 600;
  }
}

.filter-bar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}

.dept-stats-bar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 14px;
  padding: 8px 12px;
  border-radius: 6px;
  background: #f8fafc;
  font-size: 12.5px;
  color: #475569;
}

.dept-table {
  width: 100%;
}

.code-link {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  color: #1677ff;
  cursor: pointer;

  &:hover {
    text-decoration: underline;
  }
}

.st-name {
  margin-left: 6px;
  font-weight: 600;
  color: #111827;
}

.pager-row {
  display: flex;
  align-items: center;
  justify-content: flex-end;
  gap: 10px;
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
</style>
