<template>
  <el-drawer
    :model-value="modelValue"
    :title="drawerTitle"
    size="700px"
    append-to-body
    @update:model-value="emit('update:modelValue', $event)"
  >
    <div v-loading="loading" class="seat-drawer-body">
      <div v-if="stockCode" class="drawer-top-actions">
        <el-button size="small" type="primary" plain @click="goStockDetail">
          进入个股 K 线与五合一情报 →
        </el-button>
      </div>

      <el-empty v-if="!loading && entries.length === 0" description="暂无该股龙虎榜机构席位明细" />

      <div v-for="(entry, idx) in entries" :key="idx" class="seat-block">
        <div class="seat-block-head">
          <div class="seat-head-left">
            <el-tag size="small" :type="entry.range_days === 3 ? 'warning' : 'primary'">
              {{ entry.range_days === 3 ? '3日榜' : '当日榜' }}
            </el-tag>
            <span class="muted">{{ entry.start_date }} ~ {{ entry.end_date }}</span>
            <span v-if="entry.accum_amount" class="muted">· 总成交 {{ formatYuan(entry.accum_amount) }}</span>
          </div>
          <div v-if="entry.chip_tags && entry.chip_tags.length > 0" class="chip-tag-row">
            <el-tooltip
              v-for="tag in entry.chip_tags"
              :key="tag.label"
              :content="tag.reason"
              placement="top"
            >
              <el-tag size="small" :type="tag.type" effect="dark">{{ tag.label }}</el-tag>
            </el-tooltip>
          </div>
        </div>

        <div v-if="entry.explanation" class="seat-reason">
          上榜原因：{{ entry.explanation }}
        </div>

        <div class="seat-kpi-grid">
          <div v-if="entry.buy_total != null" class="seat-kpi-box">
            <span>买五合计</span>
            <strong class="is-up">{{ formatYuan(entry.buy_total) }}</strong>
          </div>
          <div v-if="entry.sell_total != null" class="seat-kpi-box">
            <span>卖五合计</span>
            <strong class="is-down">{{ formatYuan(entry.sell_total) }}</strong>
          </div>
          <div v-if="entry.net_total != null" class="seat-kpi-box">
            <span>龙虎榜净买</span>
            <strong :class="numClass(entry.net_total)">{{ formatYuan(entry.net_total) }}</strong>
          </div>
          <div class="seat-kpi-box">
            <span>机构买 / 卖 ({{ entry.org_buy_num || 0 }}/{{ entry.org_sell_num || 0 }})</span>
            <strong :class="numClass(entry.org_net_value)">
              净 {{ formatYuan(entry.org_net_value) }}
            </strong>
          </div>
        </div>

        <!-- 买入前五表格 -->
        <div class="dept-table-wrap">
          <div class="dept-title is-up">买入前五营业部（点击营业部查历史战绩）</div>
          <el-table :data="entry.buy_departments || []" size="small" border class="seat-sub-table">
            <el-table-column label="席位 / 游资标签" min-width="250">
              <template #default="{ row, $index }">
                <div class="dept-name-cell">
                  <span class="dept-idx">买{{ $index + 1 }}</span>
                  <el-tag
                    v-if="row.seat_tag"
                    size="small"
                    :type="seatTagType(row.seat_category)"
                    effect="light"
                    class="seat-nick-tag"
                  >
                    {{ row.seat_tag }}
                  </el-tag>
                  <button
                    v-if="isClickableDept(row.department_id)"
                    type="button"
                    class="dept-link-btn"
                    @click="openDeptDrawer(row.department_id!, row.name)"
                  >
                    {{ row.name }}
                  </button>
                  <span v-else-if="row.seat_tag !== row.name">{{ row.name }}</span>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="买入额" width="88" align="right">
              <template #default="{ row }">
                <span class="is-up">{{ formatYuan(row.buy_value) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="卖出额" width="82" align="right">
              <template #default="{ row }">
                <span :class="row.sell_value ? 'is-down' : 'muted'">{{ formatYuan(row.sell_value) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="净买额" width="88" align="right">
              <template #default="{ row }">
                <span :class="numClass(row.net_value)">{{ formatYuan(row.net_value) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="占成交" width="66" align="right">
              <template #default="{ row }">
                <span class="muted">{{ formatRatioPct(row.buy_ratio) }}</span>
              </template>
            </el-table-column>
          </el-table>
        </div>

        <!-- 卖出前五表格 -->
        <div class="dept-table-wrap">
          <div class="dept-title is-down">卖出前五营业部（点击营业部查历史战绩）</div>
          <el-table :data="entry.sell_departments || []" size="small" border class="seat-sub-table">
            <el-table-column label="席位 / 游资标签" min-width="250">
              <template #default="{ row, $index }">
                <div class="dept-name-cell">
                  <span class="dept-idx">卖{{ $index + 1 }}</span>
                  <el-tag
                    v-if="row.seat_tag"
                    size="small"
                    :type="seatTagType(row.seat_category)"
                    effect="light"
                    class="seat-nick-tag"
                  >
                    {{ row.seat_tag }}
                  </el-tag>
                  <button
                    v-if="isClickableDept(row.department_id)"
                    type="button"
                    class="dept-link-btn"
                    @click="openDeptDrawer(row.department_id!, row.name)"
                  >
                    {{ row.name }}
                  </button>
                  <span v-else-if="row.seat_tag !== row.name">{{ row.name }}</span>
                </div>
              </template>
            </el-table-column>
            <el-table-column label="买入额" width="82" align="right">
              <template #default="{ row }">
                <span :class="row.buy_value ? 'is-up' : 'muted'">{{ formatYuan(row.buy_value) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="卖出额" width="88" align="right">
              <template #default="{ row }">
                <span class="is-down">{{ formatYuan(row.sell_value) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="净买额" width="88" align="right">
              <template #default="{ row }">
                <span :class="numClass(row.net_value)">{{ formatYuan(row.net_value) }}</span>
              </template>
            </el-table-column>
            <el-table-column label="占成交" width="66" align="right">
              <template #default="{ row }">
                <span class="muted">{{ formatRatioPct(row.sell_ratio) }}</span>
              </template>
            </el-table-column>
          </el-table>
        </div>
      </div>
    </div>

    <DepartmentDrilldownDrawer
      v-model="deptDrawerVisible"
      :department-id="activeDeptId"
      :department-name="activeDeptName"
    />
  </el-drawer>
</template>

<script setup lang="ts">
import { computed, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { getDragonTigerStockDetail } from '@/api/dragon-tiger'
import DepartmentDrilldownDrawer from '@/components/DepartmentDrilldownDrawer.vue'
import type { DragonTigerStockInstitutionEntry } from '@/types/dragon-tiger'

const props = defineProps<{
  modelValue: boolean
  stockCode: string
  stockName?: string
  tradeDate?: string
}>()

const emit = defineEmits<{
  (e: 'update:modelValue', value: boolean): void
}>()

const router = useRouter()
const loading = ref(false)
const entries = ref<DragonTigerStockInstitutionEntry[]>([])
const resolvedTradeDate = ref('')

const deptDrawerVisible = ref(false)
const activeDeptId = ref('')
const activeDeptName = ref('')

const drawerTitle = computed(() => {
  const name = props.stockName ? `${props.stockName} (${props.stockCode})` : props.stockCode
  const dt = resolvedTradeDate.value || props.tradeDate
  return `${name} 龙虎榜买卖席位明细${dt ? ` · ${dt}` : ''}`
})

function isClickableDept(depId?: string): boolean {
  return Boolean(depId && depId !== 'THS59')
}

function openDeptDrawer(depId: string, name: string) {
  activeDeptId.value = depId
  activeDeptName.value = name
  deptDrawerVisible.value = true
}

function goStockDetail() {
  if (!props.stockCode) return
  emit('update:modelValue', false)
  router.push(`/stock/${props.stockCode}`)
}

function seatTagType(cat?: string): 'danger' | 'warning' | 'success' | 'info' | 'primary' {
  if (cat === 'youzi') return 'danger'
  if (cat === 'org') return 'primary'
  if (cat === 'retail') return 'warning'
  if (cat === 'northbound') return 'success'
  return 'info'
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

function numClass(val: number | null | undefined): string {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

async function loadSeats() {
  if (!props.stockCode) return
  loading.value = true
  entries.value = []
  resolvedTradeDate.value = ''
  try {
    const res = await getDragonTigerStockDetail(props.stockCode, props.tradeDate || undefined)
    entries.value = res.data?.item || []
    resolvedTradeDate.value = res.data?.trade_date || ''
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '获取龙虎榜席位明细失败')
  } finally {
    loading.value = false
  }
}

watch(
  () => [props.modelValue, props.stockCode, props.tradeDate] as const,
  ([visible, code]) => {
    if (visible && code) {
      void loadSeats()
    }
  }
)
</script>

<style lang="scss" scoped>
.seat-drawer-body {
  display: flex;
  flex-direction: column;
  gap: 12px;
}

.drawer-top-actions {
  display: flex;
  justify-content: flex-end;
}

.seat-block {
  border: 1px solid #edf0f5;
  border-radius: 8px;
  padding: 12px;

  .seat-block-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 8px;
    margin-bottom: 8px;

    .seat-head-left,
    .chip-tag-row {
      display: flex;
      align-items: center;
      gap: 6px;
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
    flex-wrap: wrap;
    gap: 5px;
    font-size: 12px;

    .dept-idx {
      color: #9ca3af;
      width: 24px;
      flex-shrink: 0;
    }

    .seat-nick-tag {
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

.is-up {
  color: #ef4444;
  font-weight: 600;
}

.is-down {
  color: #10b981;
  font-weight: 600;
}

.muted {
  color: #94a3b8;
  font-size: 12px;
}
</style>
