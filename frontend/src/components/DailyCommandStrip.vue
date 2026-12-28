<template>
  <section class="command-strip">
    <div class="strip-header" @click="toggleCollapse">
      <div class="strip-title-row">
        <span class="strip-badge">今日3秒作战快览</span>
        <span class="strip-sub">竞价最强 · 龙虎榜精选 · 自选触发动态（一屏直达）</span>
      </div>
      <div class="strip-header-actions" @click.stop>
        <el-button size="small" link @click="loadAll(false)">刷新快览</el-button>
        <el-button size="small" link @click="toggleCollapse">
          {{ collapsed ? '展开' : '收起' }}
        </el-button>
      </div>
    </div>

    <div v-if="!collapsed" class="strip-grid">
      <!-- 卡1：竞价最强 Top3 -->
      <div class="cmd-card">
        <div class="cmd-head">
          <span class="cmd-title is-red">🔥 竞价多头最强 Top3</span>
          <a class="cmd-link" @click="router.push('/auction-monitor')">进竞价异动 →</a>
        </div>
        <div v-if="auctionTop.length === 0" class="cmd-empty">暂无竞价数据</div>
        <div v-else class="cmd-list">
          <div
            v-for="item in auctionTop"
            :key="item.stock_code"
            class="cmd-row"
            @click="router.push(`/stock/${item.stock_code}`)"
          >
            <div class="row-name-wrap">
              <strong>{{ item.stock_name }}</strong>
              <span v-if="item.board_label" class="mini-pill is-red-pill">{{ item.board_label }}</span>
            </div>
            <div class="row-right">
              <span class="mono is-amber">{{ formatYuan(item.seal_0925 || item.seal_0915 || item.auction_amount) }}</span>
              <span class="mono" :class="numClass(item.current_change_pct ?? item.auction_pct)">
                {{ formatSignedPct(item.current_change_pct ?? item.auction_pct) }}
              </span>
              <button
                type="button"
                class="mini-action"
                @click.stop="openTick(item.stock_code, item.stock_name, auctionDate)"
              >
                曲线
              </button>
            </div>
          </div>
        </div>
      </div>

      <!-- 卡2：龙虎榜共振/大额净买 Top3 -->
      <div class="cmd-card">
        <div class="cmd-head">
          <span class="cmd-title is-amber-t">🏆 龙虎榜主力净买 Top3 <small v-if="lhbDate">({{ lhbDate.slice(5) }})</small></span>
          <a class="cmd-link" @click="router.push('/dragon-tiger')">进龙虎榜 →</a>
        </div>
        <div v-if="lhbTop.length === 0" class="cmd-empty">暂无龙虎榜数据</div>
        <div v-else class="cmd-list">
          <div
            v-for="item in lhbTop"
            :key="`${item.ticker}-${item.range_days || 1}`"
            class="cmd-row"
            @click="router.push(`/stock/${item.ticker}`)"
          >
            <div class="row-name-wrap">
              <strong>{{ item.name }}</strong>
              <span
                v-if="item.chip_hints && item.chip_hints.length"
                class="mini-pill is-warn-pill"
              >
                {{ item.chip_hints[0] }}
              </span>
            </div>
            <div class="row-right">
              <span class="mono is-up">净 {{ formatYuan(item.net_value) }}</span>
              <button
                type="button"
                class="mini-action"
                @click.stop="openSeat(item.ticker, item.name, lhbDate)"
              >
                席位
              </button>
            </div>
          </div>
        </div>
      </div>

      <!-- 卡3：自选动态雷达 -->
      <div class="cmd-card">
        <div class="cmd-head">
          <span class="cmd-title is-blue">⭐ 自选观察池动态</span>
          <a class="cmd-link" @click="router.push('/watchlist')">进自选池 →</a>
        </div>
        <div v-if="pulseItems.length === 0" class="cmd-empty">
          当前自选池暂无上榜或异动触发（可在任意表格点 ★ 收藏）
        </div>
        <div v-else class="cmd-list">
          <div
            v-for="p in pulseItems"
            :key="`${p.type}-${p.code}`"
            class="cmd-row"
            @click="router.push(`/stock/${p.code}`)"
          >
            <div class="row-name-wrap">
              <strong>{{ p.name }}</strong>
              <span class="mini-pill" :class="p.pillClass">{{ p.tag }}</span>
            </div>
            <span class="mono muted">{{ p.detail }}</span>
          </div>
        </div>
      </div>
    </div>

    <DragonTigerSeatDrawer
      v-model="seatVisible"
      :stock-code="drawerCode"
      :stock-name="drawerName"
      :trade-date="drawerDate"
    />

    <AuctionTickDrawer
      v-model="tickVisible"
      :stock-code="drawerCode"
      :stock-name="drawerName"
      :trade-date="drawerDate"
    />
  </section>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { getAuctionOverview, type AuctionZoneRow } from '@/api/auction-monitor'
import { getDragonTigerList, getWatchlistPulse } from '@/api/dragon-tiger'
import type { DragonTigerStockItem } from '@/types/dragon-tiger'
import AuctionTickDrawer from '@/components/AuctionTickDrawer.vue'
import DragonTigerSeatDrawer from '@/components/DragonTigerSeatDrawer.vue'

const COLLAPSE_KEY = 'daily-command-strip-collapsed-v1'

const router = useRouter()
const collapsed = ref(localStorage.getItem(COLLAPSE_KEY) === 'true')

const auctionDate = ref('')
const auctionTop = ref<AuctionZoneRow[]>([])
const lhbDate = ref('')
const lhbTop = ref<DragonTigerStockItem[]>([])
const pulseItems = ref<{ type: string; code: string; name: string; tag: string; detail: string; pillClass: string }[]>([])

const seatVisible = ref(false)
const tickVisible = ref(false)
const drawerCode = ref('')
const drawerName = ref('')
const drawerDate = ref<string | undefined>(undefined)

function toggleCollapse() {
  collapsed.value = !collapsed.value
  localStorage.setItem(COLLAPSE_KEY, collapsed.value ? 'true' : 'false')
  if (!collapsed.value && auctionTop.value.length === 0 && lhbTop.value.length === 0) {
    void loadAll(false)
  }
}

function formatYuan(val?: number | null): string {
  if (val == null || Number.isNaN(val) || val === 0) return '—'
  const abs = Math.abs(val)
  const sign = val < 0 ? '-' : ''
  if (abs >= 1e8) return `${sign}${(abs / 1e8).toFixed(2)}亿`
  if (abs >= 1e4) return `${sign}${(abs / 1e4).toFixed(0)}万`
  return `${sign}${abs.toFixed(0)}`
}

function formatSignedPct(val?: number | null): string {
  if (val == null || Number.isNaN(val)) return '—'
  return `${val > 0 ? '+' : ''}${val.toFixed(1)}%`
}

function numClass(val?: number | null): string {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

function openSeat(code: string, name: string, date?: string) {
  drawerCode.value = code
  drawerName.value = name
  drawerDate.value = date || undefined
  seatVisible.value = true
}

function openTick(code: string, name: string, date?: string) {
  drawerCode.value = code
  drawerName.value = name
  drawerDate.value = date || undefined
  tickVisible.value = true
}

async function loadAll(force = false) {
  const [aucRes, lhbRes, pulseRes] = await Promise.allSettled([
    getAuctionOverview({ exclude_st: true, force }),
    getDragonTigerList({ board_type: 'all', force }),
    getWatchlistPulse()
  ])

  if (aucRes.status === 'fulfilled') {
    auctionDate.value = aucRes.value.active_date || ''
    auctionTop.value = (aucRes.value.red_zones?.[0]?.items || []).slice(0, 3)
  }

  if (lhbRes.status === 'fulfilled') {
    lhbDate.value = lhbRes.value.data?.trade_date || ''
    const raw = (lhbRes.value.data?.stock_items || []).filter(s => {
      const up = String(s.name || '').toUpperCase()
      return !up.includes('ST') && !up.includes('退')
    })
    const seen = new Set<string>()
    const deduped: DragonTigerStockItem[] = []
    for (const row of [...raw].sort((a, b) => Number(b.net_value || 0) - Number(a.net_value || 0))) {
      if (seen.has(row.ticker)) continue
      seen.add(row.ticker)
      deduped.push(row)
      if (deduped.length >= 3) break
    }
    lhbTop.value = deduped
  }

  if (pulseRes.status === 'fulfilled' && pulseRes.value.configured) {
    const list: { type: string; code: string; name: string; tag: string; detail: string; pillClass: string }[] = []
    for (const h of pulseRes.value.lhb_hits.slice(0, 2)) {
      list.push({
        type: 'lhb',
        code: h.stock_code,
        name: h.stock_name,
        tag: h.tag || '龙虎榜',
        detail: `净 ${formatYuan(h.net_value)}`,
        pillClass: 'is-warn-pill'
      })
    }
    for (const a of pulseRes.value.auction_hits.slice(0, 2)) {
      list.push({
        type: 'auc',
        code: a.stock_code,
        name: a.stock_name,
        tag: a.warn_name || '竞价异动',
        detail: a.bid_change_ratio != null ? formatSignedPct(a.bid_change_ratio * 100) : '异动',
        pillClass: 'is-red-pill'
      })
    }
    pulseItems.value = list.slice(0, 3)
  }
}

onMounted(() => {
  if (!collapsed.value) {
    void loadAll(false)
  }
})
</script>

<style lang="scss" scoped>
.command-strip {
  background: #ffffff;
  border: 1px solid #e2e8f0;
  border-radius: 10px;
  padding: 8px 12px;
  margin-bottom: 10px;
}

.strip-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  cursor: pointer;

  .strip-title-row {
    display: flex;
    align-items: center;
    gap: 8px;
    flex-wrap: wrap;
  }

  .strip-badge {
    font-size: 12px;
    font-weight: 700;
    color: #1d4ed8;
    background: #eff6ff;
    border: 1px solid #bfdbfe;
    padding: 1px 8px;
    border-radius: 999px;
  }

  .strip-sub {
    font-size: 11.5px;
    color: #64748b;
  }

  .strip-header-actions {
    display: inline-flex;
    align-items: center;
    gap: 6px;
  }
}

.strip-grid {
  display: grid;
  grid-template-columns: repeat(3, minmax(0, 1fr));
  gap: 10px;
  margin-top: 8px;
}

.cmd-card {
  background: #f8fafc;
  border: 1px solid #e2e8f0;
  border-radius: 8px;
  padding: 8px 10px;
}

.cmd-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  margin-bottom: 6px;

  .cmd-title {
    font-size: 12px;
    font-weight: 700;

    &.is-red {
      color: #c81e1e;
    }

    &.is-amber-t {
      color: #b45309;
    }

    &.is-blue {
      color: #1d4ed8;
    }

    small {
      font-weight: 500;
      color: #64748b;
    }
  }

  .cmd-link {
    font-size: 11.5px;
    color: #2563eb;
    cursor: pointer;

    &:hover {
      text-decoration: underline;
    }
  }
}

.cmd-empty {
  font-size: 11.5px;
  color: #94a3b8;
  padding: 10px 0;
}

.cmd-list {
  display: flex;
  flex-direction: column;
  gap: 5px;
}

.cmd-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 6px;
  padding: 4px 6px;
  border-radius: 5px;
  background: #ffffff;
  border: 1px solid #edf2f7;
  cursor: pointer;
  font-size: 12px;

  &:hover {
    border-color: #93c5fd;
    background: #f8fbff;
  }

  .row-name-wrap {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    min-width: 0;

    strong {
      color: #0f172a;
      white-space: nowrap;
    }
  }

  .row-right {
    display: inline-flex;
    align-items: center;
    gap: 6px;
    flex-shrink: 0;
  }
}

.mini-pill {
  font-size: 10.5px;
  padding: 0 5px;
  border-radius: 3px;
  white-space: nowrap;
  font-weight: 600;

  &.is-red-pill {
    background: #fee2e2;
    color: #b91c1c;
  }

  &.is-warn-pill {
    background: #fef3c7;
    color: #b45309;
  }
}

.mini-action {
  border: 1px solid #cbd5e1;
  background: #f8fafc;
  color: #1d4ed8;
  border-radius: 3px;
  padding: 0 5px;
  font-size: 10.5px;
  line-height: 17px;
  cursor: pointer;

  &:hover {
    background: #1d4ed8;
    border-color: #1d4ed8;
    color: #fff;
  }
}

.mono {
  font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
  font-variant-numeric: tabular-nums;
  font-size: 11.5px;
}

.is-up {
  color: #d92d20;
  font-weight: 700;
}

.is-down {
  color: #047857;
  font-weight: 700;
}

.is-amber {
  color: #b45309;
  font-weight: 700;
}

.muted {
  color: #64748b;
}

@media (max-width: 1100px) {
  .strip-grid {
    grid-template-columns: 1fr;
  }
}
</style>
