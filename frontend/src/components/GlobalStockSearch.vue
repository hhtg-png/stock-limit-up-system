<template>
  <div class="global-search-wrap">
    <button
      type="button"
      class="search-trigger"
      title="全局极速搜股（支持代码、名称、拼音首字母，快捷键 Ctrl+K）"
      @click="openDialog"
    >
      <el-icon class="trigger-icon"><Search /></el-icon>
      <span class="trigger-text">搜股票 / 代码 / 拼音...</span>
      <kbd class="trigger-kbd">Ctrl K</kbd>
    </button>

    <el-dialog
      v-model="visible"
      width="580px"
      :show-close="false"
      append-to-body
      class="global-search-dialog"
      @opened="focusInput"
    >
      <template #header>
        <div class="palette-input-row">
          <el-icon class="palette-icon"><Search /></el-icon>
          <input
            ref="inputRef"
            v-model="query"
            type="text"
            class="palette-input"
            placeholder="输入代码（002212）、名称（天融信）或拼音首字母（trx）..."
            @keydown.down.prevent="moveActive(1)"
            @keydown.up.prevent="moveActive(-1)"
            @keydown.enter.prevent="confirmActive"
            @keydown.esc.prevent="visible = false"
          />
          <el-button v-if="query" link size="small" @click="query = ''">清空</el-button>
          <kbd class="esc-kbd" @click="visible = false">ESC</kbd>
        </div>
      </template>

      <div class="palette-body">
        <div class="palette-section-head">
          <span>{{ sectionLabel }}</span>
          <span class="palette-hint">↑↓ 选择 · 回车进详情 · 支持一键查席位 / 竞价曲线</span>
        </div>

        <div v-if="displayItems.length === 0" class="palette-empty">
          {{ remoteSearching ? '正在联想匹配...' : '未找到匹配股票，试试代码或拼音首字母' }}
        </div>

        <div v-else class="palette-list">
          <div
            v-for="(item, idx) in displayItems"
            :key="item.code"
            class="palette-item"
            :class="{ active: idx === activeIdx }"
            @mouseenter="activeIdx = idx"
            @click="goStock(item)"
          >
            <div class="item-left">
              <span class="item-name">{{ item.name }}</span>
              <span class="item-code">{{ item.code }}</span>
              <span v-if="item.industry" class="item-ind">{{ item.industry }}</span>
            </div>
            <div class="item-actions" @click.stop>
              <button
                type="button"
                class="act-btn"
                :class="{ starred: watchlistStore.has(item.code) }"
                title="加入/取消自选"
                @click="toggleStar(item)"
              >
                <el-icon>
                  <StarFilled v-if="watchlistStore.has(item.code)" />
                  <Star v-else />
                </el-icon>
                <span>{{ watchlistStore.has(item.code) ? '已自选' : '自选' }}</span>
              </button>
              <button
                type="button"
                class="act-btn"
                title="查看近期龙虎榜席位明细"
                @click="openLhb(item)"
              >
                席位
              </button>
              <button
                type="button"
                class="act-btn is-blue"
                title="查看 09:15-09:25 竞价演进曲线"
                @click="openAuctionCurve(item)"
              >
                竞价
              </button>
            </div>
          </div>
        </div>
      </div>
    </el-dialog>

    <DragonTigerSeatDrawer
      v-model="lhbVisible"
      :stock-code="drawerCode"
      :stock-name="drawerName"
    />

    <AuctionTickDrawer
      v-model="tickVisible"
      :stock-code="drawerCode"
      :stock-name="drawerName"
    />
  </div>
</template>

<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Search, Star, StarFilled } from '@element-plus/icons-vue'
import { getCompactStockIndex, searchStocks, type CompactStockIndexItem } from '@/api/market'
import AuctionTickDrawer from '@/components/AuctionTickDrawer.vue'
import DragonTigerSeatDrawer from '@/components/DragonTigerSeatDrawer.vue'
import { useWatchlistStore } from '@/stores/watchlist'

interface PaletteStockItem {
  code: string
  name: string
  industry?: string
}

const RECENT_KEY = 'global-stock-search-recent-v1'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const visible = ref(false)
const query = ref('')
const activeIdx = ref(0)
const inputRef = ref<HTMLInputElement | null>(null)
const indexItems = ref<CompactStockIndexItem[]>([])
const indexLoaded = ref(false)
const remoteItems = ref<PaletteStockItem[]>([])
const remoteSearching = ref(false)
let debounceTimer: ReturnType<typeof setTimeout> | null = null

const lhbVisible = ref(false)
const tickVisible = ref(false)
const drawerCode = ref('')
const drawerName = ref('')

function loadRecent(): PaletteStockItem[] {
  try {
    const raw = JSON.parse(localStorage.getItem(RECENT_KEY) || '[]')
    if (Array.isArray(raw)) return raw.slice(0, 8)
  } catch {
    // ignore
  }
  return []
}

const recentItems = ref<PaletteStockItem[]>(loadRecent())

function saveRecent(item: PaletteStockItem) {
  const next = [item, ...recentItems.value.filter(x => x.code !== item.code)].slice(0, 8)
  recentItems.value = next
  try {
    localStorage.setItem(RECENT_KEY, JSON.stringify(next))
  } catch {
    // ignore
  }
}

async function ensureIndexLoaded() {
  if (indexLoaded.value) return
  indexLoaded.value = true
  try {
    const res = await getCompactStockIndex()
    indexItems.value = res.items || []
  } catch {
    indexLoaded.value = false
  }
}

const localMatches = computed<PaletteStockItem[]>(() => {
  const kw = query.value.trim().toLowerCase()
  if (!kw) return []
  const prefixMatches: PaletteStockItem[] = []
  const containsMatches: PaletteStockItem[] = []
  for (const it of indexItems.value) {
    const c = it.c.toLowerCase()
    const n = it.n.toLowerCase()
    const ind = (it.i || '').toLowerCase()
    if (c.startsWith(kw) || n.startsWith(kw)) {
      prefixMatches.push({ code: it.c, name: it.n, industry: it.i })
    } else if (c.includes(kw) || n.includes(kw) || ind.includes(kw)) {
      containsMatches.push({ code: it.c, name: it.n, industry: it.i })
    }
    if (prefixMatches.length >= 12) break
  }
  return [...prefixMatches, ...containsMatches].slice(0, 12)
})

const displayItems = computed<PaletteStockItem[]>(() => {
  const kw = query.value.trim()
  if (!kw) {
    const merged: PaletteStockItem[] = [...recentItems.value]
    const seen = new Set(merged.map(x => x.code))
    for (const w of watchlistStore.items.slice(0, 8)) {
      if (!seen.has(w.stock_code)) {
        seen.add(w.stock_code)
        merged.push({ code: w.stock_code, name: w.stock_name, industry: w.group_name || '自选' })
      }
    }
    return merged.slice(0, 10)
  }
  const merged: PaletteStockItem[] = [...localMatches.value]
  const seen = new Set(merged.map(x => x.code))
  for (const r of remoteItems.value) {
    if (!seen.has(r.code)) {
      seen.add(r.code)
      merged.push(r)
    }
  }
  return merged.slice(0, 12)
})

const sectionLabel = computed(() => {
  if (!query.value.trim()) {
    return recentItems.value.length > 0 ? '最近查看 / 自选观察' : '自选观察快捷直达'
  }
  return `匹配结果 (${displayItems.value.length})`
})

watch(query, val => {
  activeIdx.value = 0
  if (debounceTimer) clearTimeout(debounceTimer)
  const trimmed = val.trim()
  if (!trimmed) {
    remoteItems.value = []
    return
  }
  // If user typed ASCII letters (e.g. pinyin initials 'trx'), boost with backend /market/search
  const hasAsciiLetters = /[a-zA-Z]/.test(trimmed)
  if (!hasAsciiLetters && localMatches.value.length >= 5) {
    remoteItems.value = []
    return
  }
  debounceTimer = setTimeout(async () => {
    remoteSearching.value = true
    try {
      const res = await searchStocks(trimmed, 10)
      remoteItems.value = (res || [])
        .filter(r => r.stock_code && /^\d{6}$/.test(r.stock_code))
        .map(r => ({ code: r.stock_code, name: r.stock_name, industry: r.market }))
    } catch {
      remoteItems.value = []
    } finally {
      remoteSearching.value = false
    }
  }, 150)
})

function openDialog() {
  visible.value = true
  activeIdx.value = 0
  void ensureIndexLoaded()
  void watchlistStore.ensureLoaded()
}

function focusInput() {
  void nextTick(() => {
    inputRef.value?.focus()
    inputRef.value?.select()
  })
}

function moveActive(delta: number) {
  const len = displayItems.value.length
  if (len === 0) return
  activeIdx.value = (activeIdx.value + delta + len) % len
}

function confirmActive() {
  const item = displayItems.value[activeIdx.value]
  if (item) goStock(item)
}

function goStock(item: PaletteStockItem) {
  saveRecent(item)
  visible.value = false
  router.push(`/stock/${item.code}`)
}

async function toggleStar(item: PaletteStockItem) {
  try {
    const added = await watchlistStore.toggle(item.code, item.name, 'global-search')
    ElMessage.success(added ? `已收藏 ${item.name}` : `已取消收藏 ${item.name}`)
  } catch {
    ElMessage.error('更新自选失败')
  }
}

function openLhb(item: PaletteStockItem) {
  saveRecent(item)
  drawerCode.value = item.code
  drawerName.value = item.name
  visible.value = false
  lhbVisible.value = true
}

function openAuctionCurve(item: PaletteStockItem) {
  saveRecent(item)
  drawerCode.value = item.code
  drawerName.value = item.name
  visible.value = false
  tickVisible.value = true
}

function handleGlobalKeydown(e: KeyboardEvent) {
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k') {
    e.preventDefault()
    if (visible.value) visible.value = false
    else openDialog()
    return
  }
  if (e.key === '/' && !visible.value) {
    const tag = (e.target as HTMLElement | null)?.tagName?.toLowerCase()
    const isEditable = (e.target as HTMLElement | null)?.isContentEditable
    if (tag !== 'input' && tag !== 'textarea' && !isEditable) {
      e.preventDefault()
      openDialog()
    }
  }
}

onMounted(() => {
  window.addEventListener('keydown', handleGlobalKeydown)
})

onBeforeUnmount(() => {
  window.removeEventListener('keydown', handleGlobalKeydown)
  if (debounceTimer) clearTimeout(debounceTimer)
})
</script>

<style lang="scss" scoped>
.global-search-wrap {
  display: inline-flex;
  align-items: center;
}

.search-trigger {
  display: inline-flex;
  align-items: center;
  gap: 8px;
  height: 32px;
  padding: 0 10px 0 12px;
  border-radius: 999px;
  border: 1px solid #dbe2ee;
  background: #f8fafc;
  color: #64748b;
  font-size: 12.5px;
  cursor: pointer;
  transition: all 0.15s ease;

  &:hover {
    border-color: #3b82f6;
    background: #ffffff;
    color: #0f172a;
  }

  .trigger-icon {
    font-size: 14px;
    color: #3b82f6;
  }

  .trigger-text {
    min-width: 130px;
    text-align: left;
  }

  .trigger-kbd {
    font-size: 10.5px;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    padding: 1px 5px;
    border-radius: 4px;
    border: 1px solid #cbd5e1;
    background: #fff;
    color: #475569;
  }
}

.palette-input-row {
  display: flex;
  align-items: center;
  gap: 8px;
  padding-bottom: 10px;
  border-bottom: 1px solid #e2e8f0;

  .palette-icon {
    font-size: 17px;
    color: #2563eb;
  }

  .palette-input {
    flex: 1;
    border: none;
    outline: none;
    font-size: 14px;
    color: #0f172a;
    background: transparent;
  }

  .esc-kbd {
    font-size: 10.5px;
    padding: 2px 6px;
    border-radius: 4px;
    border: 1px solid #cbd5e1;
    color: #64748b;
    cursor: pointer;
  }
}

.palette-body {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.palette-section-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 11.5px;
  color: #64748b;

  .palette-hint {
    font-size: 11px;
    color: #94a3b8;
  }
}

.palette-empty {
  text-align: center;
  padding: 28px 12px;
  font-size: 13px;
  color: #94a3b8;
}

.palette-list {
  display: flex;
  flex-direction: column;
  gap: 4px;
  max-height: 360px;
  overflow-y: auto;
}

.palette-item {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 8px 10px;
  border-radius: 7px;
  cursor: pointer;
  border: 1px solid transparent;

  &.active,
  &:hover {
    background: #f1f5f9;
    border-color: #dbeafe;
  }

  .item-left {
    display: flex;
    align-items: center;
    gap: 8px;
    min-width: 0;
  }

  .item-name {
    font-size: 13.5px;
    font-weight: 700;
    color: #0f172a;
  }

  .item-code {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    font-size: 12px;
    color: #2563eb;
  }

  .item-ind {
    font-size: 11px;
    padding: 1px 6px;
    border-radius: 4px;
    background: #e2e8f0;
    color: #475569;
  }

  .item-actions {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    flex-shrink: 0;
  }

  .act-btn {
    display: inline-flex;
    align-items: center;
    gap: 3px;
    border: 1px solid #cbd5e1;
    background: #ffffff;
    color: #334155;
    border-radius: 4px;
    padding: 2px 7px;
    font-size: 11.5px;
    cursor: pointer;

    &:hover {
      border-color: #2563eb;
      color: #2563eb;
    }

    &.starred {
      border-color: #f59e0b;
      color: #d97706;
      background: #fffbeb;
    }

    &.is-blue {
      border-color: #bfdbfe;
      color: #1d4ed8;
      background: #eff6ff;
    }
  }
}

@media (max-width: 768px) {
  .search-trigger {
    padding: 0 8px;
    .trigger-text,
    .trigger-kbd {
      display: none;
    }
  }
}
</style>
