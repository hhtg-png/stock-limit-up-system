import { defineStore } from 'pinia'
import { computed, ref } from 'vue'
import {
  deleteWatchlistItem,
  getWatchlist,
  upsertWatchlistItem,
  type WatchlistItem,
  type WatchlistUpsertPayload
} from '@/api/watchlist'

export const useWatchlistStore = defineStore('watchlist', () => {
  const items = ref<WatchlistItem[]>([])
  const loaded = ref(false)
  const loading = ref(false)

  const codeSet = computed(() => new Set(items.value.map(i => i.stock_code)))

  function has(code: string | null | undefined): boolean {
    if (!code) return false
    return codeSet.value.has(code.trim())
  }

  async function ensureLoaded() {
    if (loaded.value || loading.value) return
    await reload()
  }

  async function reload() {
    loading.value = true
    try {
      const res = await getWatchlist()
      items.value = res.items || []
      loaded.value = true
    } catch (err) {
      console.error('Failed to load watchlist', err)
    } finally {
      loading.value = false
    }
  }

  async function upsert(payload: WatchlistUpsertPayload) {
    const res = await upsertWatchlistItem(payload)
    const idx = items.value.findIndex(i => i.stock_code === res.item.stock_code)
    if (idx >= 0) {
      items.value.splice(idx, 1, res.item)
    } else {
      items.value.unshift(res.item)
    }
    loaded.value = true
    return res
  }

  async function remove(stockCode: string) {
    await deleteWatchlistItem(stockCode)
    items.value = items.value.filter(i => i.stock_code !== stockCode)
  }

  async function toggle(stockCode: string, stockName: string, sourcePage = '', groupName = '明日核心') {
    if (has(stockCode)) {
      await remove(stockCode)
      return false
    }
    await upsert({
      stock_code: stockCode,
      stock_name: stockName,
      group_name: groupName,
      source_page: sourcePage
    })
    return true
  }

  return {
    items,
    loaded,
    loading,
    codeSet,
    has,
    ensureLoaded,
    reload,
    upsert,
    remove,
    toggle
  }
})
