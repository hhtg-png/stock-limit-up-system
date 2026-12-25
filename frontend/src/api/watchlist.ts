import axios from 'axios'

export interface WatchlistItem {
  id: number
  stock_code: string
  stock_name: string
  group_name: string
  note: string
  source_page: string
  created_at?: string | null
  updated_at?: string | null
}

export interface WatchlistQuoteItem extends WatchlistItem {
  price?: number | null
  change_pct?: number | null
  open_change_pct?: number | null
  turnover_rate?: number | null
  amount_wan?: number | null
  circulating_value_yi?: number | null
  hot_rank?: number | null
  heat_score?: number | null
  board_count?: number | null
}

export interface WatchlistUpsertPayload {
  stock_code: string
  stock_name?: string
  group_name?: string
  note?: string
  source_page?: string
}

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 30000
})

export async function getWatchlist(groupName?: string): Promise<{ items: WatchlistItem[] }> {
  const { data } = await api.get('/watchlist', {
    params: groupName ? { group_name: groupName } : {}
  })
  return data
}

export async function getWatchlistWithQuotes(groupName?: string): Promise<{ items: WatchlistQuoteItem[] }> {
  const { data } = await api.get('/watchlist/quotes', {
    params: groupName ? { group_name: groupName } : {}
  })
  return data
}

export async function upsertWatchlistItem(payload: WatchlistUpsertPayload): Promise<{ action: string; item: WatchlistItem }> {
  const { data } = await api.post('/watchlist', payload)
  return data
}

export async function deleteWatchlistItem(stockCode: string): Promise<{ deleted: boolean; stock_code: string }> {
  const { data } = await api.delete(`/watchlist/${stockCode}`)
  return data
}
