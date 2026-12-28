import axios from 'axios'

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 30000
})

export type AuctionRankingTab =
  | 'limit_up_bid'
  | 'yesterday_limit_up'
  | 'volume_surge'
  | 'grab'
  | 'dump_cancel'
  | 'yesterday_broken'
  | 'yesterday_failed'
  | 'yesterday_lhb'
  | 'auction_limit_up'
  | 'auction_limit_down'

export interface AuctionBenchmarkItem {
  thscode: string
  ticker: string
  name: string
  auction_pct?: number | null
  tags?: string[]
}

export interface AuctionZoneRow {
  stock_code: string
  stock_name: string
  board_label?: string
  concepts?: string[]
  seal_0915?: number | null
  seal_0920?: number | null
  seal_0925?: number | null
  pct_0915?: number | null
  pct_0920?: number | null
  pct_0925?: number | null
  auction_pct?: number | null
  auction_amount?: number | null
  auction_unmatched?: number | null
  current_price?: number | null
  current_change_pct?: number | null
  warn_name?: string
  withdraw_warning?: boolean
  is_one_word?: boolean
}

export interface AuctionDayZone {
  trade_date: string
  direction: 'up' | 'down'
  is_active: boolean
  has_checkpoints?: boolean
  one_word_count: number
  total_seal_yuan: number
  items: AuctionZoneRow[]
}

export interface AuctionOverviewResponse {
  configured: boolean
  active_date: string
  latest_date?: string
  snap_stage?: 'live' | 'final'
  live_auction_window?: boolean
  server_time?: string
  available_dates: string[]
  benchmark: AuctionBenchmarkItem[]
  red_zones: AuctionDayZone[]
  green_zone: AuctionDayZone
}

export interface AuctionTickPoint {
  time: string
  price: number
  pct: number | null
  volume_hands: number
  amount_yuan: number
}

export interface AuctionTicksResponse {
  stock_code: string
  stock_name?: string
  trade_date?: string
  pre_close?: number | null
  source?: 'realtime_ticks' | 'archive' | 'checkpoints' | 'hithink_snapshot' | 'none'
  live_auction_window?: boolean
  server_time?: string
  ticks: AuctionTickPoint[]
  checkpoints: {
    '0915'?: AuctionTickPoint | null
    '0920'?: AuctionTickPoint | null
    '0925'?: AuctionTickPoint | null
  }
}

export interface AuctionRankingRow {
  stock_code: string
  stock_name: string
  warn_name?: string
  warn_timestamp?: number | null
  board_label?: string
  concepts?: string[]
  auction_price?: number | null
  auction_pct?: number | null
  auction_amount?: number | null
  auction_unmatched?: number | null
  seal_amount_yuan?: number | null
  auction_turnover_pct?: number | null
  auction_yesterday_ratio_pct?: number | null
  auction_volume_ratio?: number | null
  float_market_cap?: number | null
  current_price?: number | null
  current_change_pct?: number | null
  current_amount?: number | null
  yesterday_change_pct?: number | null
  lhb_net_value?: number | null
  lhb_org_net_value?: number | null
  lhb_hot_money_net_value?: number | null
  lhb_trade_date?: string | null
  has_lhb?: boolean
  is_auction_limit_up?: boolean
  is_auction_limit_down?: boolean
}

export interface AuctionRankingResponse {
  tab: AuctionRankingTab
  trade_date: string
  prev_date?: string | null
  count: number
  items: AuctionRankingRow[]
}

export async function getAuctionOverview(params?: {
  trade_date?: string
  exclude_st?: boolean
  force?: boolean
}): Promise<AuctionOverviewResponse> {
  const { data } = await api.get('/auction-monitor/overview', { params })
  return data
}

export async function getAuctionRanking(params: {
  tab: AuctionRankingTab
  trade_date?: string
  market?: string
  exclude_st?: boolean
  force?: boolean
}): Promise<AuctionRankingResponse> {
  const { data } = await api.get('/auction-monitor/ranking', { params })
  return data
}

export async function captureAuctionCheckpoint(params?: {
  checkpoint?: '0915' | '0920' | '0925'
  trade_date?: string
}): Promise<{ captured: number; checkpoint: string; trade_date?: string }> {
  const { data } = await api.post('/auction-monitor/capture', null, { params })
  return data
}

export async function getStockAuctionTicks(
  stockCode: string,
  options?: { trade_date?: string; force?: boolean }
): Promise<AuctionTicksResponse> {
  const { data } = await api.get(`/auction-monitor/ticks/${stockCode}`, {
    params: {
      trade_date: options?.trade_date || undefined,
      force: Boolean(options?.force)
    }
  })
  return data
}

export async function backfillAuctionTicks(params?: {
  trade_date?: string
}): Promise<{
  trade_date: string
  stocks_processed: number
  rows_saved: number
  skipped?: boolean
  reason?: string
}> {
  const { data } = await api.post('/auction-monitor/backfill-ticks', null, { params })
  return data
}
