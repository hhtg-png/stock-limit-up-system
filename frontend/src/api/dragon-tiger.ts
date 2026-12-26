import axios from 'axios'
import type {
  AnomalyItem,
  AuctionOpportunitiesData,
  DepartmentDetailResponse,
  DragonTigerListData,
  DragonTigerStockInstitutionEntry,
  HiThinkSignalsMap,
  HiThinkStatusResponse,
  HotTopicItem,
  NewsFlashItem,
  NoticeDetailData,
  OfficialLimitUpStatsData,
  SkyrocketItem,
  StockCapitalFlowResponse,
  StockFinancialsBundle,
  StockIntelBundle,
  StockProfileBundle,
  WatchlistNoticeScanResponse,
  WatchlistPulseResponse
} from '@/types/dragon-tiger'

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 30000
})

export async function getHiThinkStatus(): Promise<HiThinkStatusResponse> {
  const { data } = await api.get('/dragon-tiger/status')
  return data
}

export async function syncHiThinkArchive(params?: {
  trade_date?: string
  force?: boolean
}): Promise<{ configured: boolean; archived: { archive_type: string; trade_date: string }[]; errors: Record<string, string> }> {
  const { data } = await api.post('/dragon-tiger/archive/sync', null, { params })
  return data
}

export async function getHiThinkSignalsMap(tradeDate?: string): Promise<HiThinkSignalsMap> {
  const { data } = await api.get('/dragon-tiger/signals-map', {
    params: tradeDate ? { trade_date: tradeDate } : {}
  })
  return data
}

export async function getDragonTigerList(params: {
  board_type: 'all' | 'org' | 'hot_money'
  trade_date?: string
  force?: boolean
}): Promise<{ data: DragonTigerListData; cache_hit?: boolean; source?: string }> {
  const { data } = await api.get('/dragon-tiger/list', { params })
  return data
}

export async function getDragonTigerStockDetail(
  stockCode: string,
  tradeDate?: string
): Promise<{ data: { thscode: string; trade_date: string; item: DragonTigerStockInstitutionEntry[] } }> {
  const { data } = await api.get(`/dragon-tiger/stock/${stockCode}`, {
    params: tradeDate ? { trade_date: tradeDate } : {}
  })
  return data
}

export async function getDepartmentDetail(
  departmentId: string,
  params?: {
    page?: number
    size?: number
    min_net_buy_amount?: number
    sort_field?: 'trade_date' | 'change_ratio' | 'net_buy_amount'
    sort_dir?: 'asc' | 'desc'
    force?: boolean
  }
): Promise<DepartmentDetailResponse> {
  const { data } = await api.get(`/dragon-tiger/department/${encodeURIComponent(departmentId)}`, { params })
  return data
}

export async function getStockIntelBundle(
  stockCode: string,
  params?: { trade_date?: string; force?: boolean }
): Promise<StockIntelBundle> {
  const { data } = await api.get(`/dragon-tiger/stock/${encodeURIComponent(stockCode)}/intel`, { params })
  return data
}

export async function getStockProfileBundle(
  stockCode: string,
  params?: { force?: boolean }
): Promise<StockProfileBundle> {
  const { data } = await api.get(`/dragon-tiger/stock/${encodeURIComponent(stockCode)}/profile`, { params })
  return data
}

export async function getStockFinancialsBundle(
  stockCode: string,
  params?: { period?: 'quarterly' | 'annual'; force?: boolean }
): Promise<StockFinancialsBundle> {
  const { data } = await api.get(`/dragon-tiger/stock/${encodeURIComponent(stockCode)}/financials`, { params })
  return data
}

export async function getStockCapitalFlow(
  stockCode: string,
  days = 15
): Promise<StockCapitalFlowResponse> {
  const { data } = await api.get(`/dragon-tiger/stock/${encodeURIComponent(stockCode)}/capital-flow`, {
    params: { days }
  })
  return data
}

export async function getNoticeDetail(seq: string): Promise<{ data: NoticeDetailData; cache_hit?: boolean }> {
  const { data } = await api.get(`/dragon-tiger/notice/${encodeURIComponent(seq)}`)
  return data
}

export async function getOfficialLimitUpStats(params?: {
  trade_date?: string
  force?: boolean
}): Promise<{ data: OfficialLimitUpStatsData; cache_hit?: boolean; source?: string }> {
  const { data } = await api.get('/dragon-tiger/limit-stats', { params })
  return data
}

export async function getAuctionOpportunities(params?: {
  trade_date?: string
  market?: string
  exclude_st?: boolean
  page?: number
  size?: number
  force?: boolean
}): Promise<{ data: AuctionOpportunitiesData; cache_hit?: boolean; source?: string }> {
  const { data } = await api.get('/dragon-tiger/auction-opportunities', { params })
  return data
}

export async function getSkyrocketList(params?: {
  period?: 'hour' | 'day'
  limit?: number
  force?: boolean
}): Promise<{ data: { timestamp?: number; item: SkyrocketItem[] }; cache_hit?: boolean }> {
  const { data } = await api.get('/dragon-tiger/skyrocket', { params })
  return data
}

export async function getAnomalyList(params?: {
  tag_codes?: string
  force?: boolean
}): Promise<{ data: { timestamp?: number; item: AnomalyItem[]; available?: boolean; notice?: string }; cache_hit?: boolean }> {
  const { data } = await api.get('/dragon-tiger/anomalies', { params })
  return data
}

export async function getNewsFlash(params?: {
  tag_id?: number
  seq?: string
  force?: boolean
}): Promise<{ data: { items: NewsFlashItem[] }; cache_hit?: boolean }> {
  const { data } = await api.get('/dragon-tiger/flash', { params })
  return data
}

export async function getHotTopics(params?: {
  limit?: number
  important_only?: boolean
  force?: boolean
}): Promise<{ data: { items: HotTopicItem[]; has_more?: boolean }; cache_hit?: boolean }> {
  const { data } = await api.get('/dragon-tiger/topics', { params })
  return data
}

export async function scanWatchlistNotices(payload: {
  stock_codes: string[]
  days?: number
  force?: boolean
}): Promise<WatchlistNoticeScanResponse> {
  const { data } = await api.post('/dragon-tiger/watchlist-notice-scan', payload)
  return data
}

export async function getWatchlistPulse(): Promise<WatchlistPulseResponse> {
  const { data } = await api.get('/dragon-tiger/watchlist-pulse')
  return data
}
