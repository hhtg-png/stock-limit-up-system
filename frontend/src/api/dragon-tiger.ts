import axios from 'axios'
import type {
  AuctionOpportunitiesData,
  DragonTigerListData,
  DragonTigerStockInstitutionEntry,
  OfficialLimitUpStatsData
} from '@/types/dragon-tiger'

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 30000
})

export async function getDragonTigerList(params: {
  board_type: 'all' | 'org' | 'hot_money'
  trade_date?: string
  force?: boolean
}): Promise<{ data: DragonTigerListData; cache_hit?: boolean }> {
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

export async function getOfficialLimitUpStats(params?: {
  trade_date?: string
  force?: boolean
}): Promise<{ data: OfficialLimitUpStatsData; cache_hit?: boolean }> {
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
}): Promise<{ data: AuctionOpportunitiesData; cache_hit?: boolean }> {
  const { data } = await api.get('/dragon-tiger/auction-opportunities', { params })
  return data
}
