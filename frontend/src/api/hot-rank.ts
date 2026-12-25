import axios from 'axios'
import type { HotRankSummaryResponse, MarketBreadthResponse } from '@/types/hot-rank'

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 30000
})

export async function getHotRankSummary(force = false): Promise<HotRankSummaryResponse> {
  const { data } = await api.get('/hot-rank/summary', {
    params: force ? { force: true } : {}
  })
  return data
}

export async function getMarketBreadth(): Promise<MarketBreadthResponse> {
  const { data } = await api.get('/hot-rank/market-breadth')
  return data
}
