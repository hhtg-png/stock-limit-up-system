import axios from 'axios'

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 30000
})

export interface L2AgentStatus {
  configured: boolean
  online: boolean
  client_window?: string
  window_count?: number
  wine_rss_mb?: number
  vnc_running?: boolean
  last_code?: string | null
  last_snap_ts?: number
  message?: string
}

export interface L2BigTickItem {
  time: string
  price: number
  vol: number
  amt_wan: number
  side: string
  side_label: string
}

export interface L2BigOrderSession {
  key: string
  label: string
  range: string
  count: number
  buy_wan: number
  sell_wan: number
  match_wan: number
  net_wan: number
  top_ticks: L2BigTickItem[]
}

export interface L2BurstCluster {
  start_time: string
  end_time: string
  side: string
  side_label: string
  tick_count: number
  total_vol: number
  total_wan: number
  price_start: number
  price_end: number
}

export interface L2FullDayBigOrders {
  stock_code: string
  min_amount_wan: number
  fetch_ms: number
  total_ticks: number
  first_time: string | null
  last_time: string | null
  big_count: number
  total_buy_wan: number
  total_sell_wan: number
  total_net_wan: number
  sessions: L2BigOrderSession[]
  burst_clusters: L2BurstCluster[]
  top_ticks: L2BigTickItem[]
  chronological_ticks: L2BigTickItem[]
}

export interface L2TimelineEntry {
  id: string
  stock_code: string
  trade_date: string
  captured_at: string
  captured_full: string
  trigger_type: string
  trigger_label: string
  window_title: string
  latency_ms: number
  filename: string
  size_bytes: number
  image_url: string
}

export interface L2TimelineResponse {
  stock_code: string
  trade_date: string
  available_dates: string[]
  count: number
  items: L2TimelineEntry[]
}

export interface L2PanoramaResponse {
  ok: boolean
  views: string[]
  meta: {
    stock_code: string
    captured_at: string
    ts: number
    latency_ms: number
    from_cache: boolean
    window_title: string
    view_urls: {
      overview: string
      jgjs: string
      price_vol: string
    }
  }
  archived?: L2TimelineEntry
}

export interface L2AnalysisPacket {
  stock_code: string
  stock_name: string
  generated_at: string
  l2_agent: L2AgentStatus
  snap_url: string
  price?: Record<string, any> | null
  auction?: Record<string, any> | null
  valuation?: Record<string, any> | null
  abnormal_current?: any[]
  limit_up?: Record<string, any> | null
  capital_flow_recent?: any[]
  full_day_big_orders?: L2FullDayBigOrders | null
  dragon_tiger?: any[]
  anomalies?: any[]
  timeline?: L2TimelineResponse
  ai_prompt_markdown: string
}

export type L2Region =
  | 'full'
  | 'intraday'
  | 'orderbook'
  | 'deals'
  | 'big_entrust'
  | 'jgjs'
  | 'price_vol'

export async function getL2AgentStatus(): Promise<L2AgentStatus> {
  const { data } = await api.get('/l2-agent/status')
  return data
}

export async function getL2AnalysisPacket(
  stockCode: string,
  params?: { include_image?: boolean; region?: L2Region; force?: boolean }
): Promise<L2AnalysisPacket> {
  const { data } = await api.get(`/l2-agent/packet/${stockCode}`, { params })
  return data
}

export async function captureL2Panorama(
  stockCode: string,
  params?: { force?: boolean; save_to_timeline?: boolean }
): Promise<L2PanoramaResponse> {
  const { data } = await api.post(`/l2-agent/panorama/${stockCode}`, null, { params })
  return data
}

export async function getL2FullDayBigTicks(
  stockCode: string,
  params?: { min_wan?: number; force?: boolean }
): Promise<L2FullDayBigOrders> {
  const { data } = await api.get(`/l2-agent/big-ticks/${stockCode}`, { params })
  return data
}

export async function getL2Timeline(
  stockCode: string,
  tradeDate?: string
): Promise<L2TimelineResponse> {
  const { data } = await api.get(`/l2-agent/timeline/${stockCode}`, {
    params: tradeDate ? { trade_date: tradeDate } : undefined
  })
  return data
}

export async function captureL2TimelineNow(
  stockCode: string,
  label = '手动定格'
): Promise<L2TimelineEntry> {
  const { data } = await api.post(`/l2-agent/timeline/${stockCode}/capture`, null, {
    params: { label }
  })
  return data
}

export async function fetchL2SnapshotBlob(
  stockCode: string,
  params?: { region?: L2Region; force?: boolean }
): Promise<{
  blobUrl: string
  latencyMs: number
  cacheHit: boolean
  windowTitle: string
}> {
  const resp = await api.get(`/l2-agent/snap/${stockCode}`, {
    params: {
      region: params?.region || 'full',
      force: params?.force ? 'true' : 'false',
      _t: Date.now()
    },
    responseType: 'blob'
  })
  const blobUrl = URL.createObjectURL(resp.data)
  const latencyMs = Number(resp.headers['x-l2-latency-ms'] || 0)
  const cacheHit = String(resp.headers['x-l2-cache'] || '').toUpperCase() === 'HIT'
  let windowTitle = ''
  try {
    windowTitle = decodeURIComponent(resp.headers['x-l2-window-title'] || '')
  } catch {
    windowTitle = resp.headers['x-l2-window-title'] || ''
  }
  return { blobUrl, latencyMs, cacheHit, windowTitle }
}
