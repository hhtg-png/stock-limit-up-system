import axios from 'axios'

const api = axios.create({
  baseURL: '/api/v1',
  timeout: 25000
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
  dragon_tiger?: any[]
  anomalies?: any[]
  ai_prompt_markdown: string
}

export type L2Region = 'full' | 'intraday' | 'orderbook' | 'deals'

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
