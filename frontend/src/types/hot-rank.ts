export type HotRankSourceKey = 'ths_1h' | 'ths_24h' | 'eastmoney' | 'xueqiu'

export interface HotRankSourceMeta {
  key: HotRankSourceKey
  label: string
  weight: number
}

export interface HotRankSourceEntry {
  rank: number
  change_pct: number | null
  raw_score: number | null
  rank_change: number | null
}

export interface HotRankStockItem {
  rank: number
  code: string
  name: string
  heat_score: number
  board_count: number
  best_rank: number
  avg_rank: number
  rank_std: number
  consensus_score: number | null
  change_pct: number | null
  is_limit_up: boolean
  is_limit_down: boolean
  concepts: string[]
  popularity_tag: string
  sources: Partial<Record<HotRankSourceKey, HotRankSourceEntry>>
}

export interface HotRankConceptItem {
  rank: number
  code: string
  name: string
  change_pct: number | null
  hot_tag: string
  limit_up_tag: string
  raw_score: number | null
  rank_change: number | null
  change_rank: number | null
}

export interface HotRankKpi {
  total_stocks: number
  limit_up_count: number
  limit_down_count: number
  up_count: number
  down_count: number
  flat_count: number
  avg_change_pct: number
  full_coverage_count: number
  resonance_count: number
  active_sources: number
}

export interface HotRankSourceStatus {
  ok: boolean
  count: number
  error: string
}

export interface HotRankSummaryResponse {
  generated_at: string
  cache_hit?: boolean
  source_meta: HotRankSourceMeta[]
  source_status: Record<string, HotRankSourceStatus>
  kpi: HotRankKpi
  stocks: HotRankStockItem[]
  concepts: HotRankConceptItem[]
}

export interface MarketBreadthBucket {
  key: string
  label: string
  count: number
  tone: 'up' | 'flat' | 'down'
}

export interface MarketBreadthResponse {
  available: boolean
  trade_date: string
  total_count: number
  up_count: number
  flat_count: number
  down_count: number
  up_ratio: number
  buckets: MarketBreadthBucket[]
}
