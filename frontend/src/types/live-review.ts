export interface LiveReviewSectorItem {
  name: string
  attitude: string
  summary: string
  stocks: string[]
}

export interface LiveReviewStockItem {
  name: string
  code: string
  attitude: string
  summary: string
}

export interface LiveReviewItem {
  id: number
  anchor_name: string
  live_date: string
  title: string
  overview: string
  index_view: string
  sentiment_view: string
  next_day_plan: string
  risk_warning: string
  sectors: LiveReviewSectorItem[]
  stocks: LiveReviewStockItem[]
  key_quotes: string[]
  raw_markdown: string
  source_files: string[]
  transcript_chars: number
  model_name: string
  created_at?: string | null
  updated_at?: string | null
}

export interface LiveReviewAnchorStat {
  anchor_name: string
  count: number
  latest_date?: string | null
}

export interface LiveReviewListResponse {
  total: number
  items: LiveReviewItem[]
}

export interface LiveReviewAnchorsResponse {
  items: LiveReviewAnchorStat[]
}

export interface LiveReviewSingleResponse {
  item: LiveReviewItem | null
}
