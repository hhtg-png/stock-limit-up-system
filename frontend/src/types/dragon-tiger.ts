export interface DragonTigerConcept {
  name: string
}

export interface DragonTigerStockItem {
  thscode: string
  ticker: string
  name: string
  concept_list?: DragonTigerConcept[]
  change?: number | null
  net_value?: number | null
  net_rate?: number | null
  hot_rank?: number | null
  buy_value?: number | null
  sell_value?: number | null
  limit_reason?: string | null
  range_days?: number | null
  org_net_value?: number | null
  org_net_rate?: number | null
  org_buy_num?: number | null
  org_sell_num?: number | null
  amount?: number | null
  hot_money_net_value?: number | null
  hot_money_net_rate?: number | null
  hot_money_item_net_value?: number | null
  hot_money_item_net_rate?: number | null
  streak_days?: number
  chip_hints?: string[]
}

export interface DragonTigerHotMoneyGroup {
  name: string
  buying?: number | null
  rows: DragonTigerStockItem[]
}

export interface DragonTigerListData {
  timestamp?: number
  board_type: 'all' | 'org' | 'hot_money'
  trade_date: string
  count: number
  stock_count: number
  stock_items: DragonTigerStockItem[]
  hot_money_items: DragonTigerHotMoneyGroup[]
}

export interface DragonTigerDepartment {
  department_id?: string
  name: string
  seat_tag?: string
  seat_category?: 'org' | 'northbound' | 'retail' | 'quant' | 'youzi' | ''
  buy_value?: number | null
  sell_value?: number | null
  net_value?: number | null
  buy_ratio?: number | null
  sell_ratio?: number | null
  rise_prob_3day?: number | null
}

export interface ChipStructureTag {
  label: string
  type: 'danger' | 'warning' | 'success' | 'info' | 'primary'
  reason: string
}

export interface DragonTigerStockInstitutionEntry {
  range_days: number
  start_date?: string
  end_date?: string
  explanation?: string | null
  accum_amount?: number | null
  buy_total?: number | null
  sell_total?: number | null
  net_total?: number | null
  chip_tags?: ChipStructureTag[]
  org_buy_value?: number | null
  org_sell_value?: number | null
  org_net_value?: number | null
  org_buy_num?: number | null
  org_sell_num?: number | null
  org_net_rate?: number | null
  buy_departments?: DragonTigerDepartment[]
  sell_departments?: DragonTigerDepartment[]
}

export interface DepartmentClassicRecordData {
  department_id?: string
  department_name?: string
  organization_id?: string
  classic_record?: {
    thscode?: string
    name?: string
    board_pattern?: string
  } | null
}

export interface DepartmentHistoryItem {
  thscode: string
  name: string
  trade_date: string
  change_ratio?: number | null
  net_buy_amount?: number | null
  rank_type?: string | number | null
}

export interface DepartmentDetailResponse {
  department_id: string
  classic: DepartmentClassicRecordData
  history: {
    item: DepartmentHistoryItem[]
    pagination?: {
      page: number
      size: number
      total?: number | null
      has_next?: boolean
    }
  }
  cache_hit?: boolean
}

export interface OfficialLimitUpBoardLevel {
  board_level: string
  stock_count: number
  promotion_rate?: number | null
}

export interface OfficialLimitUpStatsData {
  trade_date: string
  seal_rate?: number | null
  open_stock_count: number
  limit_up_stock_count: number
  touched_limit_up_stock_count: number
  page_boards: OfficialLimitUpBoardLevel[]
  exact_boards: { board_num: number; stock_count: number }[]
}

export interface AuctionOpportunityItem {
  thscode: string
  ticker: string
  name: string
  warn_type: string
  warn_name?: string | null
  warn_timestamp?: number | null
  bid_price?: number | null
  bid_change_ratio?: number | null
  bid_amount?: number | null
  previous_amount?: number | null
  explain?: string | null
  grade?: string | null
}

export interface AuctionOpportunitiesData {
  trade_date: string
  mode: string
  item: AuctionOpportunityItem[]
  pagination: {
    page: number
    size: number
    total: number | null
    has_next: boolean
  }
}

export interface HiThinkTelemetry {
  date: string
  api_calls_today: number
  cache_hits_today: number
  db_hits_today: number
  total_requests_today: number
  cache_hit_rate: number
  memory_cache_entries: number
  last_error?: string | null
}

export interface HiThinkStatusResponse {
  configured: boolean
  provider: string
  telemetry: HiThinkTelemetry
}

export interface SkyrocketItem {
  thscode: string
  ticker: string
  name: string
  rank: number
  heat?: number | string | null
  rank_change?: number | null
  rank_trend?: string | null
  price?: number | null
  change_pct?: number | null
  turnover_rate?: number | null
  amount_wan?: number | null
}

export interface AnomalyItem {
  thscode: string
  stock_name: string
  tag_name?: string
  analysis_content?: string
  keyword_list?: string[]
}

export interface StockNoticeItem {
  seq: string
  guid?: string
  title: string
  time?: string
  date?: string
  pc_url?: string
  type?: string
  note_type?: string
  risk_keywords?: string[]
  is_risk?: boolean
}

export interface NoticeDetailData {
  seq: string
  guid?: string
  title?: string
  report_period?: string
  summary?: {
    notice_type?: string
    items?: { title: string; content: string }[]
  } | null
  monthly_report_interpretation?: any
}

export interface StockTimelineNewsItem {
  id: string
  type?: string
  title: string
  author?: string
  source?: string
  summary?: string
  publish_time_ms?: number
  jump_url?: string
  pic_url?: string
}

export interface HotRankTrendPoint {
  thscode?: string
  ticker?: string
  date: string
  date_ms?: number
  rank: number
}

export interface StockIntelBundle {
  stock_code: string
  thscode: string
  anomalies: AnomalyItem[]
  anomalies_available: boolean
  notices: StockNoticeItem[]
  timeline: StockTimelineNewsItem[]
  rank_trend: HotRankTrendPoint[]
  institution: {
    thscode?: string
    trade_date?: string
    item?: DragonTigerStockInstitutionEntry[]
  } | null
  errors: Record<string, string>
}

export interface NewsFlashItem {
  id: string
  seq: string
  title: string
  encoded_url?: string
  summary?: string
  tags?: { name?: string; score?: number }[] | string[]
  type?: string
  create_time_ms?: number
  update_time_ms?: number
}

export interface HotTopicItem {
  id: string
  title: string
  cover?: string
  url?: string
  type?: string
  propagation_chain?: string[] | string
  important_flag?: boolean
  pinned_flag?: boolean
  pin_label?: string
  source_created_at?: string
  source_updated_at?: string
}

export interface HiThinkSignalsMap {
  configured: boolean
  trade_date: string
  lhb_map: Record<
    string,
    {
      net_value: number
      org_net_value: number
      hot_money_net_value: number
      reason: string
      tag: string
    }
  >
  auction_map: Record<
    string,
    {
      warn_name: string
      bid_change_ratio?: number | null
      bid_amount?: number | null
      matched_count?: number
    }
  >
}

export interface WatchlistNoticeScanItem {
  stock_code: string
  thscode: string
  seq: string
  title: string
  date: string
  time: string
  pc_url: string
  type: string
  risk_keywords: string[]
  is_risk: boolean
}

export interface WatchlistNoticeScanResponse {
  scanned_count: number
  days: number
  risk_count: number
  risk_items: WatchlistNoticeScanItem[]
  recent_items: WatchlistNoticeScanItem[]
  errors: Record<string, string>
}

export interface WatchlistPulseResponse {
  configured: boolean
  watchlist_count: number
  trade_date: string
  lhb_hits: {
    stock_code: string
    stock_name: string
    net_value: number
    org_net_value: number
    hot_money_net_value: number
    reason: string
    tag: string
  }[]
  auction_hits: {
    stock_code: string
    stock_name: string
    warn_name: string
    bid_change_ratio?: number | null
    bid_amount?: number | null
  }[]
  anomalies: AnomalyItem[]
  anomalies_available: boolean
  badge_count: number
}

export interface StockPriceSnapshot {
  thscode?: string
  ticker?: string
  volume?: number | null
  turnover?: number | null
  last_price?: number | null
  price_change?: number | null
  price_change_ratio_pct?: number | null
  open_price?: number | null
  high_price?: number | null
  low_price?: number | null
  prev_price?: number | null
}

export interface StockAuctionSnapshot {
  thscode?: string
  ticker?: string
  name?: string
  auction_price?: number | null
  auction_pct?: number | null
  auction_volume?: number | null
  auction_amount?: number | null
  auction_unmatched?: number | null
  auction_turnover_pct?: number | null
  auction_yesterday_ratio_pct?: number | null
  auction_volume_ratio?: number | null
  pre_close_price?: number | null
  open_price?: number | null
  last_price?: number | null
  float_market_cap?: number | null
  auction_phase?: string | null
  data_status?: string | null
}

export interface StockValuationSnapshot {
  thscode?: string
  ticker?: string
  name?: string
  pe_ttm?: number | null
  pe_mrq?: number | null
  pb_mrq?: number | null
  ps_ttm?: number | null
  pcf_ttm?: number | null
}

export interface AbnormalMonitorItem {
  thscode?: string | null
  name?: string | null
  start_date_ms?: number | null
  end_date_ms?: number | null
  monitor_type?: number | null
  monitor_label?: string | null
}

export interface StockLhbMark {
  trade_date: string
  net_value?: number | null
  org_net_value?: number | null
  hot_money_net_value?: number | null
  buy_value?: number | null
  sell_value?: number | null
  reason?: string
}

export interface StockProfileBundle {
  stock_code: string
  thscode: string
  price: StockPriceSnapshot | null
  auction: StockAuctionSnapshot | null
  valuation: StockValuationSnapshot | null
  abnormal_current: AbnormalMonitorItem[]
  abnormal_history: AbnormalMonitorItem[]
  lhb_marks: StockLhbMark[]
  errors: Record<string, string>
}

export interface StockFinancialsBundle {
  stock_code: string
  thscode: string
  period: 'quarterly' | 'annual'
  valuation: StockValuationSnapshot | null
  highlights: {
    report?: string
    revenue_yoy?: number | null
    net_profit_yoy?: number | null
    operating_profit_yoy?: number | null
    gross_margin?: number | null
    net_margin?: number | null
    roe?: number | null
    debt_ratio?: number | null
    current_ratio?: number | null
  }
  income_trend: {
    label: string
    fiscal_year?: number
    fiscal_period?: string
    operating_income?: number | null
    parent_net_profit?: number | null
    net_profit?: number | null
    basic_eps?: number | null
    rd_expenses?: number | null
  }[]
  abilities: {
    ability: string
    indicators: { index_id: string; value: string | null }[]
  }[]
  errors: Record<string, string>
}

export interface StockCapitalFlowItem {
  date: string
  main_net: number
  small_net: number
  medium_net: number
  large_net: number
  super_large_net: number
  main_pct: number
  small_pct: number
  medium_pct: number
  large_pct: number
  super_large_pct: number
  close: number
  change_pct: number
}

export interface StockCapitalFlowResponse {
  stock_code: string
  items: StockCapitalFlowItem[]
  summary: {
    latest?: StockCapitalFlowItem | null
    sum_5d_main?: number
    sum_10d_main?: number
  }
  error?: string
}
