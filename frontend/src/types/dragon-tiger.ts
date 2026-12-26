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
}

export interface DragonTigerStockInstitutionEntry {
  range_days: number
  start_date?: string
  end_date?: string
  org_buy_value?: number | null
  org_sell_value?: number | null
  org_net_value?: number | null
  org_buy_num?: number | null
  org_sell_num?: number | null
  org_net_rate?: number | null
  buy_departments?: DragonTigerDepartment[]
  sell_departments?: DragonTigerDepartment[]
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
