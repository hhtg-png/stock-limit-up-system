import type { LimitUpRealtime } from '@/types/limit-up'

export function formatLimitUpContextTime(value: string | undefined | null): string {
  const match = value?.trim().match(/^(?:\d{4}-\d{2}-\d{2}[T ])?(\d{1,2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?(?:Z|[+-]\d{2}:\d{2})?$/)
  if (!match) return '—'
  const [, hours, minutes, seconds = '00'] = match
  if (Number(hours) > 23 || Number(minutes) > 59 || Number(seconds) > 59) return '—'
  return `${hours.padStart(2, '0')}:${minutes}:${seconds}`
}

export function formatOpeningChangePct(value: number | undefined | null): string {
  if (value == null || !Number.isFinite(value)) return '—'
  const rounded = Number(value.toFixed(2))
  return `${rounded > 0 ? '+' : ''}${rounded.toFixed(2)}%`
}

export function getLimitUpStatus(item: Pick<LimitUpRealtime, 'today_touched_limit_up' | 'current_status' | 'is_sealed'>): string {
  if (item.today_touched_limit_up === false || item.current_status === 'untouched') return '未触板'
  if (item.today_touched_limit_up === null) return '待确认'
  return item.is_sealed ? '封板' : '炸板'
}

export function getTodayBoardCount(item: Pick<LimitUpRealtime, 'today_touched_limit_up' | 'current_status' | 'continuous_limit_up_days'>): number | null {
  if (item.today_touched_limit_up === false || item.current_status === 'untouched') return 0
  if (item.today_touched_limit_up === null) return null
  return item.continuous_limit_up_days > 0 ? item.continuous_limit_up_days : 1
}

function sortTime(value: string | undefined | null): string {
  const raw = value?.trim() || ''
  return /^(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d$/.test(raw) ? raw : ''
}

export function sortByYesterdayFinalSealTime<T extends Pick<LimitUpRealtime, 'stock_code' | 'yesterday_final_seal_time'>>(
  items: readonly T[], order: 'asc' | 'desc' = 'asc'
): T[] {
  return [...items].sort((a, b) => {
    const aTime = sortTime(a.yesterday_final_seal_time)
    const bTime = sortTime(b.yesterday_final_seal_time)
    if (Boolean(aTime) !== Boolean(bTime)) return aTime ? -1 : 1
    const timeOrder = aTime.localeCompare(bTime) * (order === 'desc' ? -1 : 1)
    return timeOrder || a.stock_code.localeCompare(b.stock_code)
  })
}

type OpeningChangeField = 'yesterday_open_change_pct' | 'today_open_change_pct'

type SealRow = Pick<LimitUpRealtime, 'first_limit_up_time' | 'final_seal_time' | 'first_reseal_time' | 'open_count' | 'is_sealed'>

export function firstReseal(row: SealRow): string {
  if (!(row.open_count > 0)) return ''
  const first = sortTime(row.first_limit_up_time)
  const candidate = sortTime(row.first_reseal_time) ||
    (row.open_count === 1 && row.is_sealed ? sortTime(row.final_seal_time) : '')
  return candidate >= '09:30:00' && candidate <= '15:00:00' && candidate > first ? candidate : ''
}

export function monitorSealTime(row: SealRow, final = false): string {
  const first = sortTime(final ? (row.is_sealed ? row.final_seal_time : null) : row.first_limit_up_time)
  if (first >= '09:30:00') return first
  if (first < '09:25:00') return ''
  return (!final && firstReseal(row)) || '竞价封板'
}

export function sortByLimitUpField<T extends SealRow & Pick<LimitUpRealtime, 'seal_amount' | 'is_one_word' | 'continuous_limit_up_days'>>(
  items: readonly T[], field: 'time' | 'reseal_time' | 'seal_amount' | 'continuous_days',
  order: 'asc' | 'desc' = field === 'time' || field === 'reseal_time' ? 'asc' : 'desc'
): T[] {
  return [...items].sort((a, b) => {
    if (field === 'time' || field === 'reseal_time') {
      const read = (row: T) => {
        if (field === 'reseal_time') return firstReseal(row)
        const first = sortTime(row.first_limit_up_time)
        return first >= '09:30:00' ? first : first >= '09:25:00' ? firstReseal(row) : ''
      }
      const aTime = read(a), bTime = read(b)
      if (Boolean(aTime) !== Boolean(bTime)) return aTime ? -1 : 1
      return aTime.localeCompare(bTime) * (order === 'asc' ? 1 : -1)
    }
    const key = field === 'seal_amount' ? 'seal_amount' : 'continuous_limit_up_days'
    const aValue = a[key], bValue = b[key]
    const aValid = typeof aValue === 'number' && Number.isFinite(aValue)
    const bValid = typeof bValue === 'number' && Number.isFinite(bValue)
    if (!aValid || !bValid) return aValid ? -1 : bValid ? 1 : 0
    const difference = (aValue - bValue) * (order === 'asc' ? 1 : -1)
    return difference || (field === 'seal_amount' ? Number(Boolean(b.is_one_word)) - Number(Boolean(a.is_one_word)) : 0)
  })
}

export function sortByOpeningChangePct<T extends Pick<LimitUpRealtime, 'stock_code' | OpeningChangeField>>(
  items: readonly T[], field: OpeningChangeField, order: 'asc' | 'desc' = 'desc'
): T[] {
  return [...items].sort((a, b) => {
    const aValue = a[field], bValue = b[field]
    const aValid = typeof aValue === 'number' && Number.isFinite(aValue)
    const bValid = typeof bValue === 'number' && Number.isFinite(bValue)
    if (aValid !== bValid) return aValid ? -1 : 1
    const difference = aValid && bValid ? (aValue - bValue) * (order === 'asc' ? 1 : -1) : 0
    return difference || a.stock_code.localeCompare(b.stock_code)
  })
}

function formatYi(value: number | undefined | null): string {
  return value == null || value === 0 ? '-' : (value / 10000).toFixed(2)
}

function escapeCsvCell(value: string | number): string {
  const text = String(value)
  return /[",\r\n]/.test(text) ? `"${text.replace(/"/g, '""')}"` : text
}

export function buildLimitUpCsv(items: LimitUpRealtime[]): string {
  const headers = [
    '代码', '名称', '行情日期', '昨日日期', '连板', '首封时间', '昨日首封', '昨日终封', '昨日竞价', '今日竞价',
    '当前涨幅', '状态', '封单(万)', '成交额(亿)', '实际流通值(亿)', '涨停原因', '首次回封', '终封时间'
  ]
  const rows = items.map(item => [
    item.stock_code,
    item.stock_name,
    item.trade_date || '',
    item.previous_trade_date || '',
    getTodayBoardCount(item) ?? '—',
    monitorSealTime(item),
    formatLimitUpContextTime(item.yesterday_first_limit_up_time),
    formatLimitUpContextTime(item.yesterday_final_seal_time),
    formatOpeningChangePct(item.yesterday_open_change_pct),
    formatOpeningChangePct(item.today_open_change_pct),
    formatOpeningChangePct(item.change_pct),
    getLimitUpStatus(item),
    item.seal_amount?.toFixed(0) || '',
    formatYi(item.amount),
    formatYi(item.tradable_market_value),
    item.limit_up_reason || '',
    firstReseal(item),
    monitorSealTime(item, true)
  ])
  return [headers, ...rows].map(row => row.map(escapeCsvCell).join(',')).join('\n')
}
