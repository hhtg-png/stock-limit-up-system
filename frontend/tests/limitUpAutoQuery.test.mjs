import { readFileSync } from 'node:fs'
import { resolve } from 'node:path'
import assert from 'node:assert/strict'
import test from 'node:test'
import ts from 'typescript'
import * as vue from 'vue'
import { createPinia, setActivePinia } from 'pinia'

const root = resolve(import.meta.dirname, '..')
const transpile = source => ts.transpileModule(source, { compilerOptions: { module: ts.ModuleKind.ES2022, target: ts.ScriptTarget.ES2022 } }).outputText
const storeCode = transpile(readFileSync(resolve(root, 'src/stores/limit-up.ts'), 'utf8'))
  .replace(/from ['"](pinia|vue)['"]/g, (_, name) => `from '${import.meta.resolve(name)}'`)
const { useLimitUpStore } = await import(`data:text/javascript,${encodeURIComponent(storeCode)}`)
const context = await import(`data:text/javascript,${encodeURIComponent(transpile(readFileSync(resolve(root, 'src/utils/limitUpContext.ts'), 'utf8')))}`)
const calendarCode = transpile(readFileSync(resolve(root, 'src/composables/useTradingCalendar.ts'), 'utf8'))
  .replace(/from ['"]vue['"]/g, `from '${import.meta.resolve('vue')}'`)
const { useTradingCalendar } = await import(`data:text/javascript,${encodeURIComponent(calendarCode)}`)
const flush = async () => { await new Promise(resolve => setImmediate(resolve)) }

const monitorCalendar = {
  dates: ['2026-10-22', '2026-10-23', '2026-10-26'], today: '2026-10-26',
  calendar_dates: ['2026-09-30', '2026-10-09', '2026-10-21', '2026-10-22', '2026-10-23', '2026-10-26'],
  latest_trade_date: '2026-10-26'
}

function loadView(view, autoResolve = true, options = {}) {
  setActivePinia(createPinia())
  const store = useLimitUpStore()
  const source = readFileSync(resolve(root, `src/views/${view}.vue`), 'utf8')
  const script = source.match(/<script setup lang="ts">([\s\S]*?)<\/script>/)[1]
  const ast = ts.createSourceFile(`${view}.ts`, script, ts.ScriptTarget.ES2022, true, ts.ScriptKind.TS)
  const code = transpile(ast.statements.filter(node => !ts.isImportDeclaration(node)).map(node => node.getText(ast)).join('\n'))
  const mounted = [], unmounted = [], requests = [], messages = [], calendarRequests = [], timers = new Map(), intervals = new Map()
  let now = 0, nextTimer = 0, exportedBlob
  const scope = {
    ...vue, ...context, useTradingCalendar,
    onMounted(callback) { mounted.push(callback) }, onUnmounted(callback) { unmounted.push(callback) },
    useLimitUpStore: () => store, useRouter: () => ({ push() {} }), dayjs: () => ({ format: () => '2026-10-26' }),
    getChinaDateString: () => options.todayProvider?.() ?? options.today ?? '2026-10-26',
    getLimitUpDates: () => {
      calendarRequests.push(true)
      return (options.getLimitUpDates ?? (async () => monitorCalendar))()
    },
    ElMessage: Object.fromEntries(['warning', 'error', 'success'].map(type => [type, value => messages.push([type, value])])),
    console: { error() {} }, document: { visibilityState: 'visible', createElement: () => ({ click() {} }) },
    Blob, URL: { createObjectURL(blob) { exportedBlob = blob; return 'blob:csv' }, revokeObjectURL() {} },
    window: {
      setTimeout(callback, delay) { const id = ++nextTimer; timers.set(id, { callback, due: now + delay }); return id },
      clearTimeout(id) { timers.delete(id) },
      setInterval(callback, delay) { const id = ++nextTimer; intervals.set(id, { callback, delay }); return id },
      clearInterval(id) { intervals.delete(id) }
    },
    clearInterval(id) { intervals.delete(id) },
    getRealtimeLimitUp(params) {
      let complete, fail
      const promise = new Promise((resolve, reject) => { complete = resolve; fail = reject })
      requests.push({ params, resolve: complete, reject: fail })
      if (autoResolve) complete({ trade_date: params.trade_date, data: [] })
      return promise
    }
  }
  const effects = vue.effectScope()
  const state = effects.run(() => new Function(...Object.keys(scope), `${code}\nreturn {
    filters, selectedDate, loading, refreshing, tableData, apiSort, applyFilters, applyPriceRange,
    handleCustomPriceChange, handleDateChange, resetFilters, refreshData,
    setSortBy: typeof setSortBy === 'undefined' ? undefined : setSortBy,
    setSortOrder: typeof setSortOrder === 'undefined' ? undefined : setSortOrder,
    effectiveOrder: typeof effectiveOrder === 'undefined' ? undefined : effectiveOrder,
    exportData,
    moveDate: typeof moveDate === 'undefined' ? undefined : moveDate,
    previousDate: typeof previousDate === 'undefined' ? undefined : previousDate,
    nextDate: typeof nextDate === 'undefined' ? undefined : nextDate,
    isDateDisabled: typeof isDateDisabled === 'undefined' ? undefined : isDateDisabled,
    loadNavigationDates: typeof loadNavigationDates === 'undefined' ? undefined : loadNavigationDates
  }`)(...Object.values(scope)))
  return {
    ...state, source, requests, messages, store, calendarRequests, intervals,
    setVisibility(value) { scope.document.visibilityState = value },
    async exportedCodes() { state.exportData(); return (await exportedBlob.text()).split('\n').slice(1).map(line => line.split(',')[0]) },
    async mount() { mounted.forEach(callback => callback()); await flush() },
    async tick() { for (const timer of [...intervals.values()]) timer.callback(); await flush() },
    async advance(ms) {
      now += ms
      for (const [id, timer] of [...timers]) if (timer.due <= now) { timers.delete(id); timer.callback() }
      await flush()
    },
    dispose() { unmounted.forEach(callback => callback()); effects.stop() }
  }
}

test('LimitUpList combines yesterday board choices with current boards, date navigation, clearing and reset', async () => {
  const state = loadView('LimitUpList')
  try {
    await state.mount()
    assert.match(state.source, /label="昨日连板天数"[\s\S]*?v-model="filters\.yesterdayBoardScope"[^>]*@change="applyFilters"/)
    state.filters.boardScope = 'exact-3'
    for (const [scope, min, exact] of [
      ['first', undefined, 1], ['exact-2', undefined, 2], ['exact-3', undefined, 3],
      ['exact-4', undefined, 4], ['exact-5', undefined, 5],
      ['min-2', 2, undefined], ['min-3', 3, undefined], ['min-4', 4, undefined], ['min-5', 5, undefined]
    ]) {
      state.filters.yesterdayBoardScope = scope
      const before = state.requests.length
      await state.applyFilters()
      const query = state.requests.at(-1).params
      assert.equal(state.requests.length, before + 1)
      assert.equal(query.continuous_days_exact, 3)
      assert.equal(query.yesterday_continuous_days, min, scope)
      assert.equal(query.yesterday_continuous_days_exact, exact, scope)
    }
    await state.moveDate(-1)
    assert.equal(state.requests.at(-1).params.trade_date, '2026-10-23')
    assert.equal(state.requests.at(-1).params.yesterday_continuous_days, 5)
    state.filters.yesterdayBoardScope = ''
    await state.applyFilters()
    assert.equal(state.requests.at(-1).params.yesterday_continuous_days, undefined)
    assert.equal(state.requests.at(-1).params.yesterday_continuous_days_exact, undefined)
    state.filters.yesterdayBoardScope = 'first'
    await state.resetFilters()
    assert.equal(state.filters.yesterdayBoardScope, '')
    assert.equal(state.requests.at(-1).params.continuous_days_exact, undefined)
    assert.equal(state.requests.at(-1).params.yesterday_continuous_days_exact, undefined)
  } finally { state.dispose() }
})

test('LimitUpList retains yesterday and current board intersections in selected cohort responses and exports', async () => {
  const state = loadView('LimitUpList')
  try {
    await state.mount()
    state.filters.boardScope = 'exact-3'
    state.filters.yesterdayBoardScope = 'exact-2'
    await state.applyFilters()
    const rows = [
      { stock_code: '000001', continuous_limit_up_days: 3, yesterday_continuous_days: 2 },
      { stock_code: '000002', continuous_limit_up_days: 2, yesterday_continuous_days: 2 },
      { stock_code: '000003', continuous_limit_up_days: 3, yesterday_continuous_days: 3 },
      { stock_code: '000004', continuous_limit_up_days: 3, yesterday_continuous_days: null },
      { stock_code: '000005', continuous_limit_up_days: 3, yesterday_continuous_days: 0 },
      { stock_code: '000006', continuous_limit_up_days: 3 }
    ]
    state.store.setSnapshot('2026-10-26', rows)
    assert.deepEqual(state.tableData.value.map(row => row.stock_code), ['000001'])
    state.store.applyDelta([
      { stock_code: '000001', yesterday_continuous_days: 3 },
      { stock_code: '000003', yesterday_continuous_days: 2 }
    ], [], '2026-10-26')
    assert.deepEqual(state.tableData.value.map(row => row.stock_code), ['000003'])
    assert.deepEqual(await state.exportedCodes(), ['000003'])
    state.filters.yesterdayBoardScope = 'min-2'
    await state.applyFilters()
    state.store.setSnapshot('2026-10-26', rows)
    assert.deepEqual(state.tableData.value.map(row => row.stock_code).sort(), ['000001', '000003'])
    state.filters.yesterdayBoardScope = 'first'
    await state.applyFilters()
    state.store.setSnapshot('2026-10-26', [
      ...rows, { stock_code: '000007', continuous_limit_up_days: 3, yesterday_continuous_days: 1 }
    ])
    assert.deepEqual(state.tableData.value.map(row => row.stock_code), ['000007'], 'yesterday zero and unknown are excluded from first boards')
    state.filters.yesterdayBoardScope = ''
    await state.applyFilters()
    state.store.setSnapshot('2026-10-26', rows)
    assert.deepEqual(state.tableData.value.map(row => row.stock_code).sort(), ['000001', '000003', '000004', '000005', '000006'])
  } finally { state.dispose() }
})

test('LimitUpList refreshes the complete yesterday cohort every 15 seconds and rejects destructive market snapshots', async () => {
  const state = loadView('LimitUpList', false)
  const day = '2026-10-26'
  try {
    await state.mount()
    state.requests[0].resolve({ trade_date: day, data: [] })
    await flush()
    state.filters.yesterdayBoardScope = 'exact-2'
    const query = state.applyFilters()
    await flush()
    assert.equal(state.store.acceptRealtimeUpdates, false)
    const fullCohort = [
      { stock_code: '000001', yesterday_continuous_days: 2, continuous_limit_up_days: 0, today_touched_limit_up: false, change_pct: -1.23 },
      { stock_code: '000002', yesterday_continuous_days: 2, continuous_limit_up_days: 3, today_touched_limit_up: true, change_pct: 10 }
    ]
    state.requests.at(-1).resolve({ trade_date: day, data: fullCohort })
    await query
    assert.deepEqual(state.tableData.value.map(row => row.stock_code).sort(), ['000001', '000002'])
    state.store.setRealtimeSnapshot(day, [fullCohort[1]])
    state.store.applyRealtimeDelta([], ['000001'], day)
    assert.deepEqual(state.tableData.value.map(row => row.stock_code).sort(), ['000001', '000002'])
    assert.deepEqual([...state.intervals.values()].map(timer => timer.delay), [15000])
    state.setVisibility('hidden')
    const before = state.requests.length
    await state.tick()
    assert.equal(state.requests.length, before)
    state.setVisibility('visible')
    await state.tick()
    assert.equal(state.requests.length, before + 1)
    assert.equal(state.requests.at(-1).params.yesterday_continuous_days_exact, 2)
    await state.tick()
    assert.equal(state.requests.length, before + 1, 'a slow cohort refresh remains a single in-flight request')
    state.requests.at(-1).resolve({ trade_date: day, data: [
      { ...fullCohort[0], change_pct: 1.05 }, fullCohort[1]
    ] })
    await flush()
    assert.equal(state.tableData.value.find(row => row.stock_code === '000001').change_pct, 1.05)
    assert.deepEqual((await state.exportedCodes()).sort(), ['000001', '000002'])
    state.filters.yesterdayBoardScope = ''
    const clear = state.applyFilters()
    await flush()
    assert.equal(state.store.acceptRealtimeUpdates, true)
    assert.deepEqual([...state.intervals.values()].map(timer => timer.delay), [90000])
    state.requests.at(-1).resolve({ trade_date: day, data: [fullCohort[1]] })
    await clear
    state.store.setRealtimeSnapshot(day, [fullCohort[1]])
    assert.deepEqual(state.tableData.value.map(row => row.stock_code), ['000002'])
  } finally { state.dispose() }
})

test('LimitUpList first-board filtering excludes untouched and unconfirmed yesterday members', async () => {
  const state = loadView('LimitUpList')
  try {
    await state.mount()
    state.filters.boardScope = 'first'
    state.filters.yesterdayBoardScope = 'first'
    await state.applyFilters()
    state.store.setSnapshot('2026-10-26', [
      { stock_code: '000001', yesterday_continuous_days: 1, continuous_limit_up_days: 0, today_touched_limit_up: false },
      { stock_code: '000002', yesterday_continuous_days: 1, continuous_limit_up_days: 0, today_touched_limit_up: null },
      { stock_code: '000003', yesterday_continuous_days: 1, continuous_limit_up_days: 1, today_touched_limit_up: true }
    ])
    assert.deepEqual(state.tableData.value.map(row => row.stock_code), ['000003'])
  } finally { state.dispose() }
})

test('LimitUpList reloads the calendar once across Friday to Monday, follows latest and preserves historical dates', async () => {
  for (const historical of [false, true]) {
    let clock = '2026-10-23'
    const state = loadView('LimitUpList', true, {
      todayProvider: () => clock,
      getLimitUpDates: async () => ({ ...monitorCalendar, today: clock,
        dates: monitorCalendar.dates.filter(day => day <= clock),
        calendar_dates: monitorCalendar.calendar_dates.filter(day => day <= clock),
        latest_trade_date: clock })
    })
    try {
      await state.mount()
      if (historical) {
        state.selectedDate.value = '2026-10-22'
        await state.handleDateChange()
      }
      await state.tick()
      assert.equal(state.calendarRequests.length, 1, 'same-day refresh reuses the calendar')
      clock = '2026-10-26'
      await state.tick()
      assert.equal(state.calendarRequests.length, 2, 'new China date reloads the calendar exactly once')
      assert.equal(state.isDateDisabled(new Date(2026, 9, 26)), false)
      const expected = historical ? '2026-10-22' : '2026-10-26'
      assert.equal(state.selectedDate.value, expected)
      assert.equal(state.requests.at(-1).params.trade_date, expected)
      assert.equal(state.store.acceptRealtimeUpdates, !historical)
      const requests = state.requests.length
      await state.tick()
      assert.equal(state.calendarRequests.length, 2)
      assert.equal(state.requests.length, requests + (historical ? 0 : 1))
    } finally { state.dispose() }
  }
})

test('LimitUpList blocks unknown calendar, holidays and weekends while allowing a real session with no stored rows', async () => {
  let resolveCalendar
  const state = loadView('LimitUpList', true, {
    getLimitUpDates: () => new Promise(resolve => { resolveCalendar = resolve })
  })
  try {
    await state.mount()
    assert.equal(state.requests.length, 0, 'wait for the authoritative calendar before querying')
    assert.equal(state.isDateDisabled(new Date(2026, 9, 22)), true)
    resolveCalendar(monitorCalendar)
    await flush()
    assert.equal(state.requests.length, 1)
    for (const [day, disabled] of [[1, true], [21, false], [22, false], [24, true], [25, true], [27, true]]) {
      assert.equal(state.isDateDisabled(new Date(2026, 9, day)), disabled, `October ${day}`)
    }
    state.selectedDate.value = '2026-10-21'
    await state.handleDateChange()
    assert.equal(state.requests.at(-1).params.trade_date, '2026-10-21')
    state.selectedDate.value = '2026-10-25'
    await state.handleDateChange()
    assert.equal(state.selectedDate.value, '2026-10-23')
    assert.equal(state.requests.some(request => request.params.trade_date === '2026-10-25'), false)
    assert.match(state.source, /:editable="false"/)
    assert.match(state.source, /:disabled-date="isDateDisabled"/)
  } finally { state.dispose() }
})

test('LimitUpList opens a weekend on the preceding session and keeps failed calendars disabled', async () => {
  const weekend = loadView('LimitUpList', true, {
    today: '2026-10-25', getLimitUpDates: async () => ({ ...monitorCalendar, today: '2026-10-25',
      calendar_dates: monitorCalendar.calendar_dates.filter(day => day <= '2026-10-25'), latest_trade_date: '2026-10-23' })
  })
  try {
    await weekend.mount()
    assert.equal(weekend.selectedDate.value, '2026-10-23')
    assert.deepEqual(weekend.requests.map(request => request.params.trade_date), ['2026-10-23'])
    assert.equal(weekend.store.acceptRealtimeUpdates, false)
  } finally { weekend.dispose() }
  let calendarOffline = true
  const failed = loadView('LimitUpList', true, { getLimitUpDates: async () => {
    if (calendarOffline) throw Error('calendar down')
    return monitorCalendar
  } })
  try {
    await failed.mount()
    await failed.applyFilters()
    assert.equal(failed.requests.length, 0)
    assert.equal(failed.isDateDisabled(new Date(2026, 9, 26)), true)
    calendarOffline = false
    await failed.loadNavigationDates()
    assert.equal(failed.requests.length, 1, 'calendar retry resumes the pending selected-day query')
    assert.equal(failed.isDateDisabled(new Date(2026, 9, 26)), false)
  } finally { failed.dispose() }
})

test('LimitUpList interprets picker cells in the local timezone', async () => {
  const originalTZ = process.env.TZ
  process.env.TZ = 'Pacific/Auckland'
  const state = loadView('LimitUpList')
  try {
    await state.mount()
    assert.equal(state.isDateDisabled(new Date(2026, 9, 21)), false)
    assert.equal(state.isDateDisabled(new Date(2026, 9, 24)), true)
  } finally {
    state.dispose()
    if (originalTZ === undefined) delete process.env.TZ
    else process.env.TZ = originalTZ
  }
})

test('LimitUpList date arrows query adjacent sessions and retain filters and explicit ordering', async () => {
  const state = loadView('LimitUpList')
  try {
    await state.mount()
    assert.equal(typeof state.moveDate, 'function')
    assert.equal(state.nextDate.value, '')
    state.filters.boardScope = 'exact-2'
    state.filters.reasonCategory = '机器人'
    await state.setSortOrder('desc')
    const before = state.requests.length
    await state.moveDate(-1)
    assert.equal(state.selectedDate.value, '2026-10-23', 'Monday goes to Friday')
    assert.equal(state.requests.length, before + 1)
    assert.equal(state.requests.at(-1).params.continuous_days_exact, 2)
    assert.equal(state.requests.at(-1).params.reason_category, '机器人')
    assert.equal(state.requests.at(-1).params.sort_order, 'desc')
    assert.equal(state.store.acceptRealtimeUpdates, false)
    await state.moveDate(1)
    assert.equal(state.selectedDate.value, '2026-10-26')
    assert.equal(state.store.acceptRealtimeUpdates, true)
    const latest = state.requests.length
    await state.moveDate(1)
    assert.equal(state.requests.length, latest, 'no future-day request')
    await state.moveDate(-1)
    await state.moveDate(-1)
    assert.equal(state.previousDate.value, '')
    const oldest = state.requests.length
    await state.moveDate(-1)
    assert.equal(state.requests.length, oldest, 'no request before the first archived session')
  } finally { state.dispose() }
})

test('LimitUpList date arrows use the displayed session after fallback and block duplicate clicks while loading', async () => {
  const state = loadView('LimitUpList', false)
  try {
    await state.mount()
    state.requests[0].resolve({ trade_date: '2026-10-23', is_fallback: true, data: [] })
    await flush()
    assert.equal(typeof state.moveDate, 'function')
    assert.equal(state.previousDate.value, '2026-10-22', 'fallback Friday goes directly to Thursday')
    const pending = state.moveDate(-1)
    await flush()
    assert.equal(state.requests.at(-1).params.trade_date, '2026-10-22')
    const before = state.requests.length
    await state.moveDate(-1)
    assert.equal(state.requests.length, before)
    state.requests.at(-1).resolve({ trade_date: '2026-10-22', data: [] })
    await pending
    assert.equal(state.nextDate.value, '2026-10-23')
  } finally { state.dispose() }
})

test('LimitUpList retries the adjacent session after a failed request instead of skipping an unseen date', async () => {
  const state = loadView('LimitUpList', false)
  try {
    await state.mount()
    state.requests[0].resolve({ trade_date: '2026-10-26', data: [] })
    await flush()
    const first = state.moveDate(-1)
    await flush()
    assert.equal(state.requests.at(-1).params.trade_date, '2026-10-23')
    state.requests.at(-1).reject(new Error('temporary network failure'))
    await first
    assert.equal(state.previousDate.value, '2026-10-23')
    const retry = state.moveDate(-1)
    await flush()
    assert.equal(state.requests.at(-1).params.trade_date, '2026-10-23')
    state.requests.at(-1).resolve({ trade_date: '2026-10-23', data: [] })
    await retry
    assert.equal(state.previousDate.value, '2026-10-22')
  } finally { state.dispose() }
})

for (const view of ['Dashboard', 'LimitUpList']) {
  test(`${view} queries fixed board counts exactly and clears threshold filters when switching`, async () => {
    const state = loadView(view)
    try {
      await state.mount()
      for (const [days, label] of [[2, '二板'], [3, '三板'], [4, '四板'], [5, '五板']]) {
        assert.match(state.source, new RegExp(`label="${label}"\\s+value="exact-${days}"`))
        state.filters.boardScope = `min-${days}`
        await state.applyFilters()
        assert.equal(state.requests.at(-1).params.continuous_days, days)
        assert.equal(state.requests.at(-1).params.continuous_days_exact, undefined)
        state.filters.boardScope = `exact-${days}`
        const before = state.requests.length
        await state.applyFilters()
        assert.equal(state.requests.length, before + 1)
        assert.equal(state.requests.at(-1).params.continuous_days_exact, days)
        assert.equal(state.requests.at(-1).params.continuous_days, undefined)
        state.filters.boardScope = ''
        await state.applyFilters()
        assert.equal(state.requests.at(-1).params.continuous_days_exact, undefined)
        assert.equal(state.requests.at(-1).params.continuous_days, undefined)
      }
    } finally { state.dispose() }
  })

  test(`${view} keeps the selected board count after market-wide websocket snapshots and deltas`, async () => {
    const state = loadView(view)
    try {
      await state.mount()
      for (const days of [2, 3, 4, 5]) {
        state.filters.boardScope = `exact-${days}`
        await state.applyFilters()
        const rows = [
          { stock_code: '000001', continuous_limit_up_days: days },
          { stock_code: '000002', continuous_limit_up_days: days + 1 },
          { stock_code: '000003', continuous_limit_up_days: 1 },
          { stock_code: '000005', continuous_limit_up_days: 0 }
        ]
        state.store.setRealtimeSnapshot('2026-10-26', rows)
        assert.deepEqual(state.tableData.value.map(row => row.stock_code), ['000001'])
        state.store.applyRealtimeDelta([
          { stock_code: '000001', continuous_limit_up_days: days + 1 },
          { stock_code: '000002', continuous_limit_up_days: days },
          { stock_code: '000004', continuous_limit_up_days: days }
        ], [], '2026-10-26')
        assert.deepEqual(state.tableData.value.map(row => row.stock_code).sort(), ['000002', '000004'])
        assert.deepEqual((await state.exportedCodes()).sort(), ['000002', '000004'])
        state.filters.boardScope = `min-${days}`
        await state.applyFilters()
        state.store.setRealtimeSnapshot('2026-10-26', rows)
        assert.deepEqual(state.tableData.value.map(row => row.stock_code).sort(), ['000001', '000002'])
        state.filters.boardScope = 'first'
        await state.applyFilters()
        state.store.setRealtimeSnapshot('2026-10-26', rows)
        assert.deepEqual(state.tableData.value.map(row => row.stock_code).sort(), ['000003', '000005'], 'first-board fallback must match the API for unknown zero counts')
      }
    } finally { state.dispose() }
  })

  test(`${view} queries each filter change once and ignores websocket changes`, async () => {
    const state = loadView(view)
    try {
      for (const name of ['boardScope', 'reasonCategory', 'status']) {
        assert.match(state.source, new RegExp(`<el-select[^>]*v-model="filters\\.${name}"[^>]*@change="applyFilters"`), `${name} must trigger its query handler`)
      }
      await state.mount()
      assert.equal(state.requests.length, 1, 'initial mount should issue one query')
      state.store.applyRealtimeDelta([{ stock_code: '000001', today_open_change_pct: 0 }], [], '2026-10-26')
      await flush()
      assert.equal(state.requests.length, 1, 'websocket data must not trigger HTTP queries')
      for (const [name, value, apiName] of [['boardScope', 'first', 'continuous_days_exact'], ['reasonCategory', '机器人', 'reason_category'], ['status', 'opened', 'status']]) {
        state.filters[name] = value
        await state.applyFilters()
        await flush()
        assert.equal(state.requests.at(-1).params[apiName], name === 'boardScope' ? 1 : value)
      }
      assert.equal(state.requests.length, 4)
      state.selectedDate.value = '2026-10-23'
      await state.handleDateChange()
      await flush()
      assert.equal(state.requests.length, 5)
      assert.equal(state.requests.at(-1).params.trade_date, '2026-10-23')
      assert.equal(state.store.acceptRealtimeUpdates, false)
      for (const [sort, direction] of [['yesterday_final_seal_time', 'asc'], ['yesterday_open_change_pct', 'desc'], ['today_open_change_pct', 'desc']]) {
        assert.equal(typeof state.setSortBy, 'function')
        await state.setSortBy(sort)
        await flush()
        assert.equal(state.requests.at(-1).params.sort_by, sort)
        assert.equal(state.requests.at(-1).params.sort_order, direction)
      }
    } finally { state.dispose() }
  })

  test(`${view} debounces custom prices and cancels pending inputs on preset or reset`, async () => {
    const state = loadView(view)
    try {
      await state.mount()
      state.filters.minPrice = '1'
      state.handleCustomPriceChange()
      state.filters.minPrice = '10'
      state.handleCustomPriceChange()
      state.filters.maxPrice = '20'
      state.handleCustomPriceChange()
      await state.advance(299)
      assert.equal(state.requests.length, 1)
      await state.advance(1)
      assert.equal(state.requests.length, 2)
      assert.equal(state.requests.at(-1).params.min_price, 10)
      assert.equal(state.requests.at(-1).params.max_price, 20)
      state.filters.minPrice = '15'
      state.handleCustomPriceChange()
      await state.applyPriceRange({ label: '20-50', min: 20, max: 50 })
      await flush()
      assert.equal(state.requests.length, 3)
      assert.deepEqual([state.requests.at(-1).params.min_price, state.requests.at(-1).params.max_price], [20, 50])
      await state.advance(300)
      assert.equal(state.requests.length, 3, 'preset should cancel an older custom price timer')
      state.filters.minPrice = '30'
      state.handleCustomPriceChange()
      await state.resetFilters()
      await flush()
      assert.equal(state.requests.length, 4)
      assert.equal(state.requests.at(-1).params.min_price, undefined)
      await state.advance(300)
      assert.equal(state.requests.length, 4, 'reset should issue one query')
    } finally { state.dispose() }
  })

  test(`${view} starts new criteria while busy and never applies an obsolete response`, async () => {
    const state = loadView(view, false)
    try {
      await state.mount()
      state.filters.status = 'sealed'
      state.applyFilters()
      await flush()
      assert.equal(state.requests.length, 2, 'new criteria must not be dropped while an older request runs')
      state.requests[0].resolve({ trade_date: '2026-10-23', data: [{ stock_code: 'old' }] })
      await flush()
      assert.equal(state.store.realtimeList.length, 0)
      assert.equal(state.loading.value, true, 'an older response must not clear newer loading state')
      state.filters.minPrice = '10'
      state.handleCustomPriceChange()
      state.requests[1].resolve({ trade_date: '2026-10-26', data: [{ stock_code: 'also-old' }] })
      await flush()
      assert.equal(state.store.realtimeList.length, 0, 'typing immediately invalidates old requests before debounce expires')
      await state.advance(300)
      assert.equal(state.requests.length, 3)
      state.requests[2].resolve({ trade_date: '2026-10-26', data: [{ stock_code: 'latest' }] })
      await flush()
      assert.equal(state.store.realtimeList[0].stock_code, 'latest')
      assert.equal(state.loading.value, false)
    } finally { state.dispose() }
  })

  test(`${view} deduplicates in-flight refresh, reports failures honestly and stops after disposal`, async () => {
    const state = loadView(view, false)
    await state.mount()
    const refresh = state.refreshData()
    await flush()
    assert.equal(state.requests.length, 1, 'refresh should reuse the matching in-flight query')
    state.requests[0].reject(new Error('offline'))
    await refresh
    assert.equal(state.messages.some(([type]) => type === 'success'), false, 'failed requests must not announce refresh success')
    state.filters.minPrice = '10'
    state.handleCustomPriceChange()
    state.dispose()
    await state.advance(300)
    assert.equal(state.requests.length, 1, 'unmount must clear scheduled price queries')
  })

  test(`${view} never reuses invalidated requests when criteria return to an earlier value`, async () => {
    for (const throughPriceInput of [false, true]) {
      const state = loadView(view, false)
      try {
        await state.mount()
        if (throughPriceInput) {
          state.filters.minPrice = '10'
          state.handleCustomPriceChange()
          state.filters.minPrice = ''
          state.handleCustomPriceChange()
          await state.advance(300)
        } else {
          state.filters.status = 'sealed'
          state.applyFilters()
          await flush()
          state.filters.status = ''
          state.applyFilters()
          await flush()
        }
        assert.equal(state.requests.length, throughPriceInput ? 2 : 3)
        assert.deepEqual(state.requests.at(-1).params, state.requests[0].params)
        state.requests.at(-1).resolve({ trade_date: '2026-10-26', data: [{ stock_code: 'latest-A' }] })
        await flush()
        state.requests[0].resolve({ trade_date: '2026-10-23', data: [{ stock_code: 'obsolete-A' }] })
        if (!throughPriceInput) state.requests[1].reject(new Error('obsolete-B'))
        await flush()
        assert.equal(state.store.realtimeList[0].stock_code, 'latest-A')
        assert.equal(state.messages.some(([type]) => type === 'error'), false)
      } finally { state.dispose() }
    }
  })

  test(`${view} keeps first seal, seal amount and board-count ordering after snapshots and deltas`, async () => {
    const state = loadView(view)
    try {
      await state.mount()
      const rows = [
        { stock_code: '000003', first_limit_up_time: '11:00:00', seal_amount: 100, is_one_word: false, continuous_limit_up_days: 1 },
        { stock_code: '000002', first_limit_up_time: null, seal_amount: 100, is_one_word: false, continuous_limit_up_days: 3 },
        { stock_code: '000001', first_limit_up_time: '09:25:00', seal_amount: 100, is_one_word: true, continuous_limit_up_days: 2 },
        { stock_code: '000004', first_limit_up_time: '09:25:00', seal_amount: null, is_one_word: false, continuous_limit_up_days: null }
      ]
      for (const [sort, before, after] of [
        ['time', ['000003', '000002', '000001', '000004'], ['000004', '000003', '000002', '000001']],
        ['seal_amount', ['000001', '000003', '000002', '000004'], ['000004', '000001', '000003', '000002']],
        ['continuous_days', ['000002', '000001', '000003', '000004'], ['000004', '000002', '000001', '000003']]
      ]) {
        await state.setSortBy(sort)
        state.store.setRealtimeSnapshot('2026-10-26', rows)
        assert.deepEqual(state.tableData.value.map(row => row.stock_code), before, `${sort} should sort a fresh websocket snapshot`)
        assert.deepEqual(state.store.realtimeList.map(row => row.stock_code), ['000003', '000002', '000001', '000004'], 'presentation sorting must not mutate the shared store')
        state.store.applyRealtimeDelta([{ stock_code: '000004', first_limit_up_time: '09:30:00', seal_amount: 200, continuous_limit_up_days: 4 }], [], '2026-10-26')
        assert.deepEqual(state.tableData.value.map(row => row.stock_code), after, `${sort} should sort changed websocket values`)
      }
    } finally { state.dispose() }
  })

  test(`${view} keeps defaults until an explicit direction is chosen, then carries it across fields and resets`, async () => {
    const state = loadView(view)
    try {
      await state.mount()
      for (const [sort, direction] of [['time', 'asc'], ['reseal_time', 'asc'], ['yesterday_final_seal_time', 'asc'], ['yesterday_open_change_pct', 'desc'], ['today_open_change_pct', 'desc'], ['seal_amount', 'desc'], ['continuous_days', 'desc']]) {
        await state.setSortBy(sort)
        assert.equal(state.apiSort.value.sortOrder, direction)
      }
      assert.equal(typeof state.setSortOrder, 'function', 'direction controls must update query state')
      const before = state.requests.length
      await state.setSortOrder('asc')
      assert.equal(state.requests.length, before + 1, 'direction changes should query automatically')
      for (const sort of ['today_open_change_pct', 'seal_amount', 'time']) {
        await state.setSortBy(sort)
        assert.equal(state.apiSort.value.sortOrder, 'asc')
      }
      await state.setSortOrder('desc')
      state.filters.status = 'opened'
      await state.resetFilters()
      assert.equal(state.apiSort.value.sortBy, 'time')
      assert.equal(state.apiSort.value.sortOrder, 'desc', 'reset should retain field and direction')
    } finally { state.dispose() }
  })

  test(`${view} sorts all seven fields in both directions after websocket updates and exports the same order`, async () => {
    const state = loadView(view)
    try {
      await state.mount()
      assert.equal(typeof state.setSortOrder, 'function')
      const rows = [
        { stock_code: '000003', open_count: 1, is_sealed: true, first_limit_up_time: '11:00:00', final_seal_time: '11:01:00', yesterday_final_seal_time: '11:00:00', seal_amount: 100, is_one_word: false, continuous_limit_up_days: 1, yesterday_open_change_pct: -1, today_open_change_pct: -1 },
        { stock_code: '000002', first_limit_up_time: null, final_seal_time: null, yesterday_final_seal_time: null, seal_amount: null, continuous_limit_up_days: null, yesterday_open_change_pct: null, today_open_change_pct: null },
        { stock_code: '000001', first_limit_up_time: '09:25:00', final_seal_time: '09:25:00', yesterday_final_seal_time: '09:25:00', seal_amount: 100, is_one_word: true, continuous_limit_up_days: 2, yesterday_open_change_pct: 0, today_open_change_pct: 0 },
        { stock_code: '000004', open_count: 2, first_reseal_time: '09:40:00', first_limit_up_time: '09:25:00', final_seal_time: '14:25:00', yesterday_final_seal_time: '09:25:00', seal_amount: 0, continuous_limit_up_days: 0, yesterday_open_change_pct: 0, today_open_change_pct: 0 },
        { stock_code: '000005', first_limit_up_time: '9:25:00', final_seal_time: '9:25:00', yesterday_final_seal_time: '9:25:00', seal_amount: Infinity, continuous_limit_up_days: Infinity, yesterday_open_change_pct: Infinity, today_open_change_pct: Infinity }
      ].map(row => ({ ...row, stock_name: row.stock_code, trade_date: '2026-10-26' }))
      const cases = [
        ['time', ['000004','000003','000002','000001','000005'], ['000003','000004','000002','000001','000005'], ['000002','000004','000003','000001','000005'], ['000003','000004','000002','000001','000005']],
        ['reseal_time', ['000004','000003','000002','000001','000005'], ['000003','000004','000002','000001','000005'], ['000002','000004','000003','000001','000005'], ['000003','000004','000002','000001','000005']],
        ['yesterday_final_seal_time', ['000001', '000004', '000003', '000002', '000005'], ['000003', '000001', '000004', '000002', '000005'], ['000002', '000001', '000004', '000003', '000005'], ['000003', '000001', '000004', '000002', '000005']],
        ['yesterday_open_change_pct', ['000003', '000001', '000004', '000002', '000005'], ['000001', '000004', '000003', '000002', '000005'], ['000002', '000003', '000001', '000004', '000005'], ['000001', '000004', '000003', '000002', '000005']],
        ['today_open_change_pct', ['000003', '000001', '000004', '000002', '000005'], ['000001', '000004', '000003', '000002', '000005'], ['000002', '000003', '000001', '000004', '000005'], ['000001', '000004', '000003', '000002', '000005']],
        ['seal_amount', ['000004', '000001', '000003', '000002', '000005'], ['000001', '000003', '000004', '000002', '000005'], ['000002', '000004', '000001', '000003', '000005'], ['000001', '000003', '000004', '000002', '000005']],
        ['continuous_days', ['000004', '000003', '000001', '000002', '000005'], ['000001', '000003', '000004', '000002', '000005'], ['000002', '000004', '000003', '000001', '000005'], ['000001', '000003', '000004', '000002', '000005']]
      ]
      for (const [sort, asc, desc, changedAsc, changedDesc] of cases) {
        await state.setSortBy(sort)
        for (const [direction, expected, updated] of [['asc', asc, changedAsc], ['desc', desc, changedDesc]]) {
          await state.setSortOrder(direction)
          const requestCount = state.requests.length
          state.store.setRealtimeSnapshot('2026-10-26', rows)
          assert.deepEqual(state.tableData.value.map(row => row.stock_code), expected, `${sort} ${direction} snapshot`)
          assert.equal(state.apiSort.value.sortOrder, direction)
          state.store.applyRealtimeDelta([{ stock_code: '000002', open_count: 1, is_sealed: true, first_limit_up_time: '09:25:00', final_seal_time: '09:31:00', yesterday_final_seal_time: '00:00:00', seal_amount: -5, continuous_limit_up_days: -1, yesterday_open_change_pct: -2, today_open_change_pct: -2 }], [], '2026-10-26')
          assert.deepEqual(state.tableData.value.map(row => row.stock_code), updated, `${sort} ${direction} delta`)
          assert.deepEqual(await state.exportedCodes(), updated, `${sort} ${direction} CSV`)
          assert.equal(state.requests.length, requestCount, 'websocket updates must not create HTTP queries')
        }
      }
    } finally { state.dispose() }
  })

  test(`${view} direction A-B-A changes never reuse or apply an obsolete request`, async () => {
    const state = loadView(view, false)
    try {
      await state.mount()
      assert.equal(typeof state.setSortOrder, 'function')
      state.setSortOrder('desc')
      await flush()
      state.setSortOrder('asc')
      await flush()
      assert.equal(state.requests.length, 3)
      assert.deepEqual(state.requests.map(request => request.params.sort_order), ['asc', 'desc', 'asc'])
      state.requests[2].resolve({ trade_date: '2026-10-26', data: [{ stock_code: 'new' }] })
      await flush()
      state.requests[0].resolve({ trade_date: '2026-10-23', data: [{ stock_code: 'old' }] })
      state.requests[1].reject(new Error('obsolete direction'))
      await flush()
      assert.equal(state.store.realtimeList[0].stock_code, 'new')
      assert.equal(state.messages.some(([type]) => type === 'error'), false)
    } finally { state.dispose() }
  })

  test(`${view} pins an explicitly clicked default direction without issuing a duplicate query`, async () => {
    const state = loadView(view)
    try {
      await state.mount()
      assert.match(state.source, /label="方向"[\s\S]*?@click="setSortOrder\('asc'\)"[^>]*>顺序<\/el-button>[\s\S]*?@click="setSortOrder\('desc'\)"[^>]*>倒序<\/el-button>/)
      assert.equal(state.apiSort.value.sortOrder, 'asc')
      const before = state.requests.length
      await state.setSortOrder('asc')
      assert.equal(state.requests.length, before, 'pinning the current direction does not change query parameters')
      await state.setSortBy('today_open_change_pct')
      assert.equal(state.apiSort.value.sortOrder, 'asc', 'the explicit default click must survive a field with another natural default')
      await state.setSortOrder('desc')
      await state.setSortBy('time')
      assert.equal(state.apiSort.value.sortOrder, 'desc')
    } finally { state.dispose() }
  })
}
