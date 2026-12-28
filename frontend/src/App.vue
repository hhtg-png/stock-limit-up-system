<template>
  <el-config-provider :locale="zhCn">
    <div v-if="isTdxRoute" class="tdx-standalone">
      <router-view />
    </div>
    <div v-else class="app-container">
      <el-container class="layout-container">
        <!-- 侧边栏 -->
        <el-aside :width="isCollapsed ? '64px' : '200px'" class="aside">
          <div class="logo">
            <el-icon :size="24"><DataBoard /></el-icon>
            <span v-show="!isCollapsed">数据中心</span>
          </div>
          <el-menu
            :default-active="currentRoute"
            :collapse="isCollapsed"
            class="sidebar-menu"
            @select="handleMenuSelect"
          >
            <div v-show="!isCollapsed" class="nav-group-title">盘中实战</div>
            <el-menu-item index="/">
              <el-icon><DataBoard /></el-icon>
              <span>涨停监控</span>
            </el-menu-item>
            <el-menu-item index="/auction-monitor">
              <el-icon><Sunny /></el-icon>
              <span>竞价异动</span>
            </el-menu-item>
            <el-menu-item index="/continuous">
              <el-icon><TrendCharts /></el-icon>
              <span>连板梯队</span>
            </el-menu-item>
            <el-menu-item index="/dynamic-groups">
              <el-icon><Collection /></el-icon>
              <span>动态板块</span>
            </el-menu-item>
            <el-menu-item index="/ultra-short-signals">
              <el-icon><Bell /></el-icon>
              <span>超短信号</span>
            </el-menu-item>

            <div v-show="!isCollapsed" class="nav-group-title">资金选股</div>
            <el-menu-item index="/watchlist">
              <el-icon><Star /></el-icon>
              <span class="nav-label-badge">
                <span>自选观察</span>
                <span v-if="watchlistBadgeCount > 0" class="nav-pill-badge">{{ watchlistBadgeCount }}</span>
              </span>
            </el-menu-item>
            <el-menu-item index="/dragon-tiger">
              <el-icon><Trophy /></el-icon>
              <span>龙虎榜</span>
            </el-menu-item>
            <el-menu-item index="/hot-rank">
              <el-icon><Histogram /></el-icon>
              <span>人气热榜</span>
            </el-menu-item>
            <el-menu-item index="/limit-up-classification">
              <el-icon><Grid /></el-icon>
              <span>涨停分类</span>
            </el-menu-item>

            <div v-show="!isCollapsed" class="nav-group-title">盘后复盘</div>
            <el-menu-item index="/daily-analysis">
              <el-icon><Calendar /></el-icon>
              <span>每日分析</span>
            </el-menu-item>
            <el-menu-item index="/trading-playbook">
              <el-icon><Document /></el-icon>
              <span>交易预案</span>
            </el-menu-item>
            <el-menu-item index="/live-review">
              <el-icon><VideoCamera /></el-icon>
              <span>直播复盘</span>
            </el-menu-item>
            <el-menu-item index="/daily-info">
              <el-icon><Document /></el-icon>
              <span>每日资讯</span>
            </el-menu-item>
            <el-menu-item index="/statistics">
              <el-icon><PieChart /></el-icon>
              <span>报表分析</span>
            </el-menu-item>

            <div
              v-show="!isCollapsed"
              class="nav-group-title is-toggle"
              @click="showAdvancedNav = !showAdvancedNav"
            >
              <span>进阶与设置</span>
              <span class="group-arrow">{{ showAdvancedNav ? '▾' : '▸' }}</span>
            </div>
            <template v-if="isCollapsed || showAdvancedNav">
              <el-menu-item index="/industry-trends">
                <el-icon><TrendCharts /></el-icon>
                <span>产业趋势</span>
              </el-menu-item>
              <el-menu-item index="/jiege-mode">
                <el-icon><TrendCharts /></el-icon>
                <span>交易模式</span>
              </el-menu-item>
              <el-menu-item index="/settings">
                <el-icon><Setting /></el-icon>
                <span>系统设置</span>
              </el-menu-item>
            </template>
          </el-menu>
          <div class="collapse-btn" @click="isCollapsed = !isCollapsed">
            <el-icon :size="16">
              <Fold v-if="!isCollapsed" />
              <Expand v-else />
            </el-icon>
          </div>
        </el-aside>

        <!-- 主内容区 -->
        <el-container class="content-container">
          <!-- 顶部栏 -->
          <el-header class="header">
            <div class="header-left">
              <span class="market-status" :class="marketStatus">
                {{ marketStatusText }}
              </span>
              <span class="current-time">{{ currentTime }}</span>

              <!-- 顶部大盘温度脉冲胶囊 -->
              <div
                v-if="pulseBar && (pulseBar.sealed_count > 0 || pulseBar.limit_down_count > 0)"
                class="market-pulse-strip"
                title="大盘情绪温度（点击回到涨停监控）"
                @click="router.push('/')"
              >
                <span class="pulse-metric">
                  涨停 <strong class="p-up">{{ pulseBar.sealed_count }}</strong>
                </span>
                <span v-if="pulseBar.limit_down_count > 0" class="pulse-metric">
                  跌停 <strong class="p-down">{{ pulseBar.limit_down_count }}</strong>
                </span>
                <span v-if="pulseBar.seal_rate != null" class="pulse-metric">
                  封板 <strong :class="pulseBar.seal_rate >= 70 ? 'p-up' : 'p-warn'">{{ pulseBar.seal_rate }}%</strong>
                </span>
                <span v-if="pulseBar.max_board > 0" class="pulse-metric">
                  最高 <strong class="p-up">{{ pulseBar.max_board }}板</strong>
                </span>
              </div>

              <!-- 时段智能快捷入口 -->
              <button
                v-if="sessionShortcut"
                type="button"
                class="session-shortcut-pill"
                :class="sessionShortcut.tone"
                @click="router.push(sessionShortcut.path)"
              >
                {{ sessionShortcut.label }}
              </button>
            </div>
            <div class="header-right">
              <GlobalStockSearch />
              <el-tooltip
                v-if="watchlistBadgeCount > 0"
                :content="watchlistPulseTooltip"
                placement="bottom"
              >
                <el-button
                  size="small"
                  type="warning"
                  plain
                  round
                  @click="router.push('/watchlist')"
                >
                  自选动态 {{ watchlistBadgeCount }}
                </el-button>
              </el-tooltip>
              <el-badge :value="alertCount" :hidden="alertCount === 0" class="alert-badge">
                <el-button :icon="Bell" circle @click="showAlertPanel = true" />
              </el-badge>
              <el-button
                class="mobile-speech-unlock"
                size="small"
                type="primary"
                text
                @click="enableMobileSpeech"
              >
                {{ speechUnlocked ? '语音已启用' : '启用语音' }}
              </el-button>
              <el-switch
                v-model="alertEnabled"
                active-text="播报"
                inactive-text="静音"
                @change="toggleAlert"
              />
            </div>
          </el-header>

          <!-- 内容（核心5页 KeepAlive 0ms 秒切） -->
          <el-main class="main">
            <router-view v-slot="{ Component }">
              <keep-alive :include="['LimitUpList', 'AuctionMonitor', 'DragonTiger', 'HotRank', 'Watchlist']">
                <component :is="Component" />
              </keep-alive>
            </router-view>
          </el-main>
        </el-container>
      </el-container>

      <!-- 播报面板抽屉 -->
      <el-drawer
        v-model="showAlertPanel"
        title="实时播报"
        direction="rtl"
        size="400px"
      >
        <AlertPanel />
      </el-drawer>

      <nav class="mobile-bottom-nav" aria-label="移动端主导航">
        <router-link
          v-for="item in visibleMobileNavItems"
          :key="item.path"
          :to="item.path"
          class="mobile-nav-item"
          :class="{ active: isMobileNavActive(item.path) }"
        >
          <el-icon>
            <component :is="item.icon" />
          </el-icon>
          <span>{{ item.label }}</span>
        </router-link>
        <button type="button" class="mobile-nav-item mobile-more-button" :class="{ active: moreMenuActive }" :aria-expanded="showMobileMore" @click="showMobileMore = true"><el-icon><MoreFilled /></el-icon><span>更多</span></button>
      </nav>
      <el-drawer v-model="showMobileMore" title="全部功能" direction="btt" size="auto" class="mobile-more-drawer">
        <div class="mobile-more-grid"><router-link v-for="item in mobileNavItems" :key="item.path" :to="item.path" :class="{ active: isMobileNavActive(item.path) }" @click="showMobileMore = false"><el-icon><component :is="item.icon" /></el-icon><span>{{ item.label }}</span></router-link></div>
      </el-drawer>
    </div>
  </el-config-provider>
</template>

<script setup lang="ts">
import { ref, computed, onMounted, onUnmounted } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import {
  DataBoard, PieChart, Setting,
  Fold, Expand, Bell, TrendCharts, Calendar, Document, Grid, Collection, MoreFilled, VideoCamera, Histogram, Star, Trophy, Sunny
} from '@element-plus/icons-vue'
import zhCn from 'element-plus/dist/locale/zh-cn.mjs'
import AlertPanel from '@/components/alert/AlertPanel.vue'
import GlobalStockSearch from '@/components/GlobalStockSearch.vue'
import { useWebSocket } from '@/composables/useWebSocket'
import { useSpeech } from '@/composables/useSpeech'
import { useAlertStore } from '@/stores/alert'
import { useConfigStore } from '@/stores/config'
import { getConfig, toggleAlert as toggleAlertConfig } from '@/api/config'
import { getWatchlistPulse } from '@/api/dragon-tiger'
import { getMarketPulseBar, type MarketPulseBar } from '@/api/market'
import type { WatchlistPulseResponse } from '@/types/dragon-tiger'
import dayjs from 'dayjs'

const route = useRoute()
const router = useRouter()
const alertStore = useAlertStore()
const configStore = useConfigStore()
const { connect } = useWebSocket()
const { unlockSpeech, speechUnlocked } = useSpeech()

const isCollapsed = ref(false)
const showAdvancedNav = ref(false)
const showAlertPanel = ref(false)
const showMobileMore = ref(false)
const alertEnabled = ref(true)
const currentTime = ref(dayjs().format('HH:mm:ss'))
const pulseBar = ref<MarketPulseBar | null>(null)
const watchlistPulse = ref<WatchlistPulseResponse | null>(null)

const loadMarketPulseBar = () => {
  getMarketPulseBar()
    .then(res => {
      pulseBar.value = res
    })
    .catch(() => {})
}

const sessionShortcut = computed(() => {
  const now = dayjs()
  const day = now.day()
  if (day === 0 || day === 6) return null
  const mins = now.hour() * 60 + now.minute()
  if (mins >= 9 * 60 + 14 && mins <= 9 * 60 + 26 && route.path !== '/auction-monitor') {
    return { label: '🔥 竞价实盘中 →', path: '/auction-monitor', tone: 'is-red' }
  }
  if (mins >= 16 * 60 + 15 && mins <= 18 * 60 + 30 && route.path !== '/dragon-tiger') {
    return { label: '🏆 今日龙虎榜 →', path: '/dragon-tiger', tone: 'is-amber' }
  }
  return null
})
const watchlistBadgeCount = computed(() => watchlistPulse.value?.badge_count || 0)
const watchlistPulseTooltip = computed(() => {
  const p = watchlistPulse.value
  if (!p) return ''
  const parts: string[] = []
  if (p.lhb_hits.length > 0) parts.push(`龙虎榜 ${p.lhb_hits.length} 只`)
  if (p.auction_hits.length > 0) parts.push(`竞价异动 ${p.auction_hits.length} 只`)
  if (p.anomalies.length > 0) parts.push(`盘中异动 ${p.anomalies.length} 条`)
  return parts.length > 0 ? `自选池动态：${parts.join(' · ')}（点击查看）` : '查看自选观察池'
})

const loadWatchlistPulse = () => {
  getWatchlistPulse()
    .then(res => {
      if (res.configured) watchlistPulse.value = res
    })
    .catch(() => {})
}
const mobileNavItems = [
  { path: '/', label: '监控', icon: DataBoard },
  { path: '/auction-monitor', label: '竞价', icon: Sunny },
  { path: '/statistics', label: '报表', icon: PieChart },
  { path: '/daily-analysis', label: '分析', icon: Calendar },
  { path: '/daily-info', label: '资讯', icon: Document },
  { path: '/live-review', label: '复盘', icon: VideoCamera },
  { path: '/hot-rank', label: '热榜', icon: Histogram },
  { path: '/watchlist', label: '自选', icon: Star },
  { path: '/dragon-tiger', label: '龙虎榜', icon: Trophy },
  { path: '/limit-up-classification', label: '分类', icon: Grid },
  { path: '/dynamic-groups', label: '动态板块', icon: Collection },
  { path: '/jiege-mode', label: '交易', icon: TrendCharts },
  { path: '/trading-playbook', label: '预案', icon: Document },
  { path: '/industry-trends', label: '趋势', icon: TrendCharts },
  { path: '/ultra-short-signals', label: '超短', icon: Bell },
  { path: '/continuous', label: '连板', icon: TrendCharts },
  { path: '/settings', label: '设置', icon: Setting }
]
const visibleMobileNavItems = mobileNavItems.filter(item => ['/', '/auction-monitor', '/dragon-tiger', '/watchlist'].includes(item.path))
const moreMenuActive = computed(() => !visibleMobileNavItems.some(item => isMobileNavActive(item.path)))

// 当前路由
const currentRoute = computed(() => route.path)
const isTdxRoute = computed(() => route.path === '/tdx' || route.path.startsWith('/tdx/'))

const isMobileNavActive = (path: string) => {
  if (path === '/') {
    return route.path === '/' || route.path === '/limit-up' || route.path.startsWith('/stock/')
  }
  return route.path.startsWith(path)
}

const handleMenuSelect = (path: string) => {
  if (path === route.path) return
  router.push(path)
}

// 播报数量
const alertCount = computed(() => alertStore.unreadCount)

// 市场状态
const marketStatus = computed(() => {
  const hour = dayjs().hour()
  const minute = dayjs().minute()
  const time = hour * 60 + minute

  if (time < 9 * 60 + 15) return 'pre-market'
  if (time < 9 * 60 + 30) return 'auction'
  if (time < 11 * 60 + 30) return 'trading'
  if (time < 13 * 60) return 'lunch'
  if (time < 15 * 60) return 'trading'
  return 'closed'
})

const marketStatusText = computed(() => {
  const statusMap: Record<string, string> = {
    'pre-market': '盘前',
    'auction': '集合竞价',
    'trading': '交易中',
    'lunch': '午间休市',
    'closed': '已收盘'
  }
  return statusMap[marketStatus.value] || '未知'
})

// 切换播报
const loadAlertConfig = async () => {
  try {
    const config = await getConfig()
    configStore.setConfig(config)
    alertEnabled.value = config.alert_limit_up_enabled
    alertStore.setEnabled(config.alert_limit_up_enabled)
    alertStore.setSoundEnabled(config.alert_sound_enabled)
    alertStore.setDesktopEnabled(config.alert_desktop_enabled)
  } catch (e) {
    console.error('Load alert config error:', e)
  }
}

const toggleAlert = async (enabled: boolean) => {
  alertStore.setEnabled(enabled)
  configStore.setConfig({ alert_limit_up_enabled: enabled })
  const { announceDisabled } = useSpeech()
  if (enabled) {
    unlockSpeech({ silent: true })
  } else {
    announceDisabled()
  }

  try {
    await toggleAlertConfig('limit_up', enabled)
  } catch (e) {
    console.error('Toggle alert config error:', e)
  }
}

const enableMobileSpeech = () => {
  unlockSpeech({ silent: true })
}

// 更新时间
let timeInterval: number
let pulseInterval: number
let marketPulseInterval: number
onMounted(() => {
  loadAlertConfig()
  loadWatchlistPulse()
  loadMarketPulseBar()
  connect()
  timeInterval = window.setInterval(() => {
    currentTime.value = dayjs().format('HH:mm:ss')
  }, 1000)
  pulseInterval = window.setInterval(() => {
    if (document.visibilityState === 'visible') {
      loadWatchlistPulse()
    }
  }, 180000)
  marketPulseInterval = window.setInterval(() => {
    if (document.visibilityState === 'visible') {
      loadMarketPulseBar()
    }
  }, 30000)
})

onUnmounted(() => {
  clearInterval(timeInterval)
  clearInterval(pulseInterval)
  clearInterval(marketPulseInterval)
})
</script>

<style lang="scss" scoped>
.app-container {
  height: 100vh;
  width: 100vw;
  overflow: hidden;
}

.tdx-standalone {
  min-height: 100vh;
  width: 100vw;
  overflow: auto;
  background: #050b12;
}

.layout-container {
  height: 100%;
}

.content-container {
  min-width: 0;
}

.aside {
  background: #001529;
  transition: width 0.3s;
  display: flex;
  flex-direction: column;

  .logo {
    height: 64px;
    display: flex;
    align-items: center;
    justify-content: center;
    gap: 8px;
    color: #fff;
    font-size: 16px;
    font-weight: bold;
    border-bottom: 1px solid #002140;
  }

  .sidebar-menu {
    flex: 1;
    overflow-y: auto;
    border-right: none;
    background: transparent;

    .nav-group-title {
      padding: 10px 16px 4px;
      font-size: 11px;
      font-weight: 600;
      letter-spacing: 0.5px;
      color: rgba(148, 163, 184, 0.72);
      user-select: none;

      &.is-toggle {
        display: flex;
        align-items: center;
        justify-content: space-between;
        cursor: pointer;

        &:hover {
          color: #e2e8f0;
        }
      }
    }

    :deep(.el-menu-item) {
      height: 40px;
      line-height: 40px;
      color: rgba(255, 255, 255, 0.72);

      &:hover {
        color: #fff;
        background: #002140;
      }

      &.is-active {
        color: #fff;
        background: #1890ff;
      }
    }

    .nav-label-badge {
      display: inline-flex;
      align-items: center;
      gap: 6px;
    }

    .nav-pill-badge {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-width: 18px;
      height: 18px;
      padding: 0 5px;
      border-radius: 999px;
      background: #f59e0b;
      color: #fff;
      font-size: 11px;
      font-weight: 600;
      line-height: 1;
    }
  }

  .collapse-btn {
    height: 48px;
    display: flex;
    align-items: center;
    justify-content: center;
    color: rgba(255, 255, 255, 0.65);
    cursor: pointer;
    border-top: 1px solid #002140;

    &:hover {
      color: #fff;
    }
  }
}

.header {
  background: #fff;
  border-bottom: 1px solid #f0f0f0;
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 0 20px;

  .header-left {
    display: flex;
    align-items: center;
    gap: 16px;

    .market-status {
      padding: 4px 12px;
      border-radius: 4px;
      font-size: 13px;

      &.trading {
        background: #f6ffed;
        color: #52c41a;
      }

      &.auction {
        background: #fff7e6;
        color: #fa8c16;
      }

      &.closed, &.lunch, &.pre-market {
        background: #f5f5f5;
        color: #8c8c8c;
      }
    }

    .current-time {
      font-size: 13.5px;
      font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
      color: #475569;
    }

    .market-pulse-strip {
      display: inline-flex;
      align-items: center;
      gap: 10px;
      padding: 4px 10px;
      border-radius: 999px;
      background: #f8fafc;
      border: 1px solid #e2e8f0;
      font-size: 12px;
      color: #475569;
      cursor: pointer;

      &:hover {
        border-color: #93c5fd;
        background: #f1f5f9;
      }

      .pulse-metric {
        white-space: nowrap;
        font-variant-numeric: tabular-nums;
      }

      .p-up {
        color: #d92d20;
      }

      .p-down {
        color: #047857;
      }

      .p-warn {
        color: #b45309;
      }
    }

    .session-shortcut-pill {
      border: none;
      border-radius: 999px;
      padding: 4px 10px;
      font-size: 12px;
      font-weight: 700;
      cursor: pointer;
      white-space: nowrap;

      &.is-red {
        background: #fee2e2;
        color: #b91c1c;
      }

      &.is-amber {
        background: #fef3c7;
        color: #b45309;
      }
    }
  }

  .header-right {
    display: flex;
    align-items: center;
    gap: 12px;

    .alert-badge {
      margin-right: 4px;
    }
  }
}

@media (max-width: 1180px) {
  .header .header-left .market-pulse-strip,
  .header .header-left .session-shortcut-pill {
    display: none;
  }
}

.main {
  background: #f0f2f5;
  padding: 16px;
  min-width: 0;
  overflow-y: auto;
}

.mobile-bottom-nav {
  display: none;
}
.mobile-more-grid { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 10px; padding-bottom: env(safe-area-inset-bottom); }
.mobile-more-grid a { display: flex; flex-direction: column; align-items: center; gap: 10px; padding: 17px 6px; text-decoration: none; color: #64748b; background: #f6f8fc; border-radius: 10px; font-size: 12px; }
.mobile-more-grid a.active { color: #1677ff; background: #edf5ff; }
.mobile-more-grid .el-icon { font-size: 21px; }
.mobile-more-button { font-family: inherit; border: 0; background: transparent; cursor: pointer; }

.mobile-speech-unlock {
  display: none;
}

@media (max-width: 767px) {
  .app-container {
    height: 100dvh;
  }

  .aside {
    display: none;
  }

  .layout-container {
    min-width: 0;
  }

  .header {
    height: 52px !important;
    padding: 0 12px;
    position: sticky;
    top: 0;
    z-index: 20;

    .header-left {
      gap: 8px;

      .market-status {
        padding: 3px 8px;
        font-size: 12px;
      }

      .current-time {
        font-size: 13px;
      }
    }

    .header-right {
      gap: 8px;

      :deep(.el-switch) {
        display: none;
      }

      .alert-badge {
        margin-right: 0;
      }

      .mobile-speech-unlock {
        display: inline-flex;
        padding: 0 6px;
        font-size: 12px;
      }
    }
  }

  .main {
    padding: 10px 10px 74px;
  }

  .mobile-bottom-nav {
    position: fixed;
    left: 0;
    right: 0;
    bottom: 0;
    z-index: 30;
    display: flex;
    gap: 2px;
    overflow-x: auto;
    overflow-y: hidden;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
    scroll-snap-type: x proximity;
    height: calc(58px + env(safe-area-inset-bottom));
    padding: 6px 4px calc(6px + env(safe-area-inset-bottom));
    border-top: 1px solid #e5e7eb;
    background: rgba(255, 255, 255, 0.96);
    box-shadow: 0 -8px 22px rgba(15, 23, 42, 0.08);

    &::-webkit-scrollbar {
      display: none;
    }
  }

  .mobile-nav-item {
    display: flex;
    flex: 1 1 0;
    min-width: 0;
    flex-direction: column;
    align-items: center;
    justify-content: center;
    gap: 3px;
    color: #64748b;
    font-size: 11px;
    line-height: 1;
    text-decoration: none;
    scroll-snap-align: center;

    .el-icon {
      font-size: 18px;
    }

    &.active {
      color: #1677ff;
      font-weight: 600;
    }
  }

  :deep(.el-drawer.rtl) {
    width: min(400px, 92vw) !important;
  }
}
</style>
