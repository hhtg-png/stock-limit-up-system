<template>
  <div class="hot-rank-page" v-loading="loading">
    <!-- 顶部栏 -->
    <div class="header-bar">
      <div class="header-left">
        <h3>A股人气榜多源汇总</h3>
        <span class="subtitle">同花顺 1h / 24h · 东方财富 · 雪球</span>
        <el-tag v-if="generatedAt" size="small" type="info" effect="plain">
          更新 {{ generatedAt }} · {{ kpi.active_sources }}/4 榜 / {{ kpi.total_stocks }} 只
        </el-tag>
      </div>
      <div class="header-right">
        <el-button
          size="small"
          :type="autoRefresh ? 'success' : 'default'"
          plain
          @click="toggleAutoRefresh"
        >
          {{ autoRefresh ? `自动刷新 · ${countdownText}` : '自动刷新已暂停' }}
        </el-button>
        <el-button size="small" :icon="Download" @click="exportCsv">导出 CSV</el-button>
        <el-button size="small" type="primary" :icon="Refresh" :loading="loading" @click="loadData(true)">
          刷新
        </el-button>
      </div>
    </div>

    <!-- 7 张 KPI 卡片 -->
    <div class="kpi-grid">
      <div class="kpi-card">
        <div class="kpi-label">覆盖标的</div>
        <div class="kpi-value">{{ kpi.total_stocks }}</div>
        <div class="kpi-sub">{{ kpi.active_sources }} 个榜单合并去重</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">涨停家数</div>
        <div class="kpi-value is-up">{{ kpi.limit_up_count }}</div>
        <div class="kpi-sub">主板≥9.8% / 20cm≥19.5%</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">跌停家数</div>
        <div class="kpi-value is-down">{{ kpi.limit_down_count }}</div>
        <div class="kpi-sub">触及板块跌停阈值</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">上涨 / 下跌</div>
        <div class="kpi-value">
          <span class="is-up">{{ kpi.up_count }}</span>
          <span class="kpi-sep"> / </span>
          <span class="is-down">{{ kpi.down_count }}</span>
        </div>
        <div class="kpi-sub">平盘 {{ kpi.flat_count }} 只</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">平均涨幅</div>
        <div class="kpi-value" :class="changeClass(kpi.avg_change_pct)">
          {{ formatPct(kpi.avg_change_pct) }}
        </div>
        <div class="kpi-sub">全池中位涨幅均值</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">全榜覆盖</div>
        <div class="kpi-value is-accent">{{ kpi.full_coverage_count }}</div>
        <div class="kpi-sub">4 个榜单全部上榜</div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">多榜共振</div>
        <div class="kpi-value is-accent">{{ kpi.resonance_count }}</div>
        <div class="kpi-sub">≥3 个榜单同时上榜</div>
      </div>
    </div>

    <!-- 主内容卡片 -->
    <div class="main-card">
      <el-tabs v-model="activeTab" class="rank-tabs" @tab-change="handleHotTabChange">
        <el-tab-pane label="综合热度榜" name="all" />
        <el-tab-pane :label="`多榜共振 (${resonanceCount})`" name="resonance" />
        <el-tab-pane :label="`榜单分歧 (${divergenceCount})`" name="divergence" />
        <el-tab-pane label="官方飙升榜" name="skyrocket" />
        <el-tab-pane label="异动与快讯雷达" name="radar" />
        <el-tab-pane :label="`概念板块 (${concepts.length})`" name="concepts" />
        <el-tab-pane label="分榜明细" name="single" />
        <el-tab-pane label="说明" name="guide" />
      </el-tabs>

      <!-- 综合 / 共振 / 分歧 三大股票榜 -->
      <template v-if="activeTab === 'all' || activeTab === 'resonance' || activeTab === 'divergence'">
        <div class="filter-toolbar">
          <el-input
            v-model="searchKeyword"
            class="search-input"
            clearable
            size="small"
            placeholder="搜索代码 / 名称 / 概念…"
            :prefix-icon="Search"
          />
          <div class="filter-pills">
            <el-button
              v-for="pill in filterPills"
              :key="pill.key"
              size="small"
              :type="quickFilter === pill.key ? 'primary' : 'default'"
              :plain="quickFilter !== pill.key"
              @click="quickFilter = pill.key"
            >
              {{ pill.label }}
            </el-button>
          </div>
          <span class="result-count">{{ activeSummaryText }}</span>
        </div>

        <el-table
          :data="displayedStocks"
          row-key="code"
          stripe
          size="small"
          class="hot-table"
          @row-click="toggleExpand"
          :expand-row-keys="expandedCodes"
        >
          <el-table-column type="expand" width="36">
            <template #default="{ row }">
              <div class="expand-detail">
                <div class="expand-summary">
                  <span>上榜 <strong>{{ row.board_count }}/4</strong></span>
                  <span>最佳 <strong>第 {{ row.best_rank }} 名</strong></span>
                  <span>均位 <strong>{{ row.avg_rank }}</strong></span>
                  <span>名次标准差 <strong>{{ row.rank_std }}</strong></span>
                  <span>共识度 <strong>{{ row.consensus_score ?? '—' }}</strong></span>
                  <span>热度分 <strong>{{ row.heat_score.toFixed(1) }}</strong></span>
                  <el-button
                    size="small"
                    type="primary"
                    link
                    @click.stop="goStockDetail(row.code)"
                  >
                    查看个股K线详情 →
                  </el-button>
                </div>
                <div class="source-cards">
                  <div
                    v-for="meta in sourceMeta"
                    :key="meta.key"
                    class="source-card"
                    :class="{ missing: !row.sources[meta.key] }"
                  >
                    <div class="source-card-title">{{ meta.label }}</div>
                    <template v-if="row.sources[meta.key]">
                      <div class="source-card-rank">
                        第 {{ row.sources[meta.key].rank }} 名
                        <span
                          v-if="row.sources[meta.key].rank_change"
                          class="rank-delta"
                          :class="row.sources[meta.key].rank_change > 0 ? 'is-up' : 'is-down'"
                        >
                          ({{ row.sources[meta.key].rank_change > 0 ? '+' : '' }}{{ row.sources[meta.key].rank_change }})
                        </span>
                      </div>
                      <div class="source-card-meta">
                        <span :class="changeClass(row.sources[meta.key].change_pct)">
                          {{ formatPct(row.sources[meta.key].change_pct) }}
                        </span>
                        <span v-if="row.sources[meta.key].raw_score != null" class="raw-score">
                          热度 {{ formatRawScore(row.sources[meta.key].raw_score) }}
                        </span>
                      </div>
                    </template>
                    <div v-else class="source-card-empty">未上榜</div>
                  </div>
                </div>
                <div v-if="row.concepts.length > 0" class="expand-concepts">
                  <el-tag v-for="c in row.concepts" :key="c" size="small" type="info" effect="plain">
                    {{ c }}
                  </el-tag>
                </div>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="rank" label="#" width="52" sortable />

          <el-table-column label="代码 / 名称" min-width="185" sortable :sort-by="'code'">
            <template #default="{ row }">
              <div class="stock-cell">
                <el-icon
                  class="star-btn"
                  :class="{ starred: watchlistStore.has(row.code) }"
                  @click.stop="toggleStar(row.code, row.name)"
                >
                  <StarFilled v-if="watchlistStore.has(row.code)" />
                  <Star v-else />
                </el-icon>
                <a class="stock-code-link" @click.stop="goStockDetail(row.code)">{{ row.code }}</a>
                <span class="stock-name">{{ row.name }}</span>
                <el-tag v-if="row.is_limit_up" size="small" type="danger" effect="dark" class="mini-badge">涨停</el-tag>
                <el-tag v-else-if="row.is_limit_down" size="small" type="success" effect="dark" class="mini-badge">跌停</el-tag>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="heat_score" label="热度分" width="145" sortable>
            <template #default="{ row }">
              <div class="heat-cell">
                <span class="heat-num">{{ row.heat_score.toFixed(1) }}</span>
                <div class="heat-bar-track">
                  <div class="heat-bar-fill" :style="{ width: `${Math.min(100, row.heat_score)}%` }" />
                </div>
              </div>
            </template>
          </el-table-column>

          <el-table-column prop="board_count" label="上榜数" width="110" sortable align="center">
            <template #default="{ row }">
              <el-tooltip placement="top" :content="formatSourceTooltip(row)">
                <div class="dot-matrix">
                  <span
                    v-for="meta in sourceMeta"
                    :key="meta.key"
                    class="dot"
                    :class="{ filled: Boolean(row.sources[meta.key]) }"
                  />
                  <span class="dot-count">{{ row.board_count }}</span>
                </div>
              </el-tooltip>
            </template>
          </el-table-column>

          <el-table-column prop="best_rank" label="最佳" width="75" sortable align="right">
            <template #default="{ row }">#{{ row.best_rank }}</template>
          </el-table-column>

          <el-table-column prop="avg_rank" label="均位" width="75" sortable align="right">
            <template #default="{ row }">{{ row.avg_rank.toFixed(1) }}</template>
          </el-table-column>

          <el-table-column prop="consensus_score" label="共识度" width="85" sortable align="right">
            <template #default="{ row }">
              <span v-if="row.consensus_score != null" :class="consensusClass(row.consensus_score)">
                {{ row.consensus_score }}
              </span>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>

          <el-table-column prop="change_pct" label="涨跌幅" width="95" sortable align="right">
            <template #default="{ row }">
              <span :class="changeClass(row.change_pct)">{{ formatPct(row.change_pct) }}</span>
            </template>
          </el-table-column>

          <el-table-column label="概念" min-width="180">
            <template #default="{ row }">
              <div class="concept-tags">
                <el-tag
                  v-for="c in row.concepts.slice(0, 2)"
                  :key="c"
                  size="small"
                  type="info"
                  effect="plain"
                  class="concept-pill"
                  @click.stop="searchKeyword = c"
                >
                  {{ c }}
                </el-tag>
                <span v-if="row.concepts.length > 2" class="muted">+{{ row.concepts.length - 2 }}</span>
              </div>
            </template>
          </el-table-column>
        </el-table>
      </template>

      <!-- 官方飙升榜 Tab -->
      <template v-else-if="activeTab === 'skyrocket'">
        <div class="radar-toolbar" v-loading="skyrocketLoading">
          <el-radio-group v-model="skyrocketPeriod" size="small" @change="loadSkyrocket(false)">
            <el-radio-button value="hour">1小时飙升榜</el-radio-button>
            <el-radio-button value="day">日内飙升榜</el-radio-button>
          </el-radio-group>
          <el-tag size="small" type="primary" effect="plain">同花顺官方热股飙升接口</el-tag>
          <el-button size="small" :icon="Refresh" :loading="skyrocketLoading" @click="loadSkyrocket(true)">
            刷新飙升榜
          </el-button>
        </div>

        <el-table :data="skyrocketItems" v-loading="skyrocketLoading" stripe size="small" class="hot-table">
          <el-table-column prop="rank" label="飙升名次" width="88" sortable />
          <el-table-column label="代码 / 名称" min-width="185">
            <template #default="{ row }">
              <div class="stock-cell">
                <el-icon
                  class="star-btn"
                  :class="{ starred: watchlistStore.has(row.ticker) }"
                  @click.stop="toggleStar(row.ticker, row.name)"
                >
                  <StarFilled v-if="watchlistStore.has(row.ticker)" />
                  <Star v-else />
                </el-icon>
                <a class="stock-code-link" @click="goStockDetail(row.ticker)">{{ row.ticker }}</a>
                <span class="stock-name">{{ row.name }}</span>
              </div>
            </template>
          </el-table-column>
          <el-table-column prop="price" label="最新价" width="84" sortable align="right">
            <template #default="{ row }">
              {{ row.price != null ? Number(row.price).toFixed(2) : '—' }}
            </template>
          </el-table-column>
          <el-table-column prop="change_pct" label="涨跌幅" width="94" sortable align="right">
            <template #default="{ row }">
              <span :class="changeClass(row.change_pct)">{{ formatPct(row.change_pct) }}</span>
            </template>
          </el-table-column>
          <el-table-column prop="turnover_rate" label="换手率" width="84" sortable align="right">
            <template #default="{ row }">
              {{ row.turnover_rate != null ? `${Number(row.turnover_rate).toFixed(2)}%` : '—' }}
            </template>
          </el-table-column>
          <el-table-column prop="rank_change" label="名次跃升" width="108" sortable align="right">
            <template #default="{ row }">
              <el-tag
                v-if="row.rank_change != null && row.rank_change > 0"
                size="small"
                type="danger"
                effect="light"
              >
                ↑ +{{ row.rank_change }}
              </el-tag>
              <span v-else-if="row.rank_change != null" :class="changeClass(row.rank_change)">
                {{ row.rank_change }}
              </span>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>
          <el-table-column prop="heat" label="官方热度" width="108" sortable align="right">
            <template #default="{ row }">
              {{ formatRawScore(row.heat) }}
            </template>
          </el-table-column>
          <el-table-column prop="rank_trend" label="趋势" width="86" align="center">
            <template #default="{ row }">
              <el-tag
                v-if="row.rank_trend"
                size="small"
                :type="trendTagType(row.rank_trend)"
                effect="plain"
              >
                {{ formatTrendLabel(row.rank_trend) }}
              </el-tag>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>
        </el-table>
      </template>

      <!-- 异动与快讯雷达 Tab -->
      <template v-else-if="activeTab === 'radar'">
        <div class="radar-grid">
          <!-- 左列：盘中异动 + 热门深度专题 -->
          <div class="radar-col">
            <div class="radar-section" v-loading="anomalyLoading">
              <div class="radar-sec-head">
                <h4>盘中个股异动原因</h4>
                <el-button size="small" link type="primary" @click="loadAnomalies(true)">刷新</el-button>
              </div>
              <div class="radar-pills">
                <el-button
                  v-for="tag in anomalyTagOptions"
                  :key="tag.code"
                  size="small"
                  :type="selectedAnomalyTag === tag.code ? 'primary' : 'default'"
                  :plain="selectedAnomalyTag !== tag.code"
                  @click="selectAnomalyTag(tag.code)"
                >
                  {{ tag.label }}
                </el-button>
              </div>
              <el-alert
                v-if="!anomaliesAvailable"
                type="info"
                :closable="false"
                :title="anomaliesNotice || '当前非盘中或今日官方异动快照尚未生成'"
                style="margin-top: 8px"
              />
              <el-empty v-else-if="!anomalyLoading && anomalyItems.length === 0" description="暂无符合条件的异动记录" :image-size="60" />
              <div v-else class="anomaly-feed">
                <div v-for="(item, idx) in anomalyItems" :key="`${item.thscode}-${idx}`" class="anomaly-row">
                  <div class="anomaly-row-head">
                    <a class="stock-code-link" @click="goStockDetail(extractTicker(item.thscode))">
                      {{ extractTicker(item.thscode) }}
                    </a>
                    <span class="stock-name">{{ item.stock_name }}</span>
                    <el-tag v-if="item.tag_name" size="small" type="danger" effect="light">{{ item.tag_name }}</el-tag>
                    <el-tag
                      v-for="kw in (item.keyword_list || []).slice(0, 3)"
                      :key="kw"
                      size="small"
                      type="info"
                      effect="plain"
                    >
                      {{ kw }}
                    </el-tag>
                  </div>
                  <p class="anomaly-desc">{{ item.analysis_content }}</p>
                </div>
              </div>
            </div>

            <div class="radar-section" v-loading="topicsLoading">
              <div class="radar-sec-head">
                <h4>热门深度专题（事件传导链）</h4>
                <el-button size="small" link type="primary" @click="loadTopics(true)">刷新</el-button>
              </div>
              <div v-if="hotTopics.length === 0 && !topicsLoading" class="muted">暂无专题数据</div>
              <div v-else class="topic-list">
                <div v-for="t in hotTopics" :key="t.id" class="topic-card">
                  <div class="topic-head">
                    <el-tag v-if="t.important_flag" size="small" type="danger" effect="dark">重磅</el-tag>
                    <el-tag v-if="t.pin_label" size="small" type="warning" effect="plain">{{ t.pin_label }}</el-tag>
                    <a
                      v-if="t.url"
                      :href="t.url"
                      target="_blank"
                      rel="noopener noreferrer"
                      class="topic-title"
                    >
                      {{ t.title }}
                    </a>
                    <span v-else class="topic-title">{{ t.title }}</span>
                  </div>
                  <div v-if="formatChain(t.propagation_chain).length > 0" class="topic-chain">
                    <span class="chain-label">传导链：</span>
                    <template v-for="(node, cIdx) in formatChain(t.propagation_chain)" :key="cIdx">
                      <span v-if="cIdx > 0" class="chain-arrow">→</span>
                      <el-tag size="small" type="primary" effect="plain">
                        {{ node }}
                      </el-tag>
                    </template>
                  </div>
                  <div v-if="t.source_updated_at" class="topic-time">更新 {{ t.source_updated_at }}</div>
                </div>
              </div>
            </div>
          </div>

          <!-- 右列：7x24 实时快讯 -->
          <div class="radar-col">
            <div class="radar-section flash-section" v-loading="flashLoading">
              <div class="radar-sec-head">
                <h4>7×24 实时快讯</h4>
                <div class="flash-controls">
                  <el-radio-group v-model="flashTagId" size="small" @change="loadFlash(false)">
                    <el-radio-button :value="21103">A股</el-radio-button>
                    <el-radio-button :value="21111">异动</el-radio-button>
                    <el-radio-button :value="34843">公告</el-radio-button>
                    <el-radio-button :value="21105">港股</el-radio-button>
                    <el-radio-button :value="21107">美股</el-radio-button>
                  </el-radio-group>
                  <el-button size="small" link type="primary" @click="loadFlash(true)">刷新</el-button>
                </div>
              </div>
              <div class="flash-feed">
                <div v-for="f in flashItems" :key="f.id || f.seq" class="flash-row">
                  <div class="flash-time">{{ formatFlashMs(f.create_time_ms || f.update_time_ms) }}</div>
                  <div class="flash-content">
                    <div class="flash-title-row">
                      <a
                        v-if="f.encoded_url"
                        :href="f.encoded_url"
                        target="_blank"
                        rel="noopener noreferrer"
                        class="flash-title flash-title-link"
                      >
                        {{ f.title }}
                      </a>
                      <span v-else class="flash-title">{{ f.title }}</span>
                      <el-tag
                        v-for="(tg, tIdx) in formatFlashTags(f.tags)"
                        :key="tIdx"
                        size="small"
                        type="info"
                        effect="plain"
                      >
                        {{ tg }}
                      </el-tag>
                    </div>
                    <p v-if="f.summary && f.summary !== f.title" class="flash-summary">{{ f.summary }}</p>
                  </div>
                </div>
              </div>
            </div>
          </div>
        </div>
      </template>

      <!-- 概念板块 Tab -->
      <template v-else-if="activeTab === 'concepts'">
        <el-table :data="concepts" stripe size="small" class="hot-table">
          <el-table-column prop="rank" label="热榜名次" width="95" sortable />
          <el-table-column prop="name" label="概念板块" min-width="160">
            <template #default="{ row }">
              <span class="concept-name-link" @click="filterByConcept(row.name)">{{ row.name }}</span>
              <el-tag v-if="row.limit_up_tag" size="small" type="danger" effect="plain" class="mini-badge">
                {{ row.limit_up_tag }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column prop="change_pct" label="板块涨幅" width="110" sortable align="right">
            <template #default="{ row }">
              <span :class="changeClass(row.change_pct)">{{ formatPct(row.change_pct) }}</span>
            </template>
          </el-table-column>
          <el-table-column prop="hot_tag" label="热度标记" min-width="150">
            <template #default="{ row }">
              <el-tag v-if="row.hot_tag" size="small" type="warning" effect="light">{{ row.hot_tag }}</el-tag>
              <span v-else class="muted">—</span>
            </template>
          </el-table-column>
          <el-table-column label="涨幅强度" min-width="180" sortable :sort-by="'change_rank'">
            <template #default="{ row }">
              <div class="strength-cell">
                <div class="strength-track">
                  <div
                    class="strength-fill"
                    :style="{ width: `${conceptStrengthPct(row.change_rank)}%` }"
                  />
                </div>
                <span class="strength-label">涨幅第 {{ row.change_rank ?? '—' }}</span>
              </div>
            </template>
          </el-table-column>
        </el-table>
      </template>

      <!-- 分榜明细 Tab -->
      <template v-else-if="activeTab === 'single'">
        <div class="single-subtabs">
          <el-radio-group v-model="activeSingleSource" size="small">
            <el-radio-button v-for="meta in sourceMeta" :key="meta.key" :value="meta.key">
              {{ meta.label }} ({{ sourceStatus[meta.key]?.count || 0 }})
            </el-radio-button>
          </el-radio-group>
        </div>
        <el-table :data="singleBoardStocks" stripe size="small" class="hot-table">
          <el-table-column prop="single_rank" label="单榜名次" width="90" sortable />
          <el-table-column label="代码 / 名称" min-width="165">
            <template #default="{ row }">
              <div class="stock-cell">
                <a class="stock-code-link" @click="goStockDetail(row.code)">{{ row.code }}</a>
                <span class="stock-name">{{ row.name }}</span>
                <el-tag v-if="row.is_limit_up" size="small" type="danger" effect="dark" class="mini-badge">涨停</el-tag>
              </div>
            </template>
          </el-table-column>
          <el-table-column prop="single_change_pct" label="涨跌幅" width="95" sortable align="right">
            <template #default="{ row }">
              <span :class="changeClass(row.single_change_pct)">{{ formatPct(row.single_change_pct) }}</span>
            </template>
          </el-table-column>
          <el-table-column prop="board_count" label="多榜覆盖" width="110" sortable align="center">
            <template #default="{ row }">
              <div class="dot-matrix">
                <span
                  v-for="meta in sourceMeta"
                  :key="meta.key"
                  class="dot"
                  :class="{ filled: Boolean(row.sources[meta.key]) }"
                />
                <span class="dot-count">{{ row.board_count }}</span>
              </div>
            </template>
          </el-table-column>
          <el-table-column prop="best_rank" label="最佳" width="75" sortable align="right">
            <template #default="{ row }">#{{ row.best_rank }}</template>
          </el-table-column>
          <el-table-column prop="avg_rank" label="均位" width="75" sortable align="right">
            <template #default="{ row }">{{ row.avg_rank.toFixed(1) }}</template>
          </el-table-column>
          <el-table-column prop="heat_score" label="综合热度" width="95" sortable align="right">
            <template #default="{ row }">{{ row.heat_score.toFixed(1) }}</template>
          </el-table-column>
          <el-table-column label="概念" min-width="180">
            <template #default="{ row }">
              <div class="concept-tags">
                <el-tag v-for="c in row.concepts.slice(0, 2)" :key="c" size="small" type="info" effect="plain">
                  {{ c }}
                </el-tag>
              </div>
            </template>
          </el-table-column>
        </el-table>
      </template>

      <!-- 说明 Tab -->
      <template v-else-if="activeTab === 'guide'">
        <div class="guide-box">
          <h4>数据来源与权重</h4>
          <ul>
            <li><strong>同花顺人气·24小时（权重 40%）</strong>：反映当日全市场散户与游资持续关注度（Top 100）。</li>
            <li><strong>东方财富人气榜（权重 40%）</strong>：东财股吧核心热度指标（Top 100），实时补充腾讯行情涨跌幅。</li>
            <li><strong>同花顺人气·1小时（权重 10%）</strong>：捕捉盘中短线资金快速发酵的异动标的（Top 100）。</li>
            <li><strong>雪球热股榜（权重 10%）</strong>：反映中长线/机构偏好的讨论样本。</li>
          </ul>
          <h4>核心指标说明</h4>
          <ul>
            <li><strong>综合热度分（0–100）</strong>：按各榜归一化名次加权求和并标准化至 100，越高代表跨平台人气越集中。</li>
            <li><strong>多榜共振（≥3 榜）</strong>：多平台同时进入前排的核心辨识度标的，常为情绪核心或容量中军。</li>
            <li><strong>共识度 / 榜单分歧（≥2 榜）</strong>：基于跨榜名次标准差计算（标准差越小共识越高）。在「榜单分歧」页按共识度升序排列，可快速发现“单平台突然冲榜、其他平台尚未发酵”的预期差标的。</li>
            <li><strong>概念热度持续性</strong>：来自同花顺概念热榜 Top 20，结合「持续上榜天数」与「涨停家数」区分一日游与持续主线。</li>
          </ul>
        </div>
      </template>

      <div class="footer-legend">
        <span><strong class="is-up">红</strong>=上涨/涨停 · <strong class="is-down">绿</strong>=下跌/跌停</span>
        <span>4点顺序：同花顺1h / 同花顺24h / 东财 / 雪球</span>
        <span>点表头排序 · 点行展开各榜明细 · 点股票代码看K线详情</span>
      </div>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { ElMessage } from 'element-plus'
import { Download, Refresh, Search, Star, StarFilled } from '@element-plus/icons-vue'
import dayjs from 'dayjs'
import { getAnomalyList, getHotTopics, getNewsFlash, getSkyrocketList } from '@/api/dragon-tiger'
import { getHotRankSummary } from '@/api/hot-rank'
import { useWatchlistStore } from '@/stores/watchlist'
import type { AnomalyItem, HotTopicItem, NewsFlashItem, SkyrocketItem } from '@/types/dragon-tiger'
import type {
  HotRankConceptItem,
  HotRankKpi,
  HotRankSourceKey,
  HotRankSourceMeta,
  HotRankSourceStatus,
  HotRankStockItem
} from '@/types/hot-rank'

const router = useRouter()
const watchlistStore = useWatchlistStore()

const loading = ref(false)
const generatedAt = ref('')
const activeTab = ref<'all' | 'resonance' | 'divergence' | 'skyrocket' | 'radar' | 'concepts' | 'single' | 'guide'>('all')
const skyrocketLoading = ref(false)
const skyrocketPeriod = ref<'hour' | 'day'>('hour')
const skyrocketItems = ref<SkyrocketItem[]>([])

const anomalyLoading = ref(false)
const selectedAnomalyTag = ref('')
const anomalyItems = ref<AnomalyItem[]>([])
const anomaliesAvailable = ref(true)
const anomaliesNotice = ref('')
const anomalyTagOptions = [
  { code: '', label: '全部异动' },
  { code: 'LIMIT_UP', label: '涨停' },
  { code: 'RAPID_RALLY', label: '快速拉升' },
  { code: 'SHARP_RISE', label: '大涨' },
  { code: 'SHARP_FALL', label: '大跌' },
  { code: 'LIMIT_DOWN', label: '跌停' }
]

const flashLoading = ref(false)
const flashTagId = ref(21103)
const flashItems = ref<NewsFlashItem[]>([])

const topicsLoading = ref(false)
const hotTopics = ref<HotTopicItem[]>([])
const activeSingleSource = ref<HotRankSourceKey>('ths_24h')
const searchKeyword = ref('')
const quickFilter = ref<'all' | 'limit_up' | 'up' | 'down' | 'resonance'>('all')
const expandedCodes = ref<string[]>([])

const sourceMeta = ref<HotRankSourceMeta[]>([
  { key: 'ths_1h', label: '同花顺人气·1小时', weight: 0.1 },
  { key: 'ths_24h', label: '同花顺人气·24小时', weight: 0.4 },
  { key: 'eastmoney', label: '东方财富人气榜', weight: 0.4 },
  { key: 'xueqiu', label: '雪球热股榜', weight: 0.1 }
])
const sourceStatus = ref<Record<string, HotRankSourceStatus>>({})
const stocks = ref<HotRankStockItem[]>([])
const concepts = ref<HotRankConceptItem[]>([])
const kpi = ref<HotRankKpi>({
  total_stocks: 0,
  limit_up_count: 0,
  limit_down_count: 0,
  up_count: 0,
  down_count: 0,
  flat_count: 0,
  avg_change_pct: 0,
  full_coverage_count: 0,
  resonance_count: 0,
  active_sources: 0
})

const filterPills = [
  { key: 'all', label: '全部' },
  { key: 'limit_up', label: '涨停' },
  { key: 'up', label: '上涨' },
  { key: 'down', label: '下跌' },
  { key: 'resonance', label: '多榜共振' }
] as const

const autoRefresh = ref(true)
const countdownSeconds = ref(300)
let timer: number | null = null

const countdownText = computed(() => {
  const m = Math.floor(countdownSeconds.value / 60)
  const s = countdownSeconds.value % 60
  return `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`
})

const resonanceCount = computed(() => stocks.value.filter(s => s.board_count >= 3).length)
const divergenceCount = computed(() => stocks.value.filter(s => s.board_count >= 2).length)

const displayedStocks = computed(() => {
  let list = stocks.value.slice()

  if (activeTab.value === 'resonance') {
    list = list.filter(s => s.board_count >= 3)
    list.sort((a, b) => b.board_count - a.board_count || b.heat_score - a.heat_score)
  } else if (activeTab.value === 'divergence') {
    list = list.filter(s => s.board_count >= 2)
    list.sort((a, b) => (a.consensus_score ?? 100) - (b.consensus_score ?? 100) || b.heat_score - a.heat_score)
  }

  if (quickFilter.value === 'limit_up') {
    list = list.filter(s => s.is_limit_up)
  } else if (quickFilter.value === 'up') {
    list = list.filter(s => (s.change_pct ?? 0) > 0)
  } else if (quickFilter.value === 'down') {
    list = list.filter(s => (s.change_pct ?? 0) < 0)
  } else if (quickFilter.value === 'resonance') {
    list = list.filter(s => s.board_count >= 3)
  }

  const kw = searchKeyword.value.trim().toLowerCase()
  if (kw) {
    list = list.filter(
      s =>
        s.code.toLowerCase().includes(kw) ||
        s.name.toLowerCase().includes(kw) ||
        s.concepts.some(c => c.toLowerCase().includes(kw))
    )
  }

  return list
})

const activeSummaryText = computed(() => {
  if (activeTab.value === 'resonance') {
    return `≥3 榜共振 ${displayedStocks.value.length} 只`
  }
  if (activeTab.value === 'divergence') {
    return `≥2 榜 · 按分歧度排序 ${displayedStocks.value.length} 只`
  }
  return `共 ${displayedStocks.value.length} 只`
})

const singleBoardStocks = computed(() => {
  const key = activeSingleSource.value
  return stocks.value
    .filter(s => Boolean(s.sources[key]))
    .map(s => ({
      ...s,
      single_rank: s.sources[key]?.rank ?? 999,
      single_change_pct: s.sources[key]?.change_pct ?? s.change_pct
    }))
    .sort((a, b) => a.single_rank - b.single_rank)
})

const formatPct = (val: number | null | undefined) => {
  if (val == null || Number.isNaN(val)) return '—'
  const sign = val > 0 ? '+' : ''
  return `${sign}${val.toFixed(2)}%`
}

const changeClass = (val: number | null | undefined) => {
  if (val == null || val === 0) return 'muted'
  return val > 0 ? 'is-up' : 'is-down'
}

const consensusClass = (val: number) => {
  if (val >= 75) return 'is-up'
  if (val <= 45) return 'is-warn'
  return ''
}

const formatRawScore = (val: number | string | null | undefined) => {
  if (val == null || val === '') return '—'
  const num = Number(val)
  if (Number.isNaN(num)) return String(val)
  if (num >= 10000) return `${(num / 10000).toFixed(1)}万`
  return num >= 100 ? num.toFixed(1) : num.toFixed(0)
}

const formatTrendLabel = (trend?: string | null) => {
  const t = String(trend || '').toLowerCase()
  if (t === 'up' || t === 'rise') return '上升'
  if (t === 'down' || t === 'fall') return '下降'
  if (t === 'flat' || t === 'equal') return '持平'
  return trend || '—'
}

const trendTagType = (trend?: string | null): 'danger' | 'success' | 'info' => {
  const t = String(trend || '').toLowerCase()
  if (t === 'up' || t === 'rise') return 'danger'
  if (t === 'down' || t === 'fall') return 'success'
  return 'info'
}

const formatFlashTags = (tags?: ({ name?: string } | string)[]): string[] => {
  if (!Array.isArray(tags)) return []
  return tags
    .map(t => (typeof t === 'string' ? t : t?.name || ''))
    .filter(Boolean)
    .slice(0, 3)
}

const formatSourceTooltip = (row: HotRankStockItem) => {
  return sourceMeta.value
    .map(m => {
      const entry = row.sources[m.key]
      return `${m.label}: ${entry ? `第${entry.rank}名` : '未上榜'}`
    })
    .join(' | ')
}

const conceptStrengthPct = (chgRank: number | null) => {
  if (!chgRank || concepts.value.length === 0) return 10
  const total = Math.max(concepts.value.length, 1)
  return Math.max(8, Math.round(((total - chgRank + 1) / total) * 100))
}

const toggleExpand = (row: HotRankStockItem) => {
  const idx = expandedCodes.value.indexOf(row.code)
  if (idx >= 0) {
    expandedCodes.value.splice(idx, 1)
  } else {
    expandedCodes.value.push(row.code)
  }
}

const filterByConcept = (conceptName: string) => {
  searchKeyword.value = conceptName
  activeTab.value = 'all'
}

const goStockDetail = (code: string) => {
  router.push(`/stock/${code}`)
}

const toggleStar = async (code: string, name: string) => {
  try {
    const added = await watchlistStore.toggle(code, name, 'hot-rank')
    ElMessage.success(added ? `已收藏 ${name}` : `已取消收藏 ${name}`)
  } catch {
    ElMessage.error('更新自选失败')
  }
}

const exportCsv = () => {
  const header = ['综合排名', '代码', '名称', '热度分', '上榜数', '最佳名次', '平均名次', '共识度', '涨跌幅(%)', '概念']
  const rows = displayedStocks.value.map(s => [
    s.rank,
    s.code,
    s.name,
    s.heat_score.toFixed(1),
    s.board_count,
    s.best_rank,
    s.avg_rank.toFixed(1),
    s.consensus_score ?? '',
    s.change_pct != null ? s.change_pct.toFixed(2) : '',
    s.concepts.join('/')
  ])
  const csv = [header, ...rows]
    .map(cols => cols.map(v => `"${String(v).replace(/"/g, '""')}"`).join(','))
    .join('\n')
  const blob = new Blob(['\ufeff' + csv], { type: 'text/csv;charset=utf-8' })
  const url = URL.createObjectURL(blob)
  const a = document.createElement('a')
  a.href = url
  a.download = `A股人气热榜_${generatedAt.value.slice(0, 10) || 'today'}.csv`
  a.click()
  URL.revokeObjectURL(url)
}

const loadData = async (force = false) => {
  loading.value = true
  try {
    const res = await getHotRankSummary(force)
    generatedAt.value = res.generated_at || ''
    if (res.source_meta?.length) sourceMeta.value = res.source_meta
    sourceStatus.value = res.source_status || {}
    kpi.value = res.kpi
    stocks.value = res.stocks || []
    concepts.value = res.concepts || []
    countdownSeconds.value = 300
  } catch (err) {
    console.error('Failed to load hot rank summary', err)
    ElMessage.error('加载多源人气榜失败')
  } finally {
    loading.value = false
  }
}

const toggleAutoRefresh = () => {
  autoRefresh.value = !autoRefresh.value
  if (autoRefresh.value) countdownSeconds.value = 300
}

const extractTicker = (thscode: string) => String(thscode || '').split('.')[0]

const formatFlashMs = (ms?: number) => {
  if (!ms) return '—'
  return dayjs(ms).format('HH:mm:ss')
}

const formatChain = (chain?: string[] | string): string[] => {
  if (!chain) return []
  if (Array.isArray(chain)) return chain.filter(Boolean)
  return String(chain)
    .split(/[→\->,，、]+/)
    .map(s => s.trim())
    .filter(Boolean)
}

const loadSkyrocket = async (force = false) => {
  skyrocketLoading.value = true
  try {
    const res = await getSkyrocketList({ period: skyrocketPeriod.value, limit: 50, force })
    skyrocketItems.value = res.data?.item || []
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '加载官方飙升榜失败')
  } finally {
    skyrocketLoading.value = false
  }
}

const loadAnomalies = async (force = false) => {
  anomalyLoading.value = true
  try {
    const res = await getAnomalyList({
      tag_codes: selectedAnomalyTag.value || undefined,
      force
    })
    anomalyItems.value = res.data?.item || []
    anomaliesAvailable.value = res.data?.available !== false
    anomaliesNotice.value = res.data?.notice || ''
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '加载盘中异动失败')
  } finally {
    anomalyLoading.value = false
  }
}

const selectAnomalyTag = (code: string) => {
  selectedAnomalyTag.value = code
  void loadAnomalies(false)
}

const loadFlash = async (force = false) => {
  flashLoading.value = true
  try {
    const res = await getNewsFlash({ tag_id: flashTagId.value, seq: '0', force })
    flashItems.value = res.data?.items || []
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '加载实时快讯失败')
  } finally {
    flashLoading.value = false
  }
}

const loadTopics = async (force = false) => {
  topicsLoading.value = true
  try {
    const res = await getHotTopics({ limit: 10, important_only: false, force })
    hotTopics.value = res.data?.items || []
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '加载热门专题失败')
  } finally {
    topicsLoading.value = false
  }
}

const handleHotTabChange = (name: string | number) => {
  if (name === 'skyrocket' && skyrocketItems.value.length === 0) {
    void loadSkyrocket(false)
  } else if (name === 'radar') {
    if (anomalyItems.value.length === 0 && anomaliesAvailable.value) void loadAnomalies(false)
    if (flashItems.value.length === 0) void loadFlash(false)
    if (hotTopics.value.length === 0) void loadTopics(false)
  }
}

onMounted(() => {
  watchlistStore.ensureLoaded()
  loadData(false)
  timer = window.setInterval(() => {
    if (!autoRefresh.value || document.visibilityState !== 'visible') return
    countdownSeconds.value -= 1
    if (countdownSeconds.value <= 0) {
      loadData(false)
    }
  }, 1000)
})

onUnmounted(() => {
  if (timer) clearInterval(timer)
})
</script>

<style lang="scss" scoped>
.hot-rank-page {
  display: flex;
  flex-direction: column;
  gap: 14px;
}

.header-bar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px;
  padding: 12px 16px;
  background: #fff;
  border-radius: 8px;

  .header-left {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 10px;

    h3 {
      margin: 0;
      font-size: 16px;
      font-weight: 600;
      color: #111827;
    }

    .subtitle {
      font-size: 12px;
      color: #6b7280;
    }
  }

  .header-right {
    display: flex;
    align-items: center;
    gap: 8px;
  }
}

.kpi-grid {
  display: grid;
  grid-template-columns: repeat(7, minmax(0, 1fr));
  gap: 10px;

  .kpi-card {
    background: #fff;
    border-radius: 8px;
    padding: 12px 14px;
    border: 1px solid #eef0f5;

    .kpi-label {
      font-size: 12px;
      color: #6b7280;
      margin-bottom: 6px;
    }

    .kpi-value {
      font-size: 20px;
      font-weight: 700;
      color: #111827;
      line-height: 1.2;

      .kpi-sep {
        color: #9ca3af;
        font-weight: 400;
        font-size: 15px;
      }
    }

    .kpi-sub {
      margin-top: 4px;
      font-size: 11px;
      color: #9ca3af;
    }
  }
}

.main-card {
  background: #fff;
  border-radius: 8px;
  padding: 8px 16px 14px;
}

.filter-toolbar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px;
  margin-bottom: 12px;

  .search-input {
    width: 220px;
  }

  .filter-pills {
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }

  .result-count {
    margin-left: auto;
    font-size: 12px;
    color: #6b7280;
  }
}

.hot-table {
  width: 100%;
}

.stock-cell {
  display: flex;
  align-items: center;
  gap: 6px;

  .star-btn {
    font-size: 15px;
    color: #cbd5e1;
    cursor: pointer;

    &.starred {
      color: #f59e0b;
    }

    &:hover {
      color: #f59e0b;
    }
  }

  .stock-code-link {
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    color: #1677ff;
    cursor: pointer;

    &:hover {
      text-decoration: underline;
    }
  }

  .stock-name {
    font-weight: 600;
    color: #111827;
  }
}

.mini-badge {
  margin-left: 2px;
}

.heat-cell {
  display: flex;
  align-items: center;
  gap: 8px;

  .heat-num {
    width: 36px;
    font-weight: 600;
    color: #111827;
    font-variant-numeric: tabular-nums;
  }

  .heat-bar-track {
    flex: 1;
    height: 7px;
    border-radius: 4px;
    background: #f1f5f9;
    overflow: hidden;
  }

  .heat-bar-fill {
    height: 100%;
    border-radius: 4px;
    background: linear-gradient(90deg, #f59e0b, #ef4444);
  }
}

.dot-matrix {
  display: inline-flex;
  align-items: center;
  gap: 4px;

  .dot {
    width: 8px;
    height: 8px;
    border-radius: 50%;
    border: 1.5px solid #cbd5e1;
    background: transparent;

    &.filled {
      border-color: #1677ff;
      background: #1677ff;
    }
  }

  .dot-count {
    margin-left: 4px;
    font-weight: 600;
    color: #374151;
  }
}

.concept-tags {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 4px;

  .concept-pill {
    cursor: pointer;
  }
}

.concept-name-link {
  font-weight: 600;
  color: #1677ff;
  cursor: pointer;
  margin-right: 6px;

  &:hover {
    text-decoration: underline;
  }
}

.strength-cell {
  display: flex;
  align-items: center;
  gap: 8px;

  .strength-track {
    flex: 1;
    height: 7px;
    border-radius: 4px;
    background: #f1f5f9;
    overflow: hidden;
  }

  .strength-fill {
    height: 100%;
    border-radius: 4px;
    background: linear-gradient(90deg, #3b82f6, #ef4444);
  }

  .strength-label {
    font-size: 12px;
    color: #4b5563;
    white-space: nowrap;
  }
}

.expand-detail {
  padding: 10px 16px;
  background: #f8fafc;
  border-radius: 6px;

  .expand-summary {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 16px;
    font-size: 12.5px;
    color: #4b5563;
    margin-bottom: 10px;
  }

  .source-cards {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 10px;
  }

  .source-card {
    background: #fff;
    border: 1px solid #e5e7eb;
    border-radius: 6px;
    padding: 8px 10px;

    &.missing {
      opacity: 0.55;
      background: #f9fafb;
    }

    .source-card-title {
      font-size: 12px;
      color: #6b7280;
      margin-bottom: 4px;
    }

    .source-card-rank {
      font-size: 14px;
      font-weight: 700;
      color: #111827;

      .rank-delta {
        font-size: 12px;
        font-weight: 500;
      }
    }

    .source-card-meta {
      margin-top: 4px;
      display: flex;
      justify-content: space-between;
      font-size: 12px;

      .raw-score {
        color: #6b7280;
      }
    }

    .source-card-empty {
      font-size: 12px;
      color: #9ca3af;
    }
  }

  .expand-concepts {
    margin-top: 10px;
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
  }
}

.single-subtabs {
  margin-bottom: 12px;
}

.guide-box {
  padding: 6px 4px;
  font-size: 13.5px;
  color: #374151;
  line-height: 1.7;

  h4 {
    margin: 12px 0 6px;
    font-size: 14px;
    color: #111827;
  }

  ul {
    margin: 0;
    padding-left: 20px;
  }
}

.footer-legend {
  margin-top: 12px;
  padding-top: 10px;
  border-top: 1px solid #f0f2f5;
  display: flex;
  flex-wrap: wrap;
  gap: 16px;
  font-size: 12px;
  color: #6b7280;
}

.is-up {
  color: #ef4444;
}

.is-down {
  color: #10b981;
}

.is-warn {
  color: #d97706;
  font-weight: 600;
}

.is-accent {
  color: #1677ff;
}

.muted {
  color: #9ca3af;
}

@media (max-width: 1200px) {
  .kpi-grid {
    grid-template-columns: repeat(4, minmax(0, 1fr));
  }
}

@media (max-width: 767px) {
  .kpi-grid {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  .expand-detail .source-cards {
    grid-template-columns: repeat(2, minmax(0, 1fr));
  }

  .filter-toolbar .search-input {
    width: 100%;
  }

  .radar-grid {
    grid-template-columns: 1fr;
  }
}

.radar-toolbar {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px;
  margin-bottom: 12px;
}

.radar-grid {
  display: grid;
  grid-template-columns: minmax(0, 1.15fr) minmax(0, 1fr);
  gap: 14px;
}

.radar-col {
  display: flex;
  flex-direction: column;
  gap: 14px;
  min-width: 0;
}

.radar-section {
  border: 1px solid #edf0f5;
  border-radius: 8px;
  padding: 12px 14px;
  background: #fafcff;

  .radar-sec-head {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 8px;
    margin-bottom: 10px;

    h4 {
      margin: 0;
      font-size: 14px;
      color: #111827;
    }
  }
}

.radar-pills {
  display: flex;
  flex-wrap: wrap;
  gap: 6px;
}

.anomaly-feed {
  margin-top: 10px;
  display: flex;
  flex-direction: column;
  gap: 8px;
  max-height: 360px;
  overflow-y: auto;
}

.anomaly-row {
  background: #fff;
  border: 1px solid #e5eaf3;
  border-radius: 6px;
  padding: 8px 10px;

  .anomaly-row-head {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
    margin-bottom: 4px;
  }

  .anomaly-desc {
    margin: 0;
    font-size: 12.5px;
    color: #374151;
    line-height: 1.5;
  }
}

.topic-list {
  display: flex;
  flex-direction: column;
  gap: 8px;
}

.topic-card {
  background: #fff;
  border: 1px solid #e5eaf3;
  border-radius: 6px;
  padding: 8px 10px;

  .topic-head {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
  }

  .topic-title {
    font-size: 13px;
    font-weight: 600;
    color: #111827;
    text-decoration: none;

    &:hover {
      color: #1677ff;
      text-decoration: underline;
    }
  }

  .topic-chain {
    margin-top: 6px;
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 4px;

    .chain-label {
      font-size: 12px;
      color: #64748b;
    }

    .chain-arrow {
      font-size: 12px;
      color: #94a3b8;
    }
  }

  .topic-time {
    margin-top: 5px;
    font-size: 11px;
    color: #94a3b8;
  }
}

.flash-controls {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px;
}

.flash-feed {
  display: flex;
  flex-direction: column;
  gap: 10px;
  max-height: 760px;
  overflow-y: auto;
}

.flash-row {
  display: flex;
  gap: 10px;
  padding-bottom: 8px;
  border-bottom: 1px dashed #e2e8f0;

  &:last-child {
    border-bottom: none;
  }

  .flash-time {
    flex-shrink: 0;
    font-size: 12px;
    color: #64748b;
    font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
    width: 58px;
  }

  .flash-content {
    min-width: 0;
  }

  .flash-title-row {
    display: flex;
    align-items: center;
    flex-wrap: wrap;
    gap: 6px;
  }

  .flash-title {
    font-size: 13px;
    font-weight: 600;
    color: #111827;
    line-height: 1.45;
  }

  .flash-title-link {
    text-decoration: none;

    &:hover {
      color: #1677ff;
      text-decoration: underline;
    }
  }

  .flash-summary {
    margin: 3px 0 0;
    font-size: 12px;
    color: #475569;
    line-height: 1.5;
  }
}
</style>
