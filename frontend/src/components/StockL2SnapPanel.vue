<template>
  <section id="stock-l2" class="l2-panel">
    <div class="l2-header">
      <div class="l2-title">
        <h3>L2 实时盘口快照与 AI 双源诊断</h3>
        <el-tag
          size="small"
          :type="status?.online ? 'success' : status?.configured ? 'warning' : 'info'"
          effect="light"
        >
          {{ statusBadgeText }}
        </el-tag>
        <el-tag v-if="status?.online && status.wine_rss_mb" size="small" type="info" effect="plain">
          容器内存 {{ Math.round(status.wine_rss_mb) }}MB
        </el-tag>
        <el-tag v-if="lastMeta.latencyMs > 0" size="small" type="primary" effect="plain">
          切票 {{ (lastMeta.latencyMs / 1000).toFixed(2) }}s {{ lastMeta.cacheHit ? '· 缓存命中' : '· 实时' }}
        </el-tag>
      </div>

      <div class="l2-actions">
        <el-radio-group v-model="selectedRegion" size="small" @change="onRegionChange">
          <el-radio-button value="full">全屏 1080P</el-radio-button>
          <el-radio-button value="intraday">分时区</el-radio-button>
          <el-radio-button value="orderbook">盘口区</el-radio-button>
          <el-radio-button value="deals">逐笔大单</el-radio-button>
        </el-radio-group>

        <el-button
          type="primary"
          size="small"
          :loading="snapLoading"
          :disabled="status !== null && !status.online"
          @click="captureSnapshot(true)"
        >
          {{ snapBlobUrl ? '刷新盘口截图' : '实时抓取盘口' }}
        </el-button>

        <el-button
          size="small"
          :loading="packetLoading"
          @click="copyAiPacket"
        >
          复制 AI 双源上下文
        </el-button>
      </div>
    </div>

    <div v-if="errorMsg" class="l2-alert">
      <el-alert type="warning" :closable="false" :title="errorMsg" show-icon />
    </div>

    <div class="l2-body">
      <div v-if="!snapBlobUrl && !snapLoading" class="l2-placeholder">
        <div class="l2-placeholder-title">
          按需实时切票抓取独立云端纯行情客户端（零后台占位、不触碰本地实盘）
        </div>
        <p class="l2-placeholder-desc">
          点击右上角「实时抓取盘口」即可将云端通达信秒切至 <strong>{{ stockName || stockCode }} ({{ stockCode }})</strong>
          并返回无损 1920×1080 高清图；登录独立 L2 账号并锁定三栏版面后自动升级为真实十档盘口、前50笔委托队列与逐笔大单还原。
        </p>
        <div v-if="status?.client_window" class="l2-window-hint">
          当前云端客户端窗口：<code>{{ status.client_window }}</code>
        </div>
      </div>

      <div v-else class="l2-image-stage" v-loading="snapLoading" element-loading-text="正在云端切票并渲染高清盘口...">
        <div v-if="lastMeta.windowTitle" class="l2-verify-bar">
          <span>窗口防串票校验：<strong>{{ lastMeta.windowTitle }}</strong></span>
          <span class="l2-zoom-tip">点击图片可放大查看全分辨率细节</span>
        </div>
        <el-image
          v-if="snapBlobUrl"
          :src="snapBlobUrl"
          :preview-src-list="[snapBlobUrl]"
          fit="contain"
          class="l2-preview-img"
        />
      </div>

      <div v-if="packetData" class="l2-packet-box">
        <div class="l2-packet-head">
          <span>双源融合 AI 诊断简报（结构化竞价 + 资金流 + 龙虎榜席位 + L2 视觉指引）</span>
          <el-button link type="primary" size="small" @click="showPacketText = !showPacketText">
            {{ showPacketText ? '收起文本' : '展开文本' }}
          </el-button>
        </div>
        <pre v-if="showPacketText" class="l2-packet-pre">{{ packetData.ai_prompt_markdown }}</pre>
      </div>
    </div>
  </section>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { ElMessage } from 'element-plus'
import {
  fetchL2SnapshotBlob,
  getL2AgentStatus,
  getL2AnalysisPacket,
  type L2AgentStatus,
  type L2AnalysisPacket,
  type L2Region
} from '@/api/l2-agent'

const props = defineProps<{
  stockCode: string
  stockName?: string
}>()

const status = ref<L2AgentStatus | null>(null)
const selectedRegion = ref<L2Region>('full')
const snapLoading = ref(false)
const packetLoading = ref(false)
const snapBlobUrl = ref<string | null>(null)
const errorMsg = ref('')
const packetData = ref<L2AnalysisPacket | null>(null)
const showPacketText = ref(false)
const lastMeta = ref({
  latencyMs: 0,
  cacheHit: false,
  windowTitle: ''
})

const statusBadgeText = computed(() => {
  if (!status.value) return '检测节点中...'
  if (status.value.online) return '云端节点在线'
  if (status.value.configured) return '云端节点离线'
  return '节点未配置'
})

function revokeCurrentBlob() {
  if (snapBlobUrl.value) {
    URL.revokeObjectURL(snapBlobUrl.value)
    snapBlobUrl.value = null
  }
}

async function refreshStatus() {
  try {
    status.value = await getL2AgentStatus()
  } catch {
    status.value = { configured: false, online: false, message: '无法查询 L2 节点状态' }
  }
}

async function captureSnapshot(force = false) {
  if (!/^\d{6}$/.test(props.stockCode)) {
    ElMessage.warning('仅支持 6 位 A 股代码抓取')
    return
  }
  snapLoading.value = true
  errorMsg.value = ''
  try {
    const res = await fetchL2SnapshotBlob(props.stockCode, {
      region: selectedRegion.value,
      force
    })
    revokeCurrentBlob()
    snapBlobUrl.value = res.blobUrl
    lastMeta.value = {
      latencyMs: res.latencyMs,
      cacheHit: res.cacheHit,
      windowTitle: res.windowTitle
    }
    refreshStatus()
  } catch (err: any) {
    errorMsg.value = err?.response?.data?.detail || err?.message || '抓取盘口失败，请确认云端 L2 容器在线'
  } finally {
    snapLoading.value = false
  }
}

function onRegionChange() {
  if (snapBlobUrl.value) {
    captureSnapshot(false)
  }
}

async function copyAiPacket() {
  packetLoading.value = true
  try {
    const data = await getL2AnalysisPacket(props.stockCode, {
      include_image: false,
      region: selectedRegion.value
    })
    packetData.value = data
    showPacketText.value = true
    if (navigator.clipboard?.writeText) {
      await navigator.clipboard.writeText(data.ai_prompt_markdown)
      ElMessage.success('已复制双源 AI 诊断上下文，可直接粘贴给 AI 结合 L2 截图拆解主力手法')
    } else {
      ElMessage.info('已生成双源诊断简报，请在下方展开复制')
    }
  } catch (err: any) {
    ElMessage.error(err?.response?.data?.detail || '生成双源诊断数据包失败')
  } finally {
    packetLoading.value = false
  }
}

watch(
  () => props.stockCode,
  () => {
    revokeCurrentBlob()
    packetData.value = null
    showPacketText.value = false
    errorMsg.value = ''
    lastMeta.value = { latencyMs: 0, cacheHit: false, windowTitle: '' }
  }
)

onMounted(() => {
  refreshStatus()
})

onUnmounted(() => {
  revokeCurrentBlob()
})
</script>

<style scoped>
.l2-panel {
  margin-top: 14px;
  border: 1px solid var(--border-color, #e5e7eb);
  border-radius: 10px;
  background: var(--card-bg, #ffffff);
  overflow: hidden;
}

.l2-header {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 10px;
  padding: 12px 16px;
  border-bottom: 1px solid var(--border-color, #e5e7eb);
}

.l2-title {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}

.l2-title h3 {
  margin: 0;
  font-size: 15px;
  font-weight: 600;
}

.l2-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}

.l2-alert {
  padding: 10px 16px 0;
}

.l2-body {
  padding: 14px 16px;
}

.l2-placeholder {
  padding: 18px 20px;
  border-radius: 8px;
  border: 1px dashed var(--border-color, #cbd5e1);
  background: var(--bg-subtle, rgba(148, 163, 184, 0.08));
}

.l2-placeholder-title {
  font-size: 14px;
  font-weight: 600;
  margin-bottom: 6px;
}

.l2-placeholder-desc {
  margin: 0;
  font-size: 13px;
  line-height: 1.6;
  opacity: 0.85;
}

.l2-window-hint {
  margin-top: 10px;
  font-size: 12px;
  opacity: 0.78;
}

.l2-image-stage {
  min-height: 220px;
  border-radius: 8px;
  overflow: hidden;
  border: 1px solid var(--border-color, #e5e7eb);
  background: #0b0e14;
}

.l2-verify-bar {
  display: flex;
  justify-content: space-between;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 6px 12px;
  font-size: 12px;
  color: #cbd5e1;
  background: #111827;
  border-bottom: 1px solid #1f2937;
}

.l2-zoom-tip {
  color: #94a3b8;
}

.l2-preview-img {
  display: block;
  width: 100%;
  max-height: 620px;
  background: #000;
}

.l2-packet-box {
  margin-top: 12px;
  border: 1px solid var(--border-color, #e5e7eb);
  border-radius: 8px;
  padding: 10px 12px;
  background: var(--bg-subtle, rgba(148, 163, 184, 0.06));
}

.l2-packet-head {
  display: flex;
  align-items: center;
  justify-content: space-between;
  font-size: 13px;
  font-weight: 500;
}

.l2-packet-pre {
  margin: 8px 0 0;
  padding: 10px 12px;
  border-radius: 6px;
  background: rgba(15, 23, 42, 0.06);
  font-size: 12px;
  line-height: 1.6;
  white-space: pre-wrap;
  word-break: break-word;
}
</style>
