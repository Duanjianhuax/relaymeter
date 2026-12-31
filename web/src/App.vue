<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { getToken, setToken, fetchRequests, fetchTrace, fetchMetricsText, AuthError } from './api'
import type { RequestRow, TraceDoc } from './api'
import type { MetricCard } from './format'
import { sumMetric, histogramP95, fmtPct, fmtCost, fmtMs } from './format'
import { STATUS_ORDER } from './status'
import MetricCards from './components/MetricCards.vue'
import RequestsTable from './components/RequestsTable.vue'
import TraceDrawer from './components/TraceDrawer.vue'

const PAGE = 50
const MAX = 200

const tokenInput = ref('')
const tokenPresent = ref(!!getToken())

const statusFilter = ref('all')

const rows = ref<RequestRow[]>([])
const limit = ref(PAGE)
const listLoading = ref(false)
const listError = ref('')

const cards = ref<MetricCard[]>([])

const drawerOpen = ref(false)
const drawerLoading = ref(false)
const drawerError = ref('')
const drawerDoc = ref<TraceDoc | null>(null)

const canLoadMore = computed(() => rows.value.length >= limit.value && limit.value < MAX)

function saveToken() {
  setToken(tokenInput.value.trim())
  tokenPresent.value = !!getToken()
  refreshAll()
}

function resetToken() {
  setToken('')
  tokenPresent.value = !!getToken()
  rows.value = []
  cards.value = []
  listError.value = ''
}

async function loadMetrics() {
  try {
    const text = await fetchMetricsText()
    const total = sumMetric(text, 'relaymeter_requests_total')
    const bad = sumMetric(text, 'relaymeter_requests_total', (l) => l.status === 'failed' || l.status === 'error')
    const cost = sumMetric(text, 'relaymeter_cost_usd_total')
    const p95s = histogramP95(text, 'relaymeter_upstream_latency_seconds')
    const failFrac = total > 0 ? bad / total : 0
    cards.value = [
      { label: '请求总数', value: String(Math.round(total)) },
      {
        label: '失败率',
        value: fmtPct(failFrac),
        sub: `${Math.round(bad)} / ${Math.round(total)}`,
        barPct: failFrac * 100,
      },
      { label: '累计成本', value: fmtCost(cost) },
      { label: '上游 P95', value: fmtMs(p95s * 1000) + ' ms' },
    ]
  } catch (e) {
    cards.value = []
    if (e instanceof AuthError) listError.value = e.message
  }
}

async function loadList() {
  if (!getToken()) return
  listLoading.value = true
  listError.value = ''
  try {
    rows.value = await fetchRequests(limit.value, statusFilter.value)
  } catch (e) {
    listError.value = (e as Error).message
    rows.value = []
  } finally {
    listLoading.value = false
  }
}

function refreshAll() {
  tokenPresent.value = !!getToken()
  loadMetrics()
  loadList()
}

function onFilterChange() {
  limit.value = PAGE
  loadList()
}

function loadMore() {
  if (limit.value >= MAX) return
  limit.value = Math.min(MAX, limit.value + PAGE)
  loadList()
}

async function openTrace(row: RequestRow) {
  drawerOpen.value = true
  drawerLoading.value = true
  drawerError.value = ''
  drawerDoc.value = null
  try {
    drawerDoc.value = await fetchTrace(row.id)
  } catch (e) {
    drawerError.value = (e as Error).message
  } finally {
    drawerLoading.value = false
  }
}

function closeDrawer() {
  drawerOpen.value = false
}

onMounted(() => {
  if (getToken()) refreshAll()
})
</script>

<template>
  <div class="wrap">
    <div class="topbar">
      <h1>relaymeter 运维台</h1>
      <span class="spacer"></span>
      <div class="token-input">
        <input
          type="password"
          v-model="tokenInput"
          placeholder="X-Admin-Token"
          @keyup.enter="saveToken"
        />
        <button class="primary" @click="saveToken">保存</button>
        <button v-if="tokenPresent" @click="resetToken">清除</button>
      </div>
    </div>

    <div v-if="!tokenPresent" class="state">
      未授权：请在上方填入 admin token 并点击「保存」。
    </div>

    <div v-else-if="listError && cards.length === 0 && rows.length === 0" class="state err">
      {{ listError }}
    </div>

    <template v-else>
      <MetricCards :cards="cards" />
      <div class="scope">指标自本次进程启动起的内存计数；下方列表为落库历史，两者口径不同，对不上属正常。</div>

      <div class="toolbar">
        <select v-model="statusFilter" @change="onFilterChange">
          <option value="all">全部状态</option>
          <option v-for="s in STATUS_ORDER" :key="s" :value="s">{{ s }}</option>
        </select>
        <span class="spacer"></span>
        <button :disabled="listLoading" @click="loadList">{{ listLoading ? '加载中…' : '刷新' }}</button>
      </div>

      <div v-if="listError" class="state err" style="margin-bottom: 12px">{{ listError }}</div>

      <RequestsTable :rows="rows" :loading="listLoading" @select="openTrace" />

      <div class="load-more">
        <button :disabled="!canLoadMore || listLoading" @click="loadMore">
          {{ limit >= MAX ? '已加载全部 (≤200)' : '加载更多' }}
        </button>
      </div>
    </template>

    <TraceDrawer v-if="drawerOpen" :doc="drawerDoc" :loading="drawerLoading" :error="drawerError" @close="closeDrawer" />
  </div>
</template>
