<script setup lang="ts">
import type { RequestRow } from '../api'
import { statusColor } from '../status'
import { fmtTime, fmtMs, fmtCost } from '../format'

const props = defineProps<{ rows: RequestRow[]; loading: boolean }>()
const emit = defineEmits<{ (e: 'select', row: RequestRow): void }>()

function tokens(r: RequestRow): string {
  return r.prompt_tokens + '/' + r.completion_tokens
}

function onRow(r: RequestRow) {
  emit('select', r)
}
</script>

<template>
  <table class="requests">
    <thead>
      <tr>
        <th>时间</th>
        <th>别名</th>
        <th>provider</th>
        <th>状态</th>
        <th>HTTP</th>
        <th>耗时(ms)</th>
        <th>token(in/out)</th>
        <th>成本</th>
        <th>重试</th>
      </tr>
    </thead>
    <tbody>
      <tr v-for="r in rows" :key="r.id" @click="onRow(r)">
        <td class="mono">{{ fmtTime(r.created_at) }}</td>
        <td>{{ r.alias || '-' }}</td>
        <td class="mono">{{ r.provider_id || '-' }}</td>
        <td>
          <span class="badge" :style="{ background: statusColor(r.status).bg, color: statusColor(r.status).fg }">
            {{ statusColor(r.status).label }}
          </span>
        </td>
        <td class="mono">{{ r.http_status }}</td>
        <td class="mono">{{ fmtMs(r.total_ms) }}</td>
        <td class="mono">{{ tokens(r) }}</td>
        <td class="mono">{{ fmtCost(r.cost_usd) }}</td>
        <td class="mono">{{ r.retry_count }}</td>
      </tr>
      <tr v-if="rows.length === 0 && !loading">
        <td colspan="9" style="text-align: center; color: var(--muted); padding: 32px">暂无请求</td>
      </tr>
    </tbody>
  </table>
</template>
