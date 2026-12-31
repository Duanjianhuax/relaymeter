<script setup lang="ts">
import type { TraceDoc } from '../api'
import { eventStyle } from '../status'
import { shortSha } from '../format'

const props = defineProps<{ doc: TraceDoc | null; loading: boolean; error: string }>()
const emit = defineEmits<{ (e: 'close'): void }>()

// Events are shown in the order the API returned them (already chronological
// by ts_ms). ts is relative milliseconds; we render each row's ts_ms verbatim.
void props
</script>

<template>
  <div class="drawer-mask" @click.self="emit('close')">
    <div class="drawer">
      <div class="drawer-head">
        <strong>请求轨迹</strong>
        <span class="mono" style="color: var(--muted); font-size: 12px" v-if="doc">{{ doc.request_id }}</span>
        <span class="spacer"></span>
        <button @click="emit('close')">关闭</button>
      </div>

      <div class="drawer-body">
        <div v-if="loading" class="state">加载中…</div>
        <div v-else-if="error" class="state err">{{ error }}</div>
        <template v-else-if="doc">
          <div class="section-title">时间线（{{ doc.events.length }} 个事件）</div>
          <div class="timeline">
            <div
              v-for="(ev, i) in doc.events"
              :key="i"
              class="tl-row"
              :class="{ 'truncated-row': ev.type === 'truncated' }"
            >
              <span class="ts">{{ ev.ts_ms }} ms</span>
              <span>
                <span class="ev-badge" :style="{ background: eventStyle(ev.type).bg, color: eventStyle(ev.type).fg }">
                  {{ ev.type }}
                </span>
              </span>
              <span class="ev-detail">
                <span v-if="ev.provider" class="mono" style="color: var(--muted)">{{ ev.provider }} · </span>
                <span v-if="ev.type === 'truncated'">事件已截断（上限 64）</span>
                <span v-else>{{ ev.detail }}</span>
              </span>
            </div>
            <div v-if="doc.events.length === 0" class="tl-row">
              <span class="ts">-</span>
              <span></span>
              <span class="ev-detail" style="color: var(--muted)">无事件</span>
            </div>
          </div>

          <div class="section-title">请求预览</div>
          <pre class="preview">{{ doc.request_preview || '（空）' }}</pre>
          <div class="sha" :title="doc.request_sha256">sha256: {{ shortSha(doc.request_sha256) }}</div>

          <div class="section-title">响应预览</div>
          <pre class="preview">{{ doc.response_preview || '（空）' }}</pre>
          <div class="sha" :title="doc.response_sha256">sha256: {{ shortSha(doc.response_sha256) }}</div>

          <div class="note">
            响应正文超过 64KB 时，幂等存储会跳过、正文不入库，此处只能看到 200 字符预览与 sha256。
          </div>
        </template>
      </div>
    </div>
  </div>
</template>
