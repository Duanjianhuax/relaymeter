<script setup lang="ts">
import { computed } from 'vue'
import type { MetricCard } from '../format'

const props = defineProps<{ cards: MetricCard[] }>()
const list = computed(() => props.cards)
</script>

<template>
  <div class="cards">
    <div class="card" v-for="c in list" :key="c.label">
      <div class="label">{{ c.label }}</div>
      <div class="value">{{ c.value }}</div>
      <div class="sub" v-if="c.sub">{{ c.sub }}</div>
      <div class="trend" v-if="c.barPct !== undefined">
        <span :style="{ width: Math.min(100, Math.max(0, c.barPct)) + '%' }"></span>
      </div>
    </div>
  </div>
</template>
