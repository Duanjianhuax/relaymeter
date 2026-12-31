// Formatting helpers — pure, no Vue.

// MetricCard is the view model for one dashboard card.
export interface MetricCard {
  label: string
  value: string
  sub?: string
  barPct?: number
}

export function fmtCost(usd: number): string {
  if (!usd) return '$0.000000'
  return '$' + usd.toFixed(6)
}

// pct of a fraction 0..1, one decimal.
export function fmtPct(frac: number): string {
  if (!isFinite(frac)) return '0.0%'
  return (frac * 100).toFixed(1) + '%'
}

export function fmtMs(ms: number): string {
  return Number.isFinite(ms) ? String(Math.round(ms)) : '-'
}

export function fmtTime(unixSeconds: number): string {
  if (!unixSeconds) return '-'
  const d = new Date(unixSeconds * 1000)
  const pad = (n: number) => String(n).padStart(2, '0')
  return (
    `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ` +
    `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`
  )
}

// shortSha shows the first 8 hex chars; the full value is kept for a title
// tooltip.
export function shortSha(sha: string): string {
  if (!sha) return '-'
  return sha.slice(0, 8)
}

// ---- /metrics text parsing ----

export interface MetricSeries {
  labels: Record<string, string>
  value: number
}

// parseMetricLines returns every sample of `name` (excluding _bucket/_sum/_count
// unless those exact suffixes are requested), with its labels.
export function parseMetricLines(text: string, name: string): MetricSeries[] {
  const out: MetricSeries[] = []
  const re = new RegExp('^' + name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '(\\{[^}]*\\})?\\s+([-0-9.eE+]+)$')
  for (const raw of text.split('\n')) {
    const line = raw.trim()
    if (!line || line.startsWith('#')) continue
    const m = re.exec(line)
    if (!m) continue
    out.push({ labels: parseLabels(m[1] || ''), value: parseFloat(m[2]) })
  }
  return out
}

function parseLabels(s: string): Record<string, string> {
  const labels: Record<string, string> = {}
  if (!s) return labels
  const inner = s.slice(1, -1)
  const re = /([a-zA-Z_]+)="([^"]*)"/g
  let m: RegExpExecArray | null
  while ((m = re.exec(inner)) !== null) {
    labels[m[1]] = m[2]
  }
  return labels
}

export function sumMetric(text: string, name: string, filter?: (l: Record<string, string>) => boolean): number {
  return parseMetricLines(text, name)
    .filter((s) => (filter ? filter(s.labels) : true))
    .reduce((a, s) => a + s.value, 0)
}

// histogramP95 interpolates the 95th percentile from cumulative _bucket samples
// for one provider-agnostic series. Buckets are assumed ascending by le.
export function histogramP95(text: string, name: string): number {
  const buckets = parseMetricLines(text, name + '_bucket')
    .map((s) => ({ le: s.labels['le'] === '+Inf' ? Infinity : parseFloat(s.labels['le']), v: s.value }))
    .filter((b) => !isNaN(b.le))
    .sort((a, b) => a.le - b.le)
  if (buckets.length === 0) return 0
  // Sum across providers: cumulative counts at each le.
  const byLe = new Map<number, number>()
  for (const b of buckets) byLe.set(b.le, (byLe.get(b.le) || 0) + b.v)
  const ordered = Array.from(byLe.entries()).sort((a, b) => a[0] - b[0])
  const total = ordered.length ? ordered[ordered.length - 1][1] : 0
  if (total === 0) return 0
  const target = 0.95 * total
  let prevLe = 0
  let prevCum = 0
  for (const [le, cum] of ordered) {
    if (cum >= target) {
      if (le === Infinity) return prevLe
      // Linear interpolation within [prevLe, le].
      const span = cum - prevCum
      const frac = span > 0 ? (target - prevCum) / span : 1
      return prevLe + (le - prevLe) * frac
    }
    prevLe = le
    prevCum = cum
  }
  return prevLe
}
