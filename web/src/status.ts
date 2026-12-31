// Status color mapping — kept in one place (never scattered across components).
export type ReqStatus = 'ok' | 'failed' | 'incomplete' | 'error'

export const STATUS_ORDER: ReqStatus[] = ['ok', 'failed', 'incomplete', 'error']

// bg/fg are CSS color pairs for the status badge.
export const STATUS_COLORS: Record<ReqStatus, { bg: string; fg: string; label: string }> = {
  ok: { bg: '#e6f4ea', fg: '#1e7b34', label: 'ok' },
  failed: { bg: '#fde7d3', fg: '#b45309', label: 'failed' },
  incomplete: { bg: '#fef7d3', fg: '#946200', label: 'incomplete' },
  error: { bg: '#fbe0e0', fg: '#b42318', label: 'error' },
}

export function statusColor(s: string) {
  return STATUS_COLORS[s as ReqStatus] ?? { bg: '#eee', fg: '#333', label: s }
}

// Trace event type -> a subtle style so seven types read distinctly.
export const EVENT_STYLES: Record<string, { bg: string; fg: string }> = {
  attempt: { bg: '#eef2ff', fg: '#3730a3' },
  retry: { bg: '#fdf2e2', fg: '#9a5b00' },
  failover: { bg: '#e0f2fe', fg: '#075985' },
  circuit_open: { bg: '#fbe0e0', fg: '#b42318' },
  error: { bg: '#fbe0e0', fg: '#b42318' },
  done: { bg: '#e6f4ea', fg: '#1e7b34' },
  truncated: { bg: '#e5e7eb', fg: '#374151' },
}

export function eventStyle(t: string) {
  return EVENT_STYLES[t] ?? { bg: '#eee', fg: '#333' }
}
