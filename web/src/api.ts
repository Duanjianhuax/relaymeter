// Admin API client. The token lives in sessionStorage and is sent as
// X-Admin-Token on every /admin/* request (the /ui/ HTML itself is open).

const TOKEN_KEY = 'relaymeter_admin_token'

export function getToken(): string {
  return sessionStorage.getItem(TOKEN_KEY) || ''
}

export function setToken(t: string): void {
  if (t) sessionStorage.setItem(TOKEN_KEY, t)
  else sessionStorage.removeItem(TOKEN_KEY)
}

// AuthError means the request reached the server but was rejected (401/403) or
// the token-bearing call otherwise failed at the auth layer — the UI shows
// 「鉴权失败，请检查 token」 for these rather than a blank screen.
export class AuthError extends Error {}

export interface RequestRow {
  id: string
  key_id: string
  tenant: string
  alias: string
  provider_id: string
  upstream_model: string
  status: string
  http_status: number
  stream: boolean
  prompt_tokens: number
  completion_tokens: number
  estimated: boolean
  cost_usd: number
  ttfb_ms: number
  total_ms: number
  retry_count: number
  error_code: string
  created_at: number
}

export interface TraceEvent {
  ts_ms: number
  type: string
  provider: string
  detail: string
}

export interface TraceDoc {
  request_id: string
  request_preview: string
  request_sha256: string
  response_preview: string
  response_sha256: string
  events: TraceEvent[]
}

async function adminFetch(path: string): Promise<Response> {
  let resp: Response
  try {
    resp = await fetch(path, { headers: { 'X-Admin-Token': getToken() } })
  } catch (e) {
    throw new Error('网络请求失败：' + (e as Error).message)
  }
  if (resp.status === 401 || resp.status === 403) {
    throw new AuthError('鉴权失败，请检查 token')
  }
  if (!resp.ok) {
    throw new Error('服务端错误 (' + resp.status + ')')
  }
  return resp
}

export async function fetchRequests(limit: number, status: string): Promise<RequestRow[]> {
  const q = new URLSearchParams({ limit: String(limit) })
  if (status && status !== 'all') q.set('status', status)
  const resp = await adminFetch('/admin/requests?' + q.toString())
  const data = (await resp.json()) as { requests?: RequestRow[] }
  return data.requests || []
}

export async function fetchTrace(id: string): Promise<TraceDoc> {
  const resp = await adminFetch('/admin/traces?id=' + encodeURIComponent(id))
  return (await resp.json()) as TraceDoc
}

export async function fetchMetricsText(): Promise<string> {
  const resp = await adminFetch('/metrics')
  return resp.text()
}
