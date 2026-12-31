# relaymeter

**A metered relay for LLM traffic** — a single-binary, OpenAI-compatible gateway that
records per-request token usage and USD cost.

English | [简体中文](README.zh-CN.md)

> **Status: M2b complete — multi-upstream routing, failover, per-key quota, and
> Anthropic + DashScope adapters.** One model alias can be served by several
> providers with weights (smooth weighted round-robin) and a standby (weight 0)
> taken over on primary failure. Each API key has an RPM window and a daily
> budget. Native Anthropic (Messages API) and DashScope adapters are in. Retries
> with backoff, a per-provider circuit breaker, idempotent replay via
> `X-Request-Id`, request traces, Prometheus metrics, and a read-only admin API
> are all in (M3). Remaining gaps are in the [Roadmap](#roadmap).

## What works today

- **OpenAI-compatible passthrough.** `POST /v1/chat/completions` and `GET /v1/models`.
  The only field rewritten on the way out is `model` (client alias → upstream model);
  everything else is forwarded byte-for-byte, and the upstream response body is
  returned as-is.
- **Streaming (SSE).** `stream: true` streams frames to the client as they arrive
  (`http.Flusher` per frame, no buffering). The gateway auto-injects
  `stream_options.include_usage` so it can read the final usage frame; it appends a
  terminating `[DONE]` if the upstream omits it. `ttfb_ms` is recorded alongside
  `total_ms`.
- **Honest stream accounting.** If the client disconnects mid-stream the request is
  saved as `incomplete` with the cost consumed so far; if the upstream breaks after
  bytes are already sent, an in-stream `data: {"error":...}` frame is emitted and the
  request is saved as `failed`. Neither is silently dropped.
- **Multi-upstream routing.** One alias maps to several providers bound with weights.
  Normal traffic is distributed by **smooth weighted round-robin** (near-exact over
  many requests). `weight = 0` means **standby**: no normal traffic, only taken over
  when the primary fails. Failover happens **only for retryable errors** (connect /
  timeout / 5xx / 429), at most one cross-provider hop; client 4xx passes through
  verbatim. Each hop is recorded as a `retry_event` on the request.
  **Caveat — 429 amplification:** a 429 (rate limited) is retryable, so it triggers
  failover to the standby. If both targets share the same upstream quota, that turns
  one client request into two upstream calls and can *worsen* the rate limiting.
  This is the classic retry-amplification trade-off, not a bug; configure standbys on
  distinct quotas if that matters.
- **Retry with backoff.** One client request may make at most 3 upstream calls in
  total (first try + retries + failover share one budget). A same-provider retry
  backs off 200ms then 600ms (±20% jitter); a cross-provider failover does not
  wait. Retry events are one per retry (3 attempts → 2 events).
- **Per-provider circuit breaker.** Each provider has a breaker counting **faults
  per attempt** (5xx / timeout / connection error, plus an upstream 401/403 — a
  broken provider key). After **5** consecutive faults it opens for **30s** and
  is dropped from the candidate list (other providers keep serving; it does not
  reject the whole request). After the window a **half-open** state admits exactly
  **one** probe: success closes, failure re-opens for another 30s. `429` and
  non-auth `4xx` are **not** counted — they say nothing about upstream health.
  An upstream **401/403 (broken provider credential) IS counted** as a fault but
  is **never retried**: a wrong key would fail every retry identically, so after
  5 such auth failures the breaker opens and the alias starts returning `503
  circuit_open`. If you see that, check the provider's key, not the gateway.
  If every candidate is open before any attempt, the request returns `503
  circuit_open` with `status = error`, `cost = 0`, no upstream call. If the
  breaker opens *mid-request* (an attempt already failed), the 503 is recorded
  `status = failed` — that row's upstream was touched.
- **Idempotent replay (`X-Request-Id`).** A **non-stream** request that carries an
  `X-Request-Id` header executes **at most once**: the first request runs and
  its result is stored; a same-ID request that arrives while it is still running
  gets `409 request_in_progress`; one that arrives after it finished gets `200`
  with the **byte-identical** first response and `X-Idempotent-Replay: true`.
  Replays and 409s are not real requests — they consume no RPM and are not
  blocked by the daily budget. A failed first request is also replayed (same
  status + body), never re-executed. **Scope limits:** streaming requests
  (`stream: true`) never participate — SSE cannot be replayed; and a response
  larger than **64 KB** is served but not stored (it returns `X-Idempotency:
  skipped`, and a resend re-executes). A `running` key older than 60s is treated
  as a crashed owner and reclaimed, so a process death never locks an ID forever.
- **API-key auth.** Client keys are stored SHA-256 hashed — the plaintext is shown once
  at seed time and never persisted. Upstream provider keys are sealed at rest with
  AES-256-GCM.
- **Metering.** `prompt_tokens`, `completion_tokens`, and `cost_usd` (6 decimal places)
  are computed per request from the alias price table (USD per 1M tokens). If the
  upstream omits `usage`, tokens are estimated from character count and the row is
  flagged `estimated = true`.
- **Per-key quota.** Each API key has an `rpm_limit` (60s in-memory sliding
  window, pruned on every request so memory stays bounded) and a
  `daily_budget_usd` (seeded from the `requests` table for **this key only**,
  per natural day, then accrued in memory). The natural day resets at the
  **server's local midnight** (the limiter's clock timezone). Over either limit →
  `429` with `rate_limited` or `quota_exceeded`. Budget counts `ok`, `failed`,
  and `incomplete` requests' real consumed cost. **The budget is a soft limit:**
  the check runs when a request arrives and the cost is charged after it
  completes, so requests already in flight can overshoot by roughly their own
  cost. Enforcement is per process — a second instance would track its own spend.
  `rpm_limit = 0` or `daily_budget_usd = 0` means **unlimited**, not "blocked"
  (the checks gate on `> 0`). To disable a leaked key, disable the key itself,
  not by zeroing its limits. 429 responses are still written to `requests`
  (`status = error`, `cost = 0`), so any "request count" derived from that table
  **includes rejected requests** — filter `error_code IN ('rate_limited',
  'quota_exceeded')` if you want actual upstream call volume.
- **SQLite persistence** (WAL mode, pure Go driver, no CGO): `providers`, `models`,
  `model_targets`, `api_keys`, `requests`, `traces`, `idempotency`.
- **Provider adapters.** OpenAI-compatible (default), Anthropic (Messages API),
  and DashScope (native generation API). Each adapter translates both
  directions — requests and responses — into the OpenAI shapes the gateway and
  its OpenAI-SDK clients expect:
  - *Anthropic:* system → top-level `system`, `max_tokens` defaulted; content
    blocks → `choices[].message`, `stop_reason` → `finish_reason`. Its **stream
    is translated into OpenAI chunk frames** (`message_start` /
    `content_block_delta` / `message_delta` → `chat.completion.chunk` with
    `choices[].delta`); usage is assembled from `message_start` (input) and
    `message_delta` (output).
  - *DashScope:* `input.messages` / `parameters` nesting and
    `incremental_output` for streaming; `output.choices[].message` →
    `choices[].message`. Its stream has **no `[DONE]` sentinel**, so the adapter
    synthesizes the terminal finish + usage + `[DONE]` frames; the `"null"`
    finish_reason on non-terminal frames is normalized away.
  - Providers exposing DashScope's OpenAI "compatible mode" should use the
    `openai` type with the `.../compatible-mode` base URL instead.
- **Health check.** `GET /healthz` → `{"ok":true}`.

## Roadmap

| Area | Status |
|---|---|
| Streaming (`stream: true`) | ✅ implemented (M2a) |
| Multiple upstreams, weights, failover | ✅ implemented (M2b part 1) |
| Quota / RPM enforcement | ✅ implemented (M2b part 2) |
| Anthropic adapter | ✅ implemented (M2b part 3) |
| DashScope adapter | ✅ implemented (M2b part 3) |
| Tool / function calling | openai-type upstreams only — passthrough; anthropic / dashscope return `400 unsupported_parameter` |
| Retry with backoff, attempt budget | ✅ implemented (M3 part 1) |
| Circuit breaker (5 faults / 30s / 1 half-open probe) | ✅ implemented (M3 part 2) |
| Idempotent replay (`X-Request-Id`, non-stream, ≤64KB) | ✅ implemented (M3 part 3) |
| Trace replay, Prometheus metrics | ✅ implemented (M3 part 4) |
| Web console (Vue 3) | ✅ implemented (M4) |
| Admin API (read-only traces/requests/metrics) | ✅ implemented (M3 part 4) — providers/keys still seeded from YAML |
| CI, lint gate, signed versioned releases | ✅ implemented (M5) |
| Lint debt cleanup (89 pre-existing issues) | ⬜ not started (M6) — tracked in [`docs/lint.md`](docs/lint.md) |

## Quick start

Three commands bring up the gateway (Go 1.27+, no CGO):

```bash
# 1. Fill in two required secrets. Set RELAYMETER_ENC_KEY, and set
#    RELAYMETER_ADMIN_TOKEN (without it the admin port + /ui/ never start).
cp .env.example .env

# 2. Build the binary (and the embedded ops console).
make web && make build

# 3. Source the env and run. Data plane on :8080, admin + /ui/ on :9090.
set -a; . ./.env; set +a; ./relaymeter
```

You also need a seed: `cp bootstrap.example.yaml bootstrap.yaml` (and set
`RELAYMETER_BOOTSTRAP=./bootstrap.yaml`) to create one provider, one alias and one
client key on first start. `RELAYMETER_ENC_KEY` accepts a raw 32-byte string, hex,
or base64. Run `./relaymeter --help` for the full flag/env summary, and
`./relaymeter -version` for the build version.

| Environment variable | Default | If unset |
|---|---|---|
| `RELAYMETER_ENC_KEY` | — | **Fatal**: the process refuses to start (AES key for provider-key sealing is mandatory) |
| `RELAYMETER_ADMIN_TOKEN` | — | Admin API **and `/ui/` do not start** (fail-closed; a `WARN` is logged). Data plane still serves. |
| `RELAYMETER_LISTEN_ADDR` | `:8080` | Data plane binds the default address |
| `RELAYMETER_ADMIN_ADDR` | `127.0.0.1:9090` | Admin/metrics bind loopback:9090 |
| `RELAYMETER_DB_PATH` | `./relaymeter.db` | SQLite file created next to the CWD |
| `RELAYMETER_BOOTSTRAP` | (none) | No seeding; the DB starts empty (no providers/keys → client calls 401/404) |
| `RELAYMETER_LOG_LEVEL` | `info` | Stays at `info` |

### Send a request

```bash
curl -s http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-demo-REPLACE_ME" \
  -H "Content-Type: application/json" \
  -d '{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}'
```

The upstream JSON is returned unchanged; a row lands in `requests` with the token
counts and `cost_usd`:

```bash
sqlite3 relaymeter.db \
  "select alias, prompt_tokens, completion_tokens, cost_usd from requests order by id desc limit 1;"
```

### Stream a response

```bash
curl -N http://127.0.0.1:8080/v1/chat/completions \
  -H "Authorization: Bearer sk-demo-REPLACE_ME" \
  -H "Content-Type: application/json" \
  -d '{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"count to 5"}]}'
```

Frames are flushed as they arrive; the final `data: [DONE]` is guaranteed.
The `requests` row for a stream carries `stream=1`, `ttfb_ms`, `total_ms`, and
`status` ∈ `ok` / `failed` / `incomplete` / `error`. The first three reached an
upstream (the last two still record consumed cost); `error` marks a gateway-side
rejection that never reached an upstream (bad auth / unknown alias / unsupported
parameter / rate limit / over budget), with `cost_usd = 0`.

### Observe: admin API + metrics

The admin API and `/metrics` listen on a **separate** port (`RELAYMETER_ADMIN_ADDR`,
default `127.0.0.1:9090`) so alias/provider labels never leak through the
client-facing port. It is **fail-closed**: if `RELAYMETER_ADMIN_TOKEN` is unset
the listener is not started (a `WARN` is logged). Every endpoint except
`/admin/healthz` requires the `X-Admin-Token` header (compared in constant time);
a wrong or missing token returns `401 {"error":"unauthorized"}`.

| Endpoint | Purpose |
|---|---|
| `GET /admin/healthz` | `{"status":"ok","version":"..."}` — probe, no token |
| `GET /admin/traces?id=<request_id>` | one request's replayable trace; `404` if absent |
| `GET /admin/requests?limit=50&status=&alias=` | recent requests, newest first; `limit` clamped to 200 |
| `GET /metrics` | Prometheus text exposition |

```bash
curl -s -H "X-Admin-Token: $TOKEN" http://127.0.0.1:9090/admin/traces?id=<id>
curl -s -H "X-Admin-Token: $TOKEN" http://127.0.0.1:9090/metrics
```

Every request writes a trace (keyed by its request id) with a JSON `events`
timeline — `attempt` / `retry` / `failover` / `circuit_open` / `error` / `done`,
plus a `truncated` marker past 64 events — and a body preview truncated to 200
runes with a full-body sha256.

Five metrics are exposed (labels never include `key_id`/`tenant`; an untouched
upstream is `provider="unknown"`; `status` matches the four `requests.status`
values):

| Metric | Labels |
|---|---|
| `relaymeter_requests_total` | `provider`, `alias`, `status` |
| `relaymeter_tokens_total` | `provider`, `type` (`prompt`\|`completion`) |
| `relaymeter_cost_usd_total` | `provider`, `alias` |
| `relaymeter_upstream_latency_seconds` | `provider` (histogram, buckets 0.05…30) |
| `relaymeter_idempotent_replays_total` | — |

Idempotent replays bump only `relaymeter_idempotent_replays_total`: they produce
no upstream call, no `requests_total`, and no trace row.

### Observe: web console (`/ui/`)

A single-page ops console is embedded in the binary at `/ui/` (served on the
admin port, no token needed for the HTML itself). Build it first, then rebuild
the binary so the fresh assets get embedded:

```bash
make web     # cd web && npm ci && npm run build → internal/admin/dist/
make build   # embeds dist/ into ./relaymeter via //go:embed
```

Open `http://127.0.0.1:9090/ui/` and paste your `RELAYMETER_ADMIN_TOKEN` into the
token box (kept in `sessionStorage`, sent as `X-Admin-Token`). Until you do, the
page shows `未授权` and sends no `/admin/*` requests. The console reads only the
existing admin endpoints — no extra API surface.

Screenshots (all on the admin port, seeded with a token): a request list with
metric cards and the scope note (the cards count from process start; the table
below is DB history), the trace drawer with its event timeline, and the filtered
error view:

![request list](docs/screenshots/01-list.png)

![trace drawer](docs/screenshots/02-drawer.png)

![filtered errors](docs/screenshots/03-filter-error.png)

**Prometheus scraping:** `/metrics` requires the token too, so a scrape config
must send the `X-Admin-Token` header or every scrape gets `401`:

```yaml
scrape_configs:
  - job_name: relaymeter
    static_configs: [{ targets: ['127.0.0.1:9090'] }]
    http_headers:
      X-Admin-Token:
        values: ['<token>']
```

## Layout

```
cmd/relaymeter/        main package — flag/env wiring, http server
internal/config/       env + YAML bootstrap loading, AES key decoding
internal/cryptoutil/   AES-GCM sealing for upstream provider keys
internal/store/        SQLite access, hand-written SQL, migrations
internal/provider/     OpenAI-compatible upstream adapter (complete + SSE stream)
internal/router/       alias → provider resolution
internal/metering/     token counting and cost calculation
internal/proxy/        HTTP handlers: auth, routing, forwarding, SSE stream, persistence
internal/trace/        per-request event timeline + preview/sha256
internal/metrics/      hand-written Prometheus exposition (5 series, no third-party dep)
internal/admin/        admin API + /metrics (separate port, token fail-closed)
```

**Request path.** `cmd/relaymeter` wires the servers. A `/v1/chat/completions`
call enters `proxy`, which authenticates the client key and checks quota, then
asks `router` to resolve the alias into weighted providers. `proxy` runs the retry /
failover / circuit-breaker / idempotency logic and calls a `provider` adapter
(OpenAI / Anthropic / DashScope) that talks to the upstream. Each attempt emits
`trace` events and bumps `metrics`, and the finished request is persisted through
`store` (SQLite), with `metering` computing tokens and cost. The read-only `admin`
server re-reads `store` + `metrics` and serves `/ui/`.

## Known limitations

- **Tool / function calling** is passed through only for `openai`-type upstreams.
  The Anthropic and DashScope adapters do **not** translate tool calls — a request
  carrying `tools` to those providers returns `400 unsupported_parameter`. This is
  a deliberate M2b scope boundary, not a bug.
- The daily-budget quota is **per process** (multi-instance deployments each track
  their own spend), and it is a **soft** limit (in-flight requests can overshoot by
  about one request's cost).
- Streaming requests do not participate in idempotent replay (SSE cannot be
  replayed), and responses over 64 KB are served but not stored for replay.

## Quality gate

CI runs `gofmt`, `go vet`, `go test`, a lint gate, and a web build. Linting is a
gate on **new** code only: pre-existing issues at the M4 baseline are recorded in
[`docs/lint.md`](docs/lint.md) and excluded via
`golangci-lint run --new-from-rev=<baseline> ./...`, so they never silently grow.
Cleanup of the recorded backlog is scheduled for M6.

## Stack

Go 1.27 · `net/http` (stdlib mux, no framework) · `modernc.org/sqlite` (pure Go, no CGO,
hand-written SQL, no ORM) · `log/slog` · `gopkg.in/yaml.v3` · `crypto/aes` (GCM)

## License

[Apache-2.0](LICENSE)
