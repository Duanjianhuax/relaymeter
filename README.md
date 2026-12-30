# relaymeter

**A metered relay for LLM traffic** — a single-binary, OpenAI-compatible gateway that
records per-request token usage and USD cost.

English | [简体中文](README.zh-CN.md)

> **Status: M1 — skeleton + single upstream, non-streaming.**
> Streaming is **not** implemented yet: `stream: true` returns `501 stream_not_supported`.
> All current limitations are listed under [Roadmap](#roadmap) — nothing is left implicit.

## What works today

- **OpenAI-compatible passthrough.** `POST /v1/chat/completions` and `GET /v1/models`.
  The only field rewritten on the way out is `model` (client alias → upstream model);
  everything else is forwarded byte-for-byte, and the upstream response body is
  returned as-is.
- **API-key auth.** Client keys are stored SHA-256 hashed — the plaintext is shown once
  at seed time and never persisted. Upstream provider keys are sealed at rest with
  AES-256-GCM.
- **Alias routing.** A client-facing model alias resolves to a provider + upstream model
  row, so callers never need to know provider names.
- **Metering.** `prompt_tokens`, `completion_tokens`, and `cost_usd` (6 decimal places)
  are computed per request from the alias price table (USD per 1M tokens). If the
  upstream omits `usage`, tokens are estimated from character count and the row is
  flagged `estimated = true`.
- **SQLite persistence** (WAL mode, pure Go driver, no CGO): `providers`, `models`,
  `api_keys`, `requests`, `traces`, `idempotency`.
- **Health check.** `GET /healthz` → `{"ok":true}`.

## Roadmap

| Area | Status |
|---|---|
| Streaming (`stream: true`) | **501 `stream_not_supported`** — Milestone 2 |
| Multiple upstreams, weights, failover | Milestone 2 |
| Quota / RPM enforcement | Milestone 2 |
| Trace replay, Prometheus metrics | Milestone 3 |
| Web console (Vue 3) | Milestone 4 |
| Admin API | not started — providers/keys are seeded from a YAML file |

## Quick start

```bash
make build                                  # produces ./relaymeter
cp .env.example .env                        # set RELAYMETER_ENC_KEY
cp bootstrap.example.yaml bootstrap.yaml    # seed one provider, one alias, one key
./relaymeter --help                         # prints every supported env var
./relaymeter
```

`RELAYMETER_ENC_KEY` accepts a raw 32-byte string, hex, or base64.

| Environment variable | Meaning |
|---|---|
| `RELAYMETER_ENC_KEY` | **required** — AES key used to seal upstream provider keys |
| `RELAYMETER_LISTEN_ADDR` | listen address, default `:8080` |
| `RELAYMETER_DB_PATH` | SQLite file path, default `./relaymeter.db` |
| `RELAYMETER_BOOTSTRAP` | path to the YAML seed file |
| `RELAYMETER_LOG_LEVEL` | `debug` / `info` / `warn` / `error` |
| `RELAYMETER_ADMIN_ADDR` | reserved for the admin API (unused in M1) |
| `RELAYMETER_ADMIN_TOKEN` | reserved for the admin API (unused in M1) |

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
  "select model, prompt_tokens, completion_tokens, cost_usd from requests order by id desc limit 1;"
```

## Layout

```
cmd/relaymeter/        main package — flag/env wiring, http server
internal/config/       env + YAML bootstrap loading, AES key decoding
internal/cryptoutil/   AES-GCM sealing for upstream provider keys
internal/store/        SQLite access, hand-written SQL, migrations
internal/provider/     OpenAI-compatible upstream adapter, error classification
internal/router/       alias → provider resolution
internal/metering/     token counting and cost calculation
internal/proxy/        HTTP handlers: auth, routing, forwarding, persistence
```

## Stack

Go 1.27 · `net/http` (stdlib mux, no framework) · `modernc.org/sqlite` (pure Go, no CGO,
hand-written SQL, no ORM) · `log/slog` · `gopkg.in/yaml.v3` · `crypto/aes` (GCM)

## License

[Apache-2.0](LICENSE)
