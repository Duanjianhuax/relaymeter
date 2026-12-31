# Changelog

All notable changes to relaymeter. Format loosely follows
[Keep a Changelog](https://keepachangelog.com/); versions follow SemVer.

## [0.1.0] — 2026-12-31

First tagged release. The gateway is functionally complete through M4, packaged for
others to clone and run in M5.

- OpenAI-compatible gateway: `POST /v1/chat/completions` + `GET /v1/models`, byte-for-byte passthrough with only `model` rewritten.
- Streaming (SSE) with honest accounting: `ok` / `failed` / `incomplete` / `error`, recording `ttfb_ms` and `total_ms`.
- Multi-upstream routing by weight with standby failover on retryable errors.
- Retry with backoff and a per-provider circuit breaker (5 faults / 30s / one half-open probe).
- Idempotent replay via `X-Request-Id` for non-stream requests.
- Anthropic (Messages API) and DashScope adapters, both translating to/from OpenAI shapes.
- Per-request token metering and USD cost; per-key RPM window and daily budget.
- Prometheus metrics, per-request traces, and a read-only admin API (token, fail-closed).
- Embedded single-page ops console at `/ui/` (request table + trace drawer), no extra API surface.
- Delivery: GitHub Actions CI (gofmt / vet / test / lint gate / web build), a lint gate that blocks only new issues, `make release` producing stripped, version-stamped binaries for linux/amd64, linux/arm64, darwin/arm64, and this changelog.
