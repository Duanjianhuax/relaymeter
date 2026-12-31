-- 0001_init.sql — relaymeter V1 schema
CREATE TABLE IF NOT EXISTS providers (
    id          TEXT PRIMARY KEY,
    name        TEXT NOT NULL,
    type        TEXT NOT NULL,              -- openai | anthropic | dashscope
    base_url    TEXT NOT NULL,
    api_key_enc BLOB NOT NULL,
    weight      INTEGER NOT NULL DEFAULT 1,
    enabled     INTEGER NOT NULL DEFAULT 1,
    created_at  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS models (
    alias          TEXT PRIMARY KEY,
    input_price    REAL NOT NULL,           -- USD / 1M tokens
    output_price   REAL NOT NULL,           -- USD / 1M tokens
    enabled        INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS api_keys (
    id               TEXT PRIMARY KEY,
    key_hash         TEXT NOT NULL UNIQUE,
    name             TEXT,
    tenant           TEXT,
    rpm_limit        INTEGER NOT NULL DEFAULT 60,
    daily_budget_usd REAL NOT NULL DEFAULT 5,
    enabled          INTEGER NOT NULL DEFAULT 1,
    created_at       INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS requests (
    id                TEXT PRIMARY KEY,
    key_id            TEXT,
    tenant            TEXT,
    alias             TEXT,
    provider_id       TEXT,
    upstream_model    TEXT,
    status            TEXT,
    http_status       INTEGER,
    stream            INTEGER NOT NULL DEFAULT 0,
    prompt_tokens     INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    estimated         INTEGER NOT NULL DEFAULT 0,
    cost_usd          REAL NOT NULL DEFAULT 0,
    ttfb_ms           INTEGER NOT NULL DEFAULT 0,
    total_ms          INTEGER NOT NULL DEFAULT 0,
    retry_count       INTEGER NOT NULL DEFAULT 0,
    error_code        TEXT,
    retry_events      TEXT,                  -- JSON array of failover hops (M2b)
    created_at        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS traces (
    request_id       TEXT PRIMARY KEY,
    request_preview  TEXT,
    request_sha256   TEXT,
    response_preview TEXT,
    response_sha256  TEXT,
    events           TEXT                   -- JSON array
);

CREATE TABLE IF NOT EXISTS idempotency (
    request_id   TEXT PRIMARY KEY,
    state        TEXT,                       -- running | done
    result_ref   TEXT,
    result_body  BLOB,                       -- first response body, replayed verbatim (≤64KB)
    http_status  INTEGER,                    -- first response status code (for replay)
    content_type TEXT,                       -- first response content-type (for replay)
    created_at   INTEGER
);

CREATE INDEX IF NOT EXISTS idx_requests_created    ON requests(created_at);
CREATE INDEX IF NOT EXISTS idx_requests_key_created ON requests(key_id, created_at);
CREATE INDEX IF NOT EXISTS idx_requests_alias_created ON requests(alias, created_at);
