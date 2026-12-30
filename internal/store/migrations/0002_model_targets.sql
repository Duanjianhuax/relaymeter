-- 0002_model_targets.sql — multi-upstream routing (M2b)
--
-- One alias can now be served by several providers. Price stays on `models`
-- (per alias); each row here binds an alias to a provider + upstream model
-- with a weight:
--   weight > 0 → normal traffic, chosen by smooth weighted round-robin
--   weight = 0 → standby: not used for normal traffic, only on failover
CREATE TABLE IF NOT EXISTS model_targets (
    alias          TEXT NOT NULL,
    provider_id    TEXT NOT NULL,
    upstream_model TEXT NOT NULL,
    weight         INTEGER NOT NULL DEFAULT 1,
    enabled        INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (alias, provider_id)
);

CREATE INDEX IF NOT EXISTS idx_model_targets_alias ON model_targets(alias);
