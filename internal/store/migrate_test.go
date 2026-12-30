package store

import (
	"context"
	"testing"
	"time"
)

// TestMigrationFromM2aSchema builds a database with the exact M2a-era schema
// (models carrying provider_id/upstream_model, requests without retry_events),
// inserts realistic rows, then opens it with the current code and asserts the
// forward migration: legacy models become model_targets (weight 1, one per
// alias), models keeps prices, requests gains retry_events (NULL for old rows),
// and nothing is lost.
func TestMigrationFromM2aSchema(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/old.db"

	// 1. Create an M2a-shaped DB by hand (pre-M2b DDL).
	old, err := sqlOpenRaw(path)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	mustExec(t, old, `
CREATE TABLE providers(id TEXT PRIMARY KEY, name TEXT NOT NULL, type TEXT NOT NULL,
  base_url TEXT NOT NULL, api_key_enc BLOB NOT NULL, weight INTEGER DEFAULT 1,
  enabled INTEGER DEFAULT 1, created_at INTEGER NOT NULL)`)
	mustExec(t, old, `
CREATE TABLE models(alias TEXT PRIMARY KEY, provider_id TEXT NOT NULL,
  upstream_model TEXT NOT NULL, input_price REAL NOT NULL, output_price REAL NOT NULL,
  enabled INTEGER DEFAULT 1)`)
	mustExec(t, old, `
CREATE TABLE api_keys(id TEXT PRIMARY KEY, key_hash TEXT NOT NULL UNIQUE, name TEXT,
  tenant TEXT, rpm_limit INTEGER DEFAULT 60, daily_budget_usd REAL DEFAULT 5,
  enabled INTEGER DEFAULT 1, created_at INTEGER NOT NULL)`)
	mustExec(t, old, `
CREATE TABLE requests(id TEXT PRIMARY KEY, key_id TEXT, tenant TEXT, alias TEXT,
  provider_id TEXT, upstream_model TEXT, status TEXT, http_status INTEGER, stream INTEGER,
  prompt_tokens INTEGER, completion_tokens INTEGER, estimated INTEGER DEFAULT 0,
  cost_usd REAL, ttfb_ms INTEGER, total_ms INTEGER, retry_count INTEGER DEFAULT 0,
  error_code TEXT, created_at INTEGER NOT NULL)`)
	mustExec(t, old, `CREATE TABLE traces(request_id TEXT PRIMARY KEY, request_preview TEXT,
  request_sha256 TEXT, response_preview TEXT, response_sha256 TEXT, events TEXT)`)
	mustExec(t, old, `CREATE TABLE idempotency(request_id TEXT PRIMARY KEY, state TEXT,
  result_ref TEXT, created_at INTEGER)`)

	now := time.Now().Unix()
	mustExecArgs(t, old, `INSERT INTO providers(id,name,type,base_url,api_key_enc,weight,enabled,created_at)
  VALUES('p1','Fake','openai','http://x',x'00',1,1,?)`, now)
	mustExecArgs(t, old, `INSERT INTO models(alias,provider_id,upstream_model,input_price,output_price,enabled)
  VALUES('chat-fast','p1','up-old',1.0,2.0,1)`)
	mustExecArgs(t, old, `INSERT INTO api_keys(id,key_hash,name,tenant,rpm_limit,daily_budget_usd,enabled,created_at)
  VALUES('k1','hash','demo','t',60,5,1,?)`, now)
	mustExecArgs(t, old, `INSERT INTO requests(id,key_id,tenant,alias,provider_id,upstream_model,status,
  http_status,stream,prompt_tokens,completion_tokens,estimated,cost_usd,ttfb_ms,total_ms,retry_count,error_code,created_at)
  VALUES('r1','k1','t','chat-fast','p1','up-old','ok',200,0,10,20,0,0.00005,5,8,0,'',?)`, now)
	_ = old.Close()

	// 2. Open with current code → triggers forward migration.
	st, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("open (migrate): %v", err)
	}
	defer st.Close()

	// models now holds prices only, one row preserved.
	m, err := st.GetModel(ctx, "chat-fast")
	if err != nil {
		t.Fatalf("get model: %v", err)
	}
	if m.InputPrice != 1.0 || m.OutputPrice != 2.0 || !m.Enabled {
		t.Fatalf("model price lost in migration: %+v", m)
	}

	// The legacy provider_id/upstream_model became a weight=1 target.
	targets, err := st.ListModelTargets(ctx, "chat-fast")
	if err != nil {
		t.Fatalf("list targets: %v", err)
	}
	if len(targets) != 1 {
		t.Fatalf("want 1 backfilled target, got %d: %+v", len(targets), targets)
	}
	got := targets[0]
	if got.ProviderID != "p1" || got.UpstreamModel != "up-old" || got.Weight != 1 || !got.Enabled {
		t.Fatalf("backfilled target wrong: %+v", got)
	}

	// Old requests rows survive; retry_events is NULL (zero value) and readable.
	rows, err := st.ListRequests(ctx, 10)
	if err != nil {
		t.Fatalf("list requests: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("want 1 request, got %d", len(rows))
	}
	if rows[0].ID != "r1" || rows[0].PromptTokens != 10 || rows[0].CompletionTokens != 20 {
		t.Fatalf("request data lost: %+v", rows[0])
	}
	if len(rows[0].RetryEvents) != 0 {
		t.Fatalf("old request should have nil retry_events, got %+v", rows[0].RetryEvents)
	}

	// Re-open: migration must be a no-op the second time (idempotent).
	st2, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("re-open: %v", err)
	}
	defer st2.Close()
	if _, err := st2.GetModel(ctx, "chat-fast"); err != nil {
		t.Fatalf("model gone after re-open: %v", err)
	}
	targets2, _ := st2.ListModelTargets(ctx, "chat-fast")
	if len(targets2) != 1 {
		t.Fatalf("re-open duplicated targets: %+v", targets2)
	}
}
