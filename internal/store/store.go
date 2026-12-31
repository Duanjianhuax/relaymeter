// Package store is the SQLite persistence layer: hand-written SQL over
// database/sql with modernc.org/sqlite (CGO-free), no ORM.
package store

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed migrations/0001_init.sql
var initSQL string

//go:embed migrations/0002_model_targets.sql
var targetsSQL string

// ErrNotFound is returned by single-row lookups that miss.
var ErrNotFound = errors.New("not found")

// Store wraps the SQLite handle.
type Store struct {
	db *sql.DB
}

// Open opens (and migrates) the SQLite database at path.
func Open(ctx context.Context, path string) (*Store, error) {
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)")
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	// modernc sqlite is safe for concurrent use but a single writer avoids
	// SQLITE_BUSY storms; readers still parallelize under WAL.
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping sqlite: %w", err)
	}
	if _, err := db.ExecContext(ctx, initSQL); err != nil {
		return nil, fmt.Errorf("migrate 0001: %w", err)
	}
	if _, err := db.ExecContext(ctx, targetsSQL); err != nil {
		return nil, fmt.Errorf("migrate 0002: %w", err)
	}
	s := &Store{db: db}
	if err := s.migrate(ctx); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	if err := s.migrateIdempotency(ctx); err != nil {
		return nil, fmt.Errorf("migrate idempotency: %w", err)
	}
	return s, nil
}

// migrate applies idempotent forward-migrations that CREATE IF NOT EXISTS
// cannot express. It is safe to run on every startup and handles both a fresh
// database and one created by an earlier milestone (M1/M2a).
func (s *Store) migrate(ctx context.Context) error {
	// requests.retry_events was added in M2b. Fresh databases already have it
	// via 0001; older ones need the column added.
	hasRetry, err := s.columnExists(ctx, "requests", "retry_events")
	if err != nil {
		return err
	}
	if !hasRetry {
		if _, err := s.db.ExecContext(ctx, `ALTER TABLE requests ADD COLUMN retry_events TEXT`); err != nil {
			return fmt.Errorf("add requests.retry_events: %w", err)
		}
	}

	// Pre-M2b `models` carried provider_id/upstream_model (one provider per
	// alias). M2b moved those into model_targets. If the legacy columns are
	// still present, backfill model_targets (weight 1, preserving enabled) and
	// rebuild models to hold only alias prices.
	legacy, err := s.columnExists(ctx, "models", "provider_id")
	if err != nil {
		return err
	}
	if !legacy {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO model_targets(alias,provider_id,upstream_model,weight,enabled)
SELECT alias,provider_id,upstream_model,1,enabled FROM models`); err != nil {
		return fmt.Errorf("backfill model_targets: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE TABLE models_new (
		alias        TEXT PRIMARY KEY,
		input_price  REAL NOT NULL,
		output_price REAL NOT NULL,
		enabled      INTEGER NOT NULL DEFAULT 1
	)`); err != nil {
		return fmt.Errorf("create models_new: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `
INSERT INTO models_new(alias,input_price,output_price,enabled)
SELECT alias,input_price,output_price,enabled FROM models`); err != nil {
		return fmt.Errorf("copy prices: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP TABLE models`); err != nil {
		return fmt.Errorf("drop models: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE models_new RENAME TO models`); err != nil {
		return fmt.Errorf("rename models_new: %w", err)
	}
	return tx.Commit()
}

// migrateIdempotency adds the T3 replay columns to an idempotency table created
// by an earlier milestone. Fresh databases already have them via 0001; older
// ones get them here, guarded by columnExists so every startup is a no-op.
func (s *Store) migrateIdempotency(ctx context.Context) error {
	cols := []struct {
		name, decl string
	}{
		{"result_body", "BLOB"},
		{"http_status", "INTEGER"},
		{"content_type", "TEXT"},
	}
	for _, c := range cols {
		has, err := s.columnExists(ctx, "idempotency", c.name)
		if err != nil {
			return err
		}
		if has {
			continue
		}
		if _, err := s.db.ExecContext(ctx,
			fmt.Sprintf(`ALTER TABLE idempotency ADD COLUMN %s %s`, c.name, c.decl)); err != nil {
			return fmt.Errorf("add idempotency.%s: %w", c.name, err)
		}
	}
	return nil
}

// columnExists reports whether table has the given column.
func (s *Store) columnExists(ctx context.Context, table, column string) (bool, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			cid       int
			name      string
			ctype     string
			notnull   int
			dfltValue sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dfltValue, &pk); err != nil {
			return false, err
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// Close releases the database handle.
func (s *Store) Close() error { return s.db.Close() }

// Ping verifies connectivity (used by /healthz in tests).
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// ---- providers ----

func (s *Store) UpsertProvider(ctx context.Context, p Provider) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO providers(id,name,type,base_url,api_key_enc,weight,enabled,created_at)
VALUES(?,?,?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET
  name=excluded.name, type=excluded.type, base_url=excluded.base_url,
  api_key_enc=excluded.api_key_enc, weight=excluded.weight, enabled=excluded.enabled`,
		p.ID, p.Name, p.Type, p.BaseURL, p.APIKeyEnc, p.Weight, boolInt(p.Enabled), p.CreatedAt.Unix())
	return err
}

func (s *Store) GetProvider(ctx context.Context, id string) (Provider, error) {
	return scanProvider(s.db.QueryRowContext(ctx, `
SELECT id,name,type,base_url,api_key_enc,weight,enabled,created_at FROM providers WHERE id=?`, id))
}

func (s *Store) ListProviders(ctx context.Context) ([]Provider, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT id,name,type,base_url,api_key_enc,weight,enabled,created_at FROM providers ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Provider
	for rows.Next() {
		p, err := scanProvider(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

func scanProvider(sc interface{ Scan(...any) error }) (Provider, error) {
	var p Provider
	var enabled int
	var created int64
	err := sc.Scan(&p.ID, &p.Name, &p.Type, &p.BaseURL, &p.APIKeyEnc, &p.Weight, &enabled, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrNotFound
	}
	if err != nil {
		return p, err
	}
	p.Enabled = enabled == 1
	p.CreatedAt = time.Unix(created, 0)
	return p, nil
}

// ---- models (alias prices) + model_targets (provider bindings) ----

func (s *Store) UpsertModel(ctx context.Context, m Model) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO models(alias,input_price,output_price,enabled)
VALUES(?,?,?,?)
ON CONFLICT(alias) DO UPDATE SET
  input_price=excluded.input_price, output_price=excluded.output_price,
  enabled=excluded.enabled`,
		m.Alias, m.InputPrice, m.OutputPrice, boolInt(m.Enabled))
	return err
}

func (s *Store) GetModel(ctx context.Context, alias string) (Model, error) {
	var m Model
	var enabled int
	err := s.db.QueryRowContext(ctx, `
SELECT alias,input_price,output_price,enabled FROM models WHERE alias=?`, alias).
		Scan(&m.Alias, &m.InputPrice, &m.OutputPrice, &enabled)
	if errors.Is(err, sql.ErrNoRows) {
		return m, ErrNotFound
	}
	if err != nil {
		return m, err
	}
	m.Enabled = enabled == 1
	return m, nil
}

func (s *Store) ListModels(ctx context.Context) ([]Model, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT alias,input_price,output_price,enabled FROM models ORDER BY alias`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Model
	for rows.Next() {
		var m Model
		var enabled int
		if err := rows.Scan(&m.Alias, &m.InputPrice, &m.OutputPrice, &enabled); err != nil {
			return nil, err
		}
		m.Enabled = enabled == 1
		out = append(out, m)
	}
	return out, rows.Err()
}

func (s *Store) UpsertModelTarget(ctx context.Context, t ModelTarget) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO model_targets(alias,provider_id,upstream_model,weight,enabled)
VALUES(?,?,?,?,?)
ON CONFLICT(alias,provider_id) DO UPDATE SET
  upstream_model=excluded.upstream_model, weight=excluded.weight, enabled=excluded.enabled`,
		t.Alias, t.ProviderID, t.UpstreamModel, t.Weight, boolInt(t.Enabled))
	return err
}

// ListModelTargets returns an alias's provider bindings, ordered by provider id
// for stable routing.
func (s *Store) ListModelTargets(ctx context.Context, alias string) ([]ModelTarget, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT alias,provider_id,upstream_model,weight,enabled FROM model_targets WHERE alias=? ORDER BY provider_id`, alias)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ModelTarget
	for rows.Next() {
		var t ModelTarget
		var enabled int
		if err := rows.Scan(&t.Alias, &t.ProviderID, &t.UpstreamModel, &t.Weight, &enabled); err != nil {
			return nil, err
		}
		t.Enabled = enabled == 1
		out = append(out, t)
	}
	return out, rows.Err()
}

// ---- api keys ----

func (s *Store) UpsertKey(ctx context.Context, k APIKey) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO api_keys(id,key_hash,name,tenant,rpm_limit,daily_budget_usd,enabled,created_at)
VALUES(?,?,?,?,?,?,?,?)
ON CONFLICT(id) DO UPDATE SET
  key_hash=excluded.key_hash, name=excluded.name, tenant=excluded.tenant,
  rpm_limit=excluded.rpm_limit, daily_budget_usd=excluded.daily_budget_usd,
  enabled=excluded.enabled`,
		k.ID, k.KeyHash, k.Name, k.Tenant, k.RPMLimit, k.DailyBudgetUSD, boolInt(k.Enabled), k.CreatedAt.Unix())
	return err
}

func (s *Store) GetKeyByHash(ctx context.Context, hash string) (APIKey, error) {
	var k APIKey
	var enabled int
	var created int64
	err := s.db.QueryRowContext(ctx, `
SELECT id,key_hash,name,tenant,rpm_limit,daily_budget_usd,enabled,created_at
FROM api_keys WHERE key_hash=?`, hash).
		Scan(&k.ID, &k.KeyHash, &k.Name, &k.Tenant, &k.RPMLimit, &k.DailyBudgetUSD, &enabled, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return k, ErrNotFound
	}
	if err != nil {
		return k, err
	}
	k.Enabled = enabled == 1
	k.CreatedAt = time.Unix(created, 0)
	return k, nil
}

// CountKeys returns the number of stored keys (used by bootstrap dedupe).
func (s *Store) CountKeys(ctx context.Context) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM api_keys`).Scan(&n)
	return n, err
}

// ---- requests / usage ----

func (s *Store) InsertRequest(ctx context.Context, r RequestRow) error {
	var retryJSON any
	if len(r.RetryEvents) > 0 {
		b, err := json.Marshal(r.RetryEvents)
		if err != nil {
			return err
		}
		retryJSON = string(b)
	}
	_, err := s.db.ExecContext(ctx, `
INSERT INTO requests(id,key_id,tenant,alias,provider_id,upstream_model,status,http_status,stream,
  prompt_tokens,completion_tokens,estimated,cost_usd,ttfb_ms,total_ms,retry_count,error_code,retry_events,created_at)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		r.ID, r.KeyID, r.Tenant, r.Alias, r.ProviderID, r.UpstreamModel, r.Status, r.HTTPStatus, boolInt(r.Stream),
		r.PromptTokens, r.CompletionTokens, boolInt(r.Estimated), r.CostUSD, r.TTFBMs, r.TotalMs, r.RetryCount, r.ErrorCode, retryJSON, r.CreatedAt.Unix())
	return err
}

// SumCostSince returns the summed cost for a key since the given time
// (inclusive), used for daily-budget enforcement.
func (s *Store) SumCostSince(ctx context.Context, keyID string, since time.Time) (float64, error) {
	var sum sql.NullFloat64
	err := s.db.QueryRowContext(ctx, `
SELECT COALESCE(SUM(cost_usd),0) FROM requests WHERE key_id=? AND created_at>=?`,
		keyID, since.Unix()).Scan(&sum)
	if err != nil {
		return 0, err
	}
	return sum.Float64, nil
}

// ListRequests returns the most recent requests, newest first (admin/tests).
func (s *Store) ListRequests(ctx context.Context, limit int) ([]RequestRow, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT id,key_id,tenant,alias,provider_id,upstream_model,status,http_status,stream,
  prompt_tokens,completion_tokens,estimated,cost_usd,ttfb_ms,total_ms,retry_count,error_code,retry_events,created_at
FROM requests ORDER BY created_at DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RequestRow
	for rows.Next() {
		r, err := scanRequest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func scanRequest(sc interface{ Scan(...any) error }) (RequestRow, error) {
	var r RequestRow
	var stream, estimated int
	var created int64
	var retryJSON sql.NullString
	err := sc.Scan(&r.ID, &r.KeyID, &r.Tenant, &r.Alias, &r.ProviderID, &r.UpstreamModel,
		&r.Status, &r.HTTPStatus, &stream, &r.PromptTokens, &r.CompletionTokens, &estimated,
		&r.CostUSD, &r.TTFBMs, &r.TotalMs, &r.RetryCount, &r.ErrorCode, &retryJSON, &created)
	if err != nil {
		return r, err
	}
	r.Stream = stream == 1
	r.Estimated = estimated == 1
	r.CreatedAt = time.Unix(created, 0)
	if retryJSON.Valid && retryJSON.String != "" {
		_ = json.Unmarshal([]byte(retryJSON.String), &r.RetryEvents)
	}
	return r, nil
}

// Usage aggregates requests by day|provider|alias over [from, to).
func (s *Store) Usage(ctx context.Context, from, to time.Time, groupBy string) ([]UsageBucket, error) {
	var expr string
	switch groupBy {
	case "day":
		expr = "strftime('%Y-%m-%d', created_at, 'unixepoch')"
	case "provider":
		expr = "provider_id"
	case "alias":
		expr = "alias"
	default:
		return nil, fmt.Errorf("invalid group_by %q (day|provider|alias)", groupBy)
	}
	q := fmt.Sprintf(`
SELECT %s AS bucket, count(*), COALESCE(SUM(prompt_tokens),0),
       COALESCE(SUM(completion_tokens),0), COALESCE(SUM(cost_usd),0)
FROM requests WHERE created_at>=? AND created_at<? GROUP BY bucket ORDER BY bucket`, expr)
	rows, err := s.db.QueryContext(ctx, q, from.Unix(), to.Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []UsageBucket
	for rows.Next() {
		var b UsageBucket
		if err := rows.Scan(&b.Bucket, &b.Requests, &b.PromptTokens, &b.CompletionTokens, &b.CostUSD); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// ---- traces ----

// InsertTrace writes the replayable trace for a request (T4). Events is the
// JSON array rendered from the request's timeline.
func (s *Store) InsertTrace(ctx context.Context, t TraceRow) error {
	_, err := s.db.ExecContext(ctx, `
INSERT INTO traces(request_id,request_preview,request_sha256,response_preview,response_sha256,events)
VALUES(?,?,?,?,?,?)
ON CONFLICT(request_id) DO UPDATE SET
  request_preview=excluded.request_preview, request_sha256=excluded.request_sha256,
  response_preview=excluded.response_preview, response_sha256=excluded.response_sha256,
  events=excluded.events`,
		t.RequestID, t.RequestPreview, t.RequestSHA256, t.ResponsePreview, t.ResponseSHA256, t.Events)
	return err
}

// GetTrace returns the trace for a request id, or ErrNotFound.
func (s *Store) GetTrace(ctx context.Context, requestID string) (TraceRow, error) {
	var t TraceRow
	var events sql.NullString
	err := s.db.QueryRowContext(ctx, `
SELECT request_id,request_preview,request_sha256,response_preview,response_sha256,events
FROM traces WHERE request_id=?`, requestID).
		Scan(&t.RequestID, &t.RequestPreview, &t.RequestSHA256, &t.ResponsePreview, &t.ResponseSHA256, &events)
	if errors.Is(err, sql.ErrNoRows) {
		return TraceRow{}, ErrNotFound
	}
	if err != nil {
		return TraceRow{}, err
	}
	t.Events = events.String
	return t, nil
}

// ListRequestsFiltered returns recent requests, newest first, filtering by
// optional status and alias (empty = no filter). limit is caller-clamped.
func (s *Store) ListRequestsFiltered(ctx context.Context, limit int, status, alias string) ([]RequestRow, error) {
	if limit <= 0 {
		limit = 50
	}
	q := `SELECT id,key_id,tenant,alias,provider_id,upstream_model,status,http_status,stream,
  prompt_tokens,completion_tokens,estimated,cost_usd,ttfb_ms,total_ms,retry_count,error_code,retry_events,created_at
FROM requests`
	var conds []string
	var args []any
	if status != "" {
		conds = append(conds, "status=?")
		args = append(args, status)
	}
	if alias != "" {
		conds = append(conds, "alias=?")
		args = append(args, alias)
	}
	if len(conds) > 0 {
		q += " WHERE " + strings.Join(conds, " AND ")
	}
	q += " ORDER BY created_at DESC, id DESC LIMIT ?"
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []RequestRow
	for rows.Next() {
		r, err := scanRequest(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
