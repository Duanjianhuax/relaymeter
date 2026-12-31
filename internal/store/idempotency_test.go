package store

import (
	"context"
	"testing"
	"time"
)

// TestMigrationAddsIdempotencyColumns: a database created by an earlier
// milestone has the idempotency table WITHOUT result_body/http_status/
// content_type. Opening it adds exactly those three columns, and a re-open is a
// no-op (no duplicate-column error).
func TestMigrationAddsIdempotencyColumns(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/old.db"

	// Lay down a pre-T3 idempotency table by hand.
	old, err := sqlOpenRaw(path)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	mustExec(t, old, `CREATE TABLE idempotency(request_id TEXT PRIMARY KEY, state TEXT,
	  result_ref TEXT, created_at INTEGER)`)
	_ = old.Close()

	// Open with current code -> migrateIdempotency must ALTER in the 3 columns.
	st, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("open (migrate): %v", err)
	}
	for _, col := range []string{"result_body", "http_status", "content_type"} {
		has, err := st.columnExists(ctx, "idempotency", col)
		if err != nil {
			t.Fatalf("columnExists %s: %v", col, err)
		}
		if !has {
			t.Fatalf("migration did not add idempotency.%s", col)
		}
	}

	// Round-trip a claim + done through the new columns.
	now := time.Now()
	res, err := st.ClaimIdempotency(ctx, "k1", now, time.Minute)
	if err != nil || res.Outcome != IdemClaimed {
		t.Fatalf("claim: outcome=%v err=%v", res.Outcome, err)
	}
	if err := st.MarkIdempotencyDone(ctx, "k1", []byte(`{"ok":true}`), 200, "application/json"); err != nil {
		t.Fatalf("mark done: %v", err)
	}
	replay, err := st.ClaimIdempotency(ctx, "k1", now, time.Minute)
	if err != nil {
		t.Fatalf("re-claim: %v", err)
	}
	if replay.Outcome != IdemReplay || string(replay.Body) != `{"ok":true}` || replay.HTTPStatus != 200 || replay.ContentType != "application/json" {
		t.Fatalf("replay wrong: %+v", replay)
	}
	_ = st.Close()

	// Re-open: migration must be a no-op (columns already exist).
	st2, err := Open(ctx, path)
	if err != nil {
		t.Fatalf("re-open: %v", err)
	}
	defer st2.Close()
	if has, _ := st2.columnExists(ctx, "idempotency", "result_body"); !has {
		t.Fatal("result_body vanished after re-open")
	}
}

// TestClaimIdempotencyStates exercises the claim state machine directly:
// running blocks a second claim; a stale running row is reclaimable; a done row
// replays; release frees a running row.
func TestClaimIdempotencyStates(t *testing.T) {
	ctx := context.Background()
	st, err := Open(ctx, t.TempDir()+"/i.db")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()

	now := time.Now()
	if r, _ := st.ClaimIdempotency(ctx, "f", now, time.Minute); r.Outcome != IdemClaimed {
		t.Fatalf("first claim = %v, want claimed", r.Outcome)
	}
	if r, _ := st.ClaimIdempotency(ctx, "f", now, time.Minute); r.Outcome != IdemRunning {
		t.Fatalf("second claim = %v, want running", r.Outcome)
	}
	// Release returns it to claimable.
	if err := st.ReleaseIdempotency(ctx, "f"); err != nil {
		t.Fatalf("release: %v", err)
	}
	if r, _ := st.ClaimIdempotency(ctx, "f", now, time.Minute); r.Outcome != IdemClaimed {
		t.Fatalf("after release = %v, want claimed", r.Outcome)
	}
	// Stale running row is reclaimable.
	if _, err := st.ClaimIdempotency(ctx, "g", now.Add(-2*time.Minute), time.Minute); err != nil {
		t.Fatalf("seed stale: %v", err)
	}
	if r, _ := st.ClaimIdempotency(ctx, "g", now, time.Minute); r.Outcome != IdemClaimed {
		t.Fatalf("stale reclaim = %v, want claimed", r.Outcome)
	}
}
