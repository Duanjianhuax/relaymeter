package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/cryptoutil"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// setupMulti builds a handler where alias "chat-fast" has the given targets,
// each bound to its own fake upstream server.
func setupMulti(t *testing.T, targets []store.ModelTarget, upstreams map[string]http.Handler) (*Handler, string) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, t.TempDir()+"/m.db")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	sealer, err := cryptoutil.NewSealer([]byte(aesKey))
	if err != nil {
		t.Fatalf("sealer: %v", err)
	}
	for id, h := range upstreams {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		sealed, _ := sealer.Seal([]byte("up-key"))
		if err := st.UpsertProvider(ctx, store.Provider{
			ID: id, Name: id, Type: "openai", BaseURL: srv.URL,
			APIKeyEnc: sealed, Weight: 1, Enabled: true, CreatedAt: time.Now(),
		}); err != nil {
			t.Fatalf("provider %s: %v", id, err)
		}
	}
	if err := st.UpsertModel(ctx, store.Model{Alias: "chat-fast", InputPrice: 1, OutputPrice: 1, Enabled: true}); err != nil {
		t.Fatalf("model: %v", err)
	}
	for _, tg := range targets {
		if err := st.UpsertModelTarget(ctx, tg); err != nil {
			t.Fatalf("target: %v", err)
		}
	}
	const plainKey = "sk-test-key"
	sum := sha256.Sum256([]byte(plainKey))
	_ = st.UpsertKey(ctx, store.APIKey{
		ID: "k1", KeyHash: hex.EncodeToString(sum[:]), Tenant: "t",
		RPMLimit: 1000, DailyBudgetUSD: 5, Enabled: true, CreatedAt: time.Now(),
	})
	h := &Handler{Store: st, Router: router.New(st), Sealer: sealer, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	return h, plainKey
}

// TestFailoverOnPrimary5xx: primary returns 500, standby (weight 0) serves OK.
func TestFailoverOnPrimary5xx(t *testing.T) {
	var primaryHits, standbyHits int
	primary := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits++
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	})
	standby := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		standbyHits++
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	})
	h, key := setupMulti(t,
		[]store.ModelTarget{
			{Alias: "chat-fast", ProviderID: "primary", UpstreamModel: "m", Weight: 1, Enabled: true},
			{Alias: "chat-fast", ProviderID: "standby", UpstreamModel: "m", Weight: 0, Enabled: true},
		},
		map[string]http.Handler{"primary": primary, "standby": standby})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if primaryHits != 1 {
		t.Fatalf("primary hits=%d, want 1", primaryHits)
	}
	if standbyHits != 1 {
		t.Fatalf("standby hits=%d, want 1 (failover should have fired)", standbyHits)
	}

	rows, err := h.Store.ListRequests(context.Background(), 1)
	if err != nil || len(rows) == 0 {
		t.Fatalf("list: %v", err)
	}
	row := rows[0]
	if row.Status != "ok" || row.ProviderID != "standby" {
		t.Fatalf("final provider should be standby with ok: %+v", row)
	}
	if row.RetryCount != 1 {
		t.Fatalf("retry_count=%d, want 1 (one failed hop)", row.RetryCount)
	}
	if len(row.RetryEvents) < 2 {
		t.Fatalf("want ≥2 retry events (primary failed, standby succeed), got %+v", row.RetryEvents)
	}
	if row.RetryEvents[0].Outcome != "failed" || row.RetryEvents[0].Provider != "primary" {
		t.Fatalf("first event should be primary failure: %+v", row.RetryEvents[0])
	}
	if row.RetryEvents[len(row.RetryEvents)-1].Outcome != "succeed" {
		t.Fatalf("last event should be succeed: %+v", row.RetryEvents)
	}
}

// TestNoFailoverOn4xx: a 400 must pass through verbatim, never fail over.
func TestNoFailoverOn4xx(t *testing.T) {
	var primaryHits, standbyHits int
	primary := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits++
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"message":"bad request"}}`)
	})
	standby := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		standbyHits++
		_, _ = io.WriteString(w, `{"choices":[]}`)
	})
	h, key := setupMulti(t,
		[]store.ModelTarget{
			{Alias: "chat-fast", ProviderID: "primary", UpstreamModel: "m", Weight: 1, Enabled: true},
			{Alias: "chat-fast", ProviderID: "standby", UpstreamModel: "m", Weight: 0, Enabled: true},
		},
		map[string]http.Handler{"primary": primary, "standby": standby})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d, want 400 passthrough", rec.Code)
	}
	if standbyHits != 0 {
		t.Fatalf("standby must NOT be tried on 4xx, hits=%d", standbyHits)
	}
	if primaryHits != 1 {
		t.Fatalf("primary hits=%d, want 1", primaryHits)
	}
}
