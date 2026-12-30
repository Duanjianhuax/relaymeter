package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/cryptoutil"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// setupMultiWithTypes is setupMulti but lets each provider carry a distinct
// provider.Type (openai / anthropic / dashscope), which the tool-calling gate
// branches on.
func setupMultiWithTypes(t *testing.T, targets []store.ModelTarget, types map[string]string, upstreams map[string]http.Handler) (*Handler, string) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, t.TempDir()+"/mt.db")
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
		typ := types[id]
		if typ == "" {
			typ = "openai"
		}
		if err := st.UpsertProvider(ctx, store.Provider{
			ID: id, Name: id, Type: typ, BaseURL: srv.URL,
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
	h := &Handler{Store: st, Router: router.New(st), Sealer: sealer, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Sleep: func(time.Duration) {}}
	return h, plainKey
}

// toolBody is a request carrying a non-empty tools array.
const toolBody = `{"model":"chat-fast","messages":[{"role":"user","content":"weather?"}],"tools":[{"type":"function","function":{"name":"get_weather"}}]}`

// countHits wraps a handler to count invocations atomically.
func countHits(n *int64, h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(n, 1)
		h.ServeHTTP(w, r)
	})
}

// TestToolsRejectedOnAnthropicUpstream: an anthropic-only alias with a non-empty
// tools array must 400 unsupported_parameter and never hit the upstream.
func TestToolsRejectedOnAnthropicUpstream(t *testing.T) {
	var hits int64
	up := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[]}`)
	})
	h, key := setupMultiWithTypes(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "anth", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]string{"anth": "anthropic"},
		map[string]http.Handler{"anth": countHits(&hits, up)})

	rec := doChat(h, key, toolBody)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "unsupported_parameter") {
		t.Fatalf("missing unsupported_parameter: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"param":"tools"`) {
		t.Fatalf("missing param=tools: %s", rec.Body.String())
	}
	if hits != 0 {
		t.Fatalf("upstream must not be called, hits=%d (paid an upstream call to reject)", hits)
	}

	// A rejected request is recorded, unmetered.
	rows, err := h.Store.ListRequests(context.Background(), 1)
	if err != nil || len(rows) == 0 {
		t.Fatalf("list: %v", err)
	}
	row := rows[0]
	if row.Status != "error" || row.HTTPStatus != 400 || row.ErrorCode != "unsupported_parameter" || row.CostUSD != 0 {
		t.Fatalf("bad recorded row: %+v", row)
	}
}

// TestToolsAllowedOnOpenAIUpstream: an openai-type alias forwards tools intact.
func TestToolsAllowedOnOpenAIUpstream(t *testing.T) {
	var gotTools atomic.Bool
	up := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m struct {
			Tools []json.RawMessage `json:"tools"`
		}
		_ = json.Unmarshal(b, &m)
		if len(m.Tools) > 0 {
			gotTools.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	})
	h, key := setupMultiWithTypes(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "open", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]string{"open": "openai"},
		map[string]http.Handler{"open": up})

	rec := doChat(h, key, toolBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s, want 200", rec.Code, rec.Body.String())
	}
	if !gotTools.Load() {
		t.Fatal("openai upstream did not receive the tools field")
	}
}

// TestEmptyToolsArrayForwarded: "tools": [] is not tool calling; forward it.
func TestEmptyToolsArrayForwarded(t *testing.T) {
	var hits int64
	up := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	})
	h, key := setupMultiWithTypes(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "anth", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]string{"anth": "anthropic"},
		map[string]http.Handler{"anth": countHits(&hits, up)})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}],"tools":[]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s, empty tools should be forwarded", rec.Code, rec.Body.String())
	}
	if hits != 1 {
		t.Fatalf("upstream hits=%d, want 1", hits)
	}
}

// TestToolsNoFailoverOntoAnthropic: a mixed alias (openai primary + anthropic
// standby) must never fail over onto the anthropic target for a tools request;
// the primary 500 surfaces as a 502 and the standby is never tried.
func TestToolsNoFailoverOntoAnthropic(t *testing.T) {
	var primaryHits, standbyHits int64
	primary := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	})
	standby := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"choices":[]}`)
	})
	h, key := setupMultiWithTypes(t,
		[]store.ModelTarget{
			{Alias: "chat-fast", ProviderID: "open", UpstreamModel: "m", Weight: 1, Enabled: true},
			{Alias: "chat-fast", ProviderID: "anth", UpstreamModel: "m", Weight: 0, Enabled: true},
		},
		map[string]string{"open": "openai", "anth": "anthropic"},
		map[string]http.Handler{"open": countHits(&primaryHits, primary), "anth": countHits(&standbyHits, standby)})

	rec := doChat(h, key, toolBody)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status=%d, want 502 (primary 500, standby filtered out)", rec.Code)
	}
	// Only the openai primary survives the tools filter; with no second
	// candidate it is retried within budget → 3 attempts total.
	if primaryHits != 3 {
		t.Fatalf("primary hits=%d, want 3 (retried in place, no standby)", primaryHits)
	}
	if standbyHits != 0 {
		t.Fatalf("standby (anthropic) must NOT be tried for tools, hits=%d", standbyHits)
	}
	// Terminal upstream failure after exhausting candidates is "failed" (the
	// upstream was reached and burned), not the gateway-side "error".
	rows, err := h.Store.ListRequests(context.Background(), 1)
	if err != nil || len(rows) == 0 {
		t.Fatalf("list: %v", err)
	}
	if rows[0].Status != "failed" {
		t.Fatalf("upstream exhaustion should record status=failed, got %q", rows[0].Status)
	}
}

// TestToolsStreamRejectedOnAnthropic: stream:true + non-empty tools must also
// 400 with zero upstream hits — proving the gate sits before the stream branch
// (a post-stream gate would send a 200 SSE header then a 400 body).
func TestToolsStreamRejectedOnAnthropic(t *testing.T) {
	var hits int64
	up := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: {\"choices\":[]}\n\n")
	})
	h, key := setupMultiWithTypes(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "anth", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]string{"anth": "anthropic"},
		map[string]http.Handler{"anth": countHits(&hits, up)})

	rec := doChat(h, key, `{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d body=%s, want 400", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "unsupported_parameter") {
		t.Fatalf("missing unsupported_parameter: %s", rec.Body.String())
	}
	if hits != 0 {
		t.Fatalf("streaming tools must not hit upstream, hits=%d", hits)
	}
}

// TestToolsEmptyProviderTypeForwarded: an unknown/empty provider type is
// passed through (denylist semantics), so a legal tools request is not
// falsely rejected during a schema migration window.
func TestToolsEmptyProviderTypeForwarded(t *testing.T) {
	var hits int64
	up := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`)
	})
	h, key := setupMultiWithTypes(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "legacy", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]string{"legacy": ""}, // empty type
		map[string]http.Handler{"legacy": countHits(&hits, up)})

	rec := doChat(h, key, toolBody)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s, empty provider type should forward", rec.Code, rec.Body.String())
	}
	if hits != 1 {
		t.Fatalf("upstream hits=%d, want 1", hits)
	}
}
