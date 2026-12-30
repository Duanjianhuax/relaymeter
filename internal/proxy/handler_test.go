package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/cryptoutil"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

const aesKey = "0123456789abcdef0123456789abcdef" // 32 bytes

// newFakeUpstream returns a server that echoes a fixed completion with usage.
func newFakeUpstream(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer up-key" {
			t.Errorf("upstream got wrong auth: %q", r.Header.Get("Authorization"))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
}

// setup wires a store, sealer, provider(model), and api key against upstream base URL.
func setup(t *testing.T, upstreamURL string) (*Handler, string) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, t.TempDir()+"/t.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	sealer, err := cryptoutil.NewSealer([]byte(aesKey))
	if err != nil {
		t.Fatalf("sealer: %v", err)
	}
	sealed, _ := sealer.Seal([]byte("up-key"))
	now := time.Now()
	if err := st.UpsertProvider(ctx, store.Provider{
		ID: "p1", Name: "fake", Type: "openai", BaseURL: upstreamURL,
		APIKeyEnc: sealed, Weight: 1, Enabled: true, CreatedAt: now,
	}); err != nil {
		t.Fatalf("provider: %v", err)
	}
	if err := st.UpsertModel(ctx, store.Model{
		Alias: "chat-fast", InputPrice: 1.0, OutputPrice: 2.0, Enabled: true,
	}); err != nil {
		t.Fatalf("model: %v", err)
	}
	if err := st.UpsertModelTarget(ctx, store.ModelTarget{
		Alias: "chat-fast", ProviderID: "p1", UpstreamModel: "up-model", Weight: 1, Enabled: true,
	}); err != nil {
		t.Fatalf("model target: %v", err)
	}
	const plainKey = "sk-test-key"
	sum := sha256.Sum256([]byte(plainKey))
	if err := st.UpsertKey(ctx, store.APIKey{
		ID: "k1", KeyHash: hex.EncodeToString(sum[:]), Name: "t", Tenant: "demo",
		RPMLimit: 60, DailyBudgetUSD: 5, Enabled: true, CreatedAt: now,
	}); err != nil {
		t.Fatalf("key: %v", err)
	}

	h := &Handler{Store: st, Router: router.New(st), Sealer: sealer, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), Sleep: func(time.Duration) {}}
	return h, plainKey
}

func doChat(h *Handler, key, body string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	h.Routes(mux)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestChatSuccessMetersAndPersists(t *testing.T) {
	const upstreamBody = `{"choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":10,"completion_tokens":20}}`
	up := newFakeUpstream(t, http.StatusOK, upstreamBody)
	defer up.Close()
	h, key := setup(t, up.URL)

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hello"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Body.String(); got != upstreamBody {
		t.Fatalf("body passthrough mismatch:\n got=%s\nwant=%s", got, upstreamBody)
	}

	// cost = 10/1e6*1.0 + 20/1e6*2.0 = 0.00005
	usage, err := h.Store.Usage(context.Background(), time.Now().Add(-time.Hour), time.Now().Add(time.Hour), "alias")
	if err != nil {
		t.Fatalf("usage: %v", err)
	}
	if len(usage) != 1 {
		t.Fatalf("want 1 usage bucket, got %d", len(usage))
	}
	b := usage[0]
	if b.Requests != 1 || b.PromptTokens != 10 || b.CompletionTokens != 20 {
		t.Fatalf("unexpected usage: %+v", b)
	}
	if diff := b.CostUSD - 0.00005; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("cost = %v, want 0.00005", b.CostUSD)
	}
}

func TestChatInvalidKey(t *testing.T) {
	up := newFakeUpstream(t, http.StatusOK, `{}`)
	defer up.Close()
	h, _ := setup(t, up.URL)

	rec := doChat(h, "sk-wrong", `{"model":"chat-fast","messages":[]}`)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "invalid_api_key") {
		t.Fatalf("missing error code: %s", rec.Body.String())
	}
}

func TestChatUnknownModel(t *testing.T) {
	up := newFakeUpstream(t, http.StatusOK, `{}`)
	defer up.Close()
	h, key := setup(t, up.URL)

	rec := doChat(h, key, `{"model":"nope","messages":[]}`)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "unknown_model") {
		t.Fatalf("missing error code: %s", rec.Body.String())
	}
}

func TestChatUpstream4xxPassthrough(t *testing.T) {
	up := newFakeUpstream(t, http.StatusBadRequest, `{"error":{"message":"bad","type":"invalid_request_error"}}`)
	defer up.Close()
	h, key := setup(t, up.URL)

	rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 passthrough", rec.Code)
	}
}

func TestChatUpstream5xx(t *testing.T) {
	up := newFakeUpstream(t, http.StatusInternalServerError, `{"error":"boom"}`)
	defer up.Close()
	h, key := setup(t, up.URL)

	rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}
