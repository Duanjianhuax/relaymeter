// Package proxy is the data plane: it authenticates the API key, resolves the
// model alias, calls the upstream adapter, meters usage/cost, and records the
// request. Streaming is added in M2.
package proxy

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/metering"
	"github.com/Duanjianhuax/relaymeter/internal/provider"
	"github.com/Duanjianhuax/relaymeter/internal/quota"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// maxBody caps the client request body (LLM prompts are sizable but bounded).
const maxBody = 8 << 20 // 8 MiB

// previewLimit is the number of bytes kept in trace previews.
const previewLimit = 200

// Handler serves the OpenAI-compatible data plane.
type Handler struct {
	Store    *store.Store
	Router   *router.Router
	Sealer   Sealer
	Quota    *quota.Limiter // RPM + daily budget; nil disables enforcement (tests)
	Breakers *Breakers      // per-provider circuit breakers; nil disables (tests)
	Log      *slog.Logger
	Now      func() time.Time      // injectable for tests; defaults to time.Now
	Sleep    func(d time.Duration) // injectable backoff; defaults to time.Sleep
}

// now returns the current time via the injected clock or time.Now.
func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
}

// sleep blocks for d via the injected sleeper or time.Sleep, so tests can
// record the backoff schedule without waiting.
func (h *Handler) sleep(d time.Duration) {
	if h.Sleep != nil {
		h.Sleep(d)
		return
	}
	time.Sleep(d)
}

// Sealer unseals a stored provider key.
type Sealer interface {
	Open(blob []byte) ([]byte, error)
}

// Routes registers the data-plane endpoints on mux.
func (h *Handler) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", h.handleHealth)
	mux.HandleFunc("GET /v1/models", h.handleModels)
	mux.HandleFunc("POST /v1/chat/completions", h.handleChat)
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := h.Store.Ping(r.Context()); err != nil {
		writeErr(w, http.StatusServiceUnavailable, "unavailable", "database unreachable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (h *Handler) handleModels(w http.ResponseWriter, r *http.Request) {
	aliases, err := h.Router.Aliases(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "internal_error", "failed to list models")
		return
	}
	type model struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		OwnedBy string `json:"owned_by"`
	}
	data := make([]model, 0, len(aliases))
	for _, a := range aliases {
		data = append(data, model{ID: a, Object: "model", OwnedBy: "relaymeter"})
	}
	writeJSON(w, http.StatusOK, map[string]any{"object": "list", "data": data})
}

// chatBody is the subset of the request we read for routing/metering.
type chatBody struct {
	Model  string          `json:"model"`
	Stream bool            `json:"stream"`
	Tools  json.RawMessage `json:"tools"`
}

func (h *Handler) handleChat(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	reqID := newID()

	key, ok := h.auth(w, r)
	if !ok {
		return
	}

	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
	if err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", "cannot read body")
		return
	}
	var body chatBody
	if err := json.Unmarshal(raw, &body); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_request", "body is not valid JSON")
		return
	}
	if body.Model == "" {
		writeErr(w, http.StatusBadRequest, "invalid_request", "missing model")
		return
	}

	// Resolve before the quota gate: parameter validation must not consume the
	// key's RPM budget.
	cands, err := h.Router.Resolve(r.Context(), body.Model)
	if errors.Is(err, router.ErrUnknownModel) {
		h.record(key, reqID, body.Model, store.RequestRow{
			HTTPStatus: http.StatusNotFound, Status: "error", ErrorCode: "unknown_model",
			Stream: body.Stream, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
		})
		writeErr(w, http.StatusNotFound, "unknown_model", "model alias not found")
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "internal_error", "routing failed")
		return
	}

	// Tool calling is served only by upstreams that pass tools through verbatim.
	// A non-empty tools array filters the candidate list so a mixed alias can
	// never fail over onto a target that would silently drop the tool arguments.
	// If no candidate survives, the request is a client error and must not reach
	// any upstream.
	if hasTools(body.Tools) {
		supported := make([]router.Candidate, 0, len(cands))
		for _, c := range cands {
			if supportsTools(c.Provider.Type) {
				supported = append(supported, c)
			}
		}
		if len(supported) == 0 {
			h.record(key, reqID, body.Model, store.RequestRow{
				HTTPStatus: http.StatusBadRequest, Status: "error", ErrorCode: "unsupported_parameter",
				Stream: body.Stream, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
			})
			writeToolUnsupported(w, cands)
			return
		}
		cands = supported
	}

	// Circuit-breaker filter: drop candidates whose provider is currently open
	// (or whose only half-open probe slot is taken). Done before the quota gate
	// so a fully-broken alias doesn't consume RPM. If nothing survives, the
	// request is a 503 without touching any upstream.
	if h.Breakers != nil {
		live := make([]router.Candidate, 0, len(cands))
		open := make([]router.Candidate, 0, len(cands))
		for _, c := range cands {
			if h.Breakers.Available(c.Provider.ID) {
				live = append(live, c)
			} else {
				open = append(open, c)
			}
		}
		if len(live) == 0 {
			h.record(key, reqID, body.Model, store.RequestRow{
				HTTPStatus: http.StatusServiceUnavailable, Status: "error", ErrorCode: "circuit_open",
				Stream: body.Stream, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
			})
			writeCircuitOpen(w, open)
			return
		}
		cands = live
	}

	// Quota gate: RPM + daily budget per key. Reject before touching upstream.
	if h.Quota != nil {
		if err := h.Quota.Allow(r.Context(), key); err != nil {
			code := "rate_limited"
			if qe, ok := err.(*quota.Error); ok && qe.Code == quota.CodeQuotaExceeded {
				code = "quota_exceeded"
			}
			h.record(key, reqID, body.Model, store.RequestRow{
				HTTPStatus: http.StatusTooManyRequests, Status: "error", ErrorCode: code,
				Stream: body.Stream, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
			})
			writeErr(w, http.StatusTooManyRequests, code, "quota exceeded")
			return
		}
	}

	if body.Stream {
		h.handleStream(w, r, key, reqID, body.Model, raw, cands, start)
		return
	}

	res, cand, events, err := h.completeWithFailover(r, body.Model, raw, cands)
	if err != nil {
		h.writeCompleteError(w, key, reqID, body.Model, cand, events, err, start)
		return
	}

	cost := metering.Compute(raw, res.Body, res.Usage, metering.FromModel(cand.Model))
	h.record(key, reqID, body.Model, store.RequestRow{
		ProviderID:       cand.Provider.ID,
		UpstreamModel:    cand.Target.UpstreamModel,
		HTTPStatus:       http.StatusOK,
		Status:           "ok",
		Stream:           body.Stream,
		PromptTokens:     cost.PromptTokens,
		CompletionTokens: cost.CompletionTokens,
		Estimated:        cost.Estimated,
		CostUSD:          cost.USD,
		TotalMs:          elapsedMs(start, h.now()),
		RetryCount:       len(events),
		RetryEvents:      events,
		CreatedAt:        start,
	})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(res.Body)
}

// hasTools reports whether the request carries a non-empty tools array. An
// absent field or an empty array (many SDKs default to []) means "no tools".
func hasTools(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var arr []json.RawMessage
	if err := json.Unmarshal(raw, &arr); err != nil {
		return false // unexpected shape: don't reject on a guess
	}
	return len(arr) > 0
}

// supportsTools reports whether a provider type can accept tool calling.
//
// This is a denylist, not an allowlist: only the adapters known to drop tool
// arguments are excluded. An unknown or empty type is passed through so the
// upstream rejects it itself — a falsely rejected legal request is far harder
// to diagnose than a clear upstream error, and legacy/empty types appear in the
// migration window between provider schema versions.
func supportsTools(providerType string) bool {
	return providerType != "anthropic" && providerType != "dashscope"
}

// writeToolUnsupported writes the 400 for a tool-calling request that no
// candidate upstream can serve. It names the offending provider types so the
// client can understand why.
func writeToolUnsupported(w http.ResponseWriter, cands []router.Candidate) {
	seen := map[string]bool{}
	var types []string
	for _, c := range cands {
		if !seen[c.Provider.Type] {
			seen[c.Provider.Type] = true
			types = append(types, c.Provider.Type)
		}
	}
	msg := fmt.Sprintf("tool calling is not supported for provider type %q; this alias accepts text-only requests", strings.Join(types, ", "))
	writeJSON(w, http.StatusBadRequest, map[string]any{
		"error": map[string]any{
			"message": msg, "type": "invalid_request_error", "code": "unsupported_parameter", "param": "tools",
		},
	})
}

// writeCircuitOpen writes the 503 returned when every candidate's breaker is
// open, naming the providers that were skipped.
func writeCircuitOpen(w http.ResponseWriter, open []router.Candidate) {
	seen := map[string]bool{}
	var ids []string
	for _, c := range open {
		if !seen[c.Provider.ID] {
			seen[c.Provider.ID] = true
			ids = append(ids, c.Provider.ID)
		}
	}
	msg := fmt.Sprintf("all candidate providers are circuit-open (skipped: %s); retry later", strings.Join(ids, ", "))
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{
		"error": map[string]any{"message": msg, "type": "relaymeter_error", "code": "circuit_open"},
	})
}

// completeWithFailover runs the non-stream request through the retry/failover
// loop and returns the successful result (or the last error). Retry events are
// one per retry, so retry_count == len(events).
func (h *Handler) completeWithFailover(r *http.Request, alias string, raw []byte, cands []router.Candidate) (*provider.CompleteResult, router.Candidate, []store.RetryEvent, error) {
	var res *provider.CompleteResult
	cand, events, err := h.runWithRetry(r.Context(), cands, func(ctx context.Context, c router.Candidate) error {
		apiKey, e := h.Sealer.Open(c.Provider.APIKeyEnc)
		if e != nil {
			h.Log.Error("unseal provider key failed", "provider", c.Provider.ID, "err", e)
			return e
		}
		client := provider.NewClient(c.Provider.Type, c.Provider.BaseURL, string(apiKey))
		out, e := client.Complete(ctx, provider.ChatRequest{
			Model:       alias,
			UpstreamMod: c.Target.UpstreamModel,
			Raw:         raw,
		})
		if e == nil {
			res = out
		}
		return e
	})
	return res, cand, events, err
}

// writeCompleteError records and writes the terminal failure of a non-stream
// request that exhausted its retry budget. The status mapping follows the last
// error: 429 → 429 (client should back off), 4xx → its code, 5xx → 502, timeout
// → 504.
func (h *Handler) writeCompleteError(w http.ResponseWriter, key store.APIKey, reqID, alias string, cand router.Candidate, events []store.RetryEvent, err error, start time.Time) {
	// A circuit-open rejection is reported to the client as 503. Two cases share
	// the wire response but differ in attribution: one where an upstream was
	// already touched (mid-request open -> 'failed'), and one where nothing was
	// reached (all skipped -> 'error', cost 0).
	if errors.Is(err, errCircuitOpen) || errors.Is(err, errCircuitOpenMid) {
		status := "error"
		if errors.Is(err, errCircuitOpenMid) {
			status = "failed"
		}
		h.record(key, reqID, alias, store.RequestRow{
			ProviderID: cand.Provider.ID, UpstreamModel: cand.Target.UpstreamModel,
			HTTPStatus: http.StatusServiceUnavailable, Status: status, ErrorCode: "circuit_open",
			RetryCount: len(events), RetryEvents: events,
			TotalMs: elapsedMs(start, h.now()), CreatedAt: start,
		})
		writeCircuitOpen(w, []router.Candidate{cand})
		return
	}
	status, code := statusForErr(err)
	var ue *provider.UpstreamError
	if errors.As(err, &ue) && ue.Kind == provider.ErrUpstream4xx {
		// A client-side 4xx from the upstream is passed through verbatim.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(ue.Status)
		_, _ = w.Write(nonEmptyJSON(ue.Body))
	}
	h.record(key, reqID, alias, store.RequestRow{
		ProviderID: cand.Provider.ID, UpstreamModel: cand.Target.UpstreamModel,
		HTTPStatus: status, Status: "failed", ErrorCode: code,
		RetryCount: len(events), RetryEvents: events,
		TotalMs: elapsedMs(start, h.now()), CreatedAt: start,
	})
	if !(errors.As(err, &ue) && ue.Kind == provider.ErrUpstream4xx) {
		writeErr(w, status, code, "upstream request failed")
	}
}

// statusForErr maps a terminal upstream error to the client HTTP status + code.
// A 429 stays 429 so the client backs off rather than thinking the gateway is
// down; an upstream 4xx keeps its own status; 5xx/timeout map to 502/504.
func statusForErr(err error) (int, string) {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		switch ue.Kind {
		case provider.ErrTimeout:
			return http.StatusGatewayTimeout, "upstream_timeout"
		case provider.ErrRateLimited:
			return http.StatusTooManyRequests, "rate_limited"
		case provider.ErrUpstream4xx:
			return ue.Status, "upstream_4xx"
		}
	}
	return http.StatusBadGateway, "upstream_error"
}

// auth extracts and validates the bearer key. On failure it writes a 401 and
// returns ok=false.
func (h *Handler) auth(w http.ResponseWriter, r *http.Request) (store.APIKey, bool) {
	tok := bearer(r)
	if tok == "" {
		writeErr(w, http.StatusUnauthorized, "invalid_api_key", "missing bearer token")
		return store.APIKey{}, false
	}
	sum := sha256.Sum256([]byte(tok))
	k, err := h.Store.GetKeyByHash(r.Context(), hex.EncodeToString(sum[:]))
	if errors.Is(err, store.ErrNotFound) || (err == nil && !k.Enabled) {
		writeErr(w, http.StatusUnauthorized, "invalid_api_key", "invalid or disabled key")
		return store.APIKey{}, false
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "internal_error", "auth lookup failed")
		return store.APIKey{}, false
	}
	return k, true
}

func (h *Handler) record(key store.APIKey, reqID, alias string, row store.RequestRow) {
	row.ID = reqID
	row.KeyID = key.ID
	row.Tenant = key.Tenant
	row.Alias = alias
	if err := h.Store.InsertRequest(context.Background(), row); err != nil {
		h.Log.Error("insert request failed", "req", reqID, "err", err)
	}
	// Charge metered cost against the daily budget (ok/failed/incomplete alike).
	if h.Quota != nil && row.CostUSD > 0 {
		h.Quota.Charge(key.ID, row.CostUSD)
	}
}

func (h *Handler) recordErr(key store.APIKey, reqID, alias string, cand router.Candidate, events []store.RetryEvent, httpStatus int, status, code string, start time.Time) {
	h.record(key, reqID, alias, store.RequestRow{
		ProviderID:    cand.Provider.ID,
		UpstreamModel: cand.Target.UpstreamModel,
		HTTPStatus:    httpStatus,
		Status:        status,
		Stream:        true,
		ErrorCode:     code,
		RetryCount:    len(events),
		RetryEvents:   events,
		TotalMs:       elapsedMs(start, h.now()),
		CreatedAt:     start,
	})
}

// writeUpstreamError writes an error response for a failure that occurred
// before any stream bytes were sent.
func writeUpstreamError(w http.ResponseWriter, err error) {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) && ue.Kind == provider.ErrUpstream4xx {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(ue.Status)
		_, _ = w.Write(nonEmptyJSON(ue.Body))
		return
	}
	status, code := http.StatusBadGateway, "upstream_error"
	if errors.As(err, &ue) && ue.Kind == provider.ErrTimeout {
		status, code = http.StatusGatewayTimeout, "upstream_timeout"
	}
	writeErr(w, status, code, "upstream request failed")
}

func bearer(r *http.Request) string {
	h := r.Header.Get("Authorization")
	if len(h) > 7 && strings.EqualFold(h[:7], "bearer ") {
		return strings.TrimSpace(h[7:])
	}
	return ""
}

func elapsedMs(start, end time.Time) int {
	ms := end.Sub(start).Milliseconds()
	if ms < 0 {
		return 0
	}
	return int(ms)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{"message": msg, "type": "relaymeter_error", "code": code},
	})
}

func nonEmptyJSON(b []byte) []byte {
	if len(b) == 0 {
		return []byte(`{"error":{"message":"upstream error","type":"upstream_error","code":"upstream_error"}}`)
	}
	return b
}

// newID returns a 128-bit random hex id (32 chars) for request correlation.
func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
