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
	Store  *store.Store
	Router *router.Router
	Sealer Sealer
	Quota  *quota.Limiter // RPM + daily budget; nil disables enforcement (tests)
	Log    *slog.Logger
	Now    func() time.Time // injectable for tests; defaults to time.Now
}

// Sealer unseals a stored provider key.
type Sealer interface {
	Open(blob []byte) ([]byte, error)
}

func (h *Handler) now() time.Time {
	if h.Now != nil {
		return h.Now()
	}
	return time.Now()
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
		RetryCount:       failedHops(events),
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

// completeWithFailover tries candidates in order, moving to the next only on a
// retryable error, up to maxFailoverAttempts total tries. It returns the last
// attempted candidate and the recorded hop events (failures + the final
// outcome) so the caller can meter and trace.
func (h *Handler) completeWithFailover(r *http.Request, alias string, raw []byte, cands []router.Candidate) (*provider.CompleteResult, router.Candidate, []store.RetryEvent, error) {
	events := make([]store.RetryEvent, 0, len(cands))
	attempts := 0
	var lastCand router.Candidate
	var lastErr error

	for i, cand := range cands {
		if attempts >= maxFailoverAttempts {
			break
		}
		attempts++
		lastCand = cand
		attemptStart := h.now()

		apiKey, err := h.Sealer.Open(cand.Provider.APIKeyEnc)
		if err != nil {
			h.Log.Error("unseal provider key failed", "provider", cand.Provider.ID, "err", err)
			lastErr = err
			break
		}
		client := provider.NewClient(cand.Provider.Type, cand.Provider.BaseURL, string(apiKey))
		res, err := client.Complete(r.Context(), provider.ChatRequest{
			Model:       alias,
			UpstreamMod: cand.Target.UpstreamModel,
			Raw:         raw,
		})
		if err == nil {
			if attempts > 1 {
				events = append(events, store.RetryEvent{
					Attempt: attempts, Provider: cand.Provider.ID,
					ElapsedMs: elapsedMs(attemptStart, h.now()), Outcome: "succeed",
				})
			}
			return res, cand, events, nil
		}
		lastErr = err
		events = append(events, store.RetryEvent{
			Attempt: attempts, Provider: cand.Provider.ID,
			Error: errKindName(err), ElapsedMs: elapsedMs(attemptStart, h.now()), Outcome: "failed",
		})
		h.Log.Warn("upstream attempt failed", "provider", cand.Provider.ID, "kind", errKindName(err))
		if !retryable(err) || i == len(cands)-1 {
			break
		}
	}
	return nil, lastCand, events, lastErr
}

// writeCompleteError records and writes the terminal failure of a non-stream
// request that exhausted its candidates.
func (h *Handler) writeCompleteError(w http.ResponseWriter, key store.APIKey, reqID, alias string, cand router.Candidate, events []store.RetryEvent, err error, start time.Time) {
	var ue *provider.UpstreamError
	status, code := http.StatusBadGateway, "upstream_error"
	if errors.As(err, &ue) {
		switch ue.Kind {
		case provider.ErrTimeout:
			status, code = http.StatusGatewayTimeout, "upstream_timeout"
		case provider.ErrUpstream4xx:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(ue.Status)
			_, _ = w.Write(nonEmptyJSON(ue.Body))
			h.record(key, reqID, alias, store.RequestRow{
				ProviderID: cand.Provider.ID, UpstreamModel: cand.Target.UpstreamModel,
				HTTPStatus: ue.Status, Status: "failed", ErrorCode: "upstream_4xx",
				RetryCount: failedHops(events), RetryEvents: events,
				TotalMs: elapsedMs(start, h.now()), CreatedAt: start,
			})
			return
		}
	}
	h.record(key, reqID, alias, store.RequestRow{
		ProviderID: cand.Provider.ID, UpstreamModel: cand.Target.UpstreamModel,
		HTTPStatus: status, Status: "failed", ErrorCode: code,
		RetryCount: failedHops(events), RetryEvents: events,
		TotalMs: elapsedMs(start, h.now()), CreatedAt: start,
	})
	writeErr(w, status, code, "upstream request failed")
}

// failedHops counts failed attempt events (retry_count semantics).
func failedHops(events []store.RetryEvent) int {
	n := 0
	for _, e := range events {
		if e.Outcome == "failed" {
			n++
		}
	}
	return n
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

func (h *Handler) recordErr(key store.APIKey, reqID, alias string, cand router.Candidate, events []store.RetryEvent, httpStatus int, code string, start time.Time) {
	h.record(key, reqID, alias, store.RequestRow{
		ProviderID:    cand.Provider.ID,
		UpstreamModel: cand.Target.UpstreamModel,
		HTTPStatus:    httpStatus,
		Status:        "failed",
		Stream:        true,
		ErrorCode:     code,
		RetryCount:    failedHops(events),
		RetryEvents:   events,
		TotalMs:       elapsedMs(start, h.now()),
		CreatedAt:     start,
	})
}

// httpStatusFor maps an adapter error to the gateway's HTTP status.
func httpStatusFor(err error) int {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		switch ue.Kind {
		case provider.ErrTimeout:
			return http.StatusGatewayTimeout
		case provider.ErrUpstream4xx:
			return ue.Status
		}
	}
	return http.StatusBadGateway
}

// errCodeFor maps an adapter error to a gateway error code.
func errCodeFor(err error) string {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		switch ue.Kind {
		case provider.ErrTimeout:
			return "upstream_timeout"
		case provider.ErrUpstream4xx:
			return "upstream_4xx"
		}
	}
	return "upstream_error"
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
