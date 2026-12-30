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
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/metering"
	"github.com/Duanjianhuax/relaymeter/internal/provider"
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
	Model  string `json:"model"`
	Stream bool   `json:"stream"`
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
	if body.Stream {
		cands, err := h.Router.Resolve(r.Context(), body.Model)
		if errors.Is(err, router.ErrUnknownModel) {
			h.record(key, reqID, body.Model, store.RequestRow{
				HTTPStatus: http.StatusNotFound, Status: "error", ErrorCode: "unknown_model",
				Stream: true, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
			})
			writeErr(w, http.StatusNotFound, "unknown_model", "model alias not found")
			return
		}
		if err != nil {
			writeErr(w, http.StatusInternalServerError, "internal_error", "routing failed")
			return
		}
		h.handleStream(w, r, key, reqID, body.Model, raw, cands[0], start)
		return
	}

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
	cand := cands[0]

	apiKey, err := h.Sealer.Open(cand.Provider.APIKeyEnc)
	if err != nil {
		h.Log.Error("unseal provider key failed", "provider", cand.Provider.ID, "err", err)
		writeErr(w, http.StatusInternalServerError, "internal_error", "provider key error")
		return
	}
	client := provider.NewOpenAICompat(cand.Provider.BaseURL, string(apiKey))

	res, err := client.Complete(r.Context(), provider.ChatRequest{
		Model:       body.Model,
		UpstreamMod: cand.Model.UpstreamModel,
		Raw:         raw,
	})
	if err != nil {
		var ue *provider.UpstreamError
		status, code := http.StatusBadGateway, "upstream_error"
		if errors.As(err, &ue) {
			switch ue.Kind {
			case provider.ErrTimeout:
				status, code = http.StatusGatewayTimeout, "upstream_timeout"
			case provider.ErrUpstream4xx:
				// Pass 4xx through verbatim (not retryable).
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(ue.Status)
				_, _ = w.Write(nonEmptyJSON(ue.Body))
				h.recordErr(key, reqID, body.Model, cand, ue.Status, "upstream_4xx", false, start)
				return
			}
		}
		h.Log.Warn("upstream failed", "provider", cand.Provider.ID, "err", err)
		h.recordErr(key, reqID, body.Model, cand, status, code, false, start)
		writeErr(w, status, code, "upstream request failed")
		return
	}

	cost := metering.Compute(raw, res.Body, res.Usage, metering.FromModel(cand.Model))
	totalMs := elapsedMs(start, h.now())
	h.record(key, reqID, body.Model, store.RequestRow{
		ProviderID:       cand.Provider.ID,
		UpstreamModel:    cand.Model.UpstreamModel,
		HTTPStatus:       http.StatusOK,
		Status:           "ok",
		Stream:           body.Stream,
		PromptTokens:     cost.PromptTokens,
		CompletionTokens: cost.CompletionTokens,
		Estimated:        cost.Estimated,
		CostUSD:          cost.USD,
		TotalMs:          totalMs,
		CreatedAt:        start,
	})

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(res.Body)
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
}

func (h *Handler) recordErr(key store.APIKey, reqID, alias string, cand router.Candidate, httpStatus int, code string, isStream bool, start time.Time) {
	h.record(key, reqID, alias, store.RequestRow{
		ProviderID:    cand.Provider.ID,
		UpstreamModel: cand.Model.UpstreamModel,
		HTTPStatus:    httpStatus,
		Status:        "error",
		Stream:        isStream,
		ErrorCode:     code,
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
