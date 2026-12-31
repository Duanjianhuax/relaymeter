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
	"github.com/Duanjianhuax/relaymeter/internal/metrics"
	"github.com/Duanjianhuax/relaymeter/internal/provider"
	"github.com/Duanjianhuax/relaymeter/internal/quota"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
	"github.com/Duanjianhuax/relaymeter/internal/trace"
)

// maxBody caps the client request body (LLM prompts are sizable but bounded).
const maxBody = 8 << 20 // 8 MiB

// previewLimit is the number of bytes kept in trace previews.
const previewLimit = 200

// idempotency tunables (T3). A non-stream response larger than idemMaxBody is
// not made replayable (it would bloat the table); a running claim older than
// idemStaleAfter is presumed crashed and may be reclaimed.
const (
	idemMaxBody    = 64 << 10
	idemStaleAfter = 60 * time.Second
)

// Handler serves the OpenAI-compatible data plane.
type Handler struct {
	Store    *store.Store
	Router   *router.Router
	Sealer   Sealer
	Quota    *quota.Limiter    // RPM + daily budget; nil disables enforcement (tests)
	Breakers *Breakers         // per-provider circuit breakers; nil disables (tests)
	Metrics  *metrics.Registry // T5 metrics; nil disables recording (tests)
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
	tb := trace.New(start, h.now)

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
		tb.Append("error", "", "unknown_model 404")
		h.emit(key, reqID, body.Model, store.RequestRow{
			HTTPStatus: http.StatusNotFound, Status: "error", ErrorCode: "unknown_model",
			Stream: body.Stream, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
		}, tb, raw, nil)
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
			tb.Append("error", "", "unsupported_parameter 400")
			h.emit(key, reqID, body.Model, store.RequestRow{
				HTTPStatus: http.StatusBadRequest, Status: "error", ErrorCode: "unsupported_parameter",
				Stream: body.Stream, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
			}, tb, raw, nil)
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
			tb.Append("circuit_open", "", "all candidates open")
			h.emit(key, reqID, body.Model, store.RequestRow{
				HTTPStatus: http.StatusServiceUnavailable, Status: "error", ErrorCode: "circuit_open",
				Stream: body.Stream, CreatedAt: start, TotalMs: elapsedMs(start, h.now()),
			}, tb, raw, nil)
			writeCircuitOpen(w, open)
			return
		}
		cands = live
	}

	// Idempotency: a non-stream request carrying X-Request-Id executes at most
	// once. The claim is taken BEFORE the quota gate — a replay or a 409 is not a
	// real request and must not consume RPM or be blocked by the daily budget.
	// A streaming request never participates (SSE cannot be replayed).
	idemKey := ""
	if !body.Stream {
		idemKey = r.Header.Get("X-Request-Id")
	}
	var idemDone bool
	if idemKey != "" {
		claim, err := h.Store.ClaimIdempotency(r.Context(), idemKey, h.now(), idemStaleAfter)
		if err != nil {
			h.Log.Error("idempotency claim failed", "req", reqID, "idem", idemKey, "err", err)
			writeErr(w, http.StatusInternalServerError, "internal_error", "idempotency lookup failed")
			return
		}
		switch claim.Outcome {
		case store.IdemRunning:
			writeIdemError(w, http.StatusConflict, "request_in_progress", "a request with this X-Request-Id is still in progress")
			return
		case store.IdemReplay:
			// A replay is not a real request: no trace row, no requests_total.
			// It only bumps the replay counter.
			if h.Metrics != nil {
				h.Metrics.IncReplay()
			}
			w.Header().Set("Content-Type", orJSON(claim.ContentType))
			w.Header().Set("X-Idempotent-Replay", "true")
			w.WriteHeader(claim.HTTPStatus)
			_, _ = w.Write(claim.Body)
			return
		case store.IdemClaimed:
			defer func() {
				if !idemDone {
					_ = h.Store.ReleaseIdempotency(context.Background(), idemKey)
				}
			}()
		}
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
		h.handleStream(w, r, key, reqID, body.Model, raw, cands, start, tb)
		return
	}

	res, cand, events, err := h.completeWithFailover(r, body.Model, raw, cands, tb)
	if err != nil {
		// A failure is a deterministic result too: store it so the same
		// X-Request-Id replays the same status/body instead of re-hitting upstream.
		// Client cancel is not a result — release and let a retry re-execute.
		if idemKey != "" && !idemDone && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			errBody, status := errorResponseFor(err)
			h.finishIdem(reqID, idemKey, errBody, status, "application/json", &idemDone)
		}
		h.writeCompleteError(w, key, reqID, body.Model, cand, events, err, start, tb, raw)
		return
	}

	cost := metering.Compute(raw, res.Body, res.Usage, metering.FromModel(cand.Model))
	tokensDetail := fmt.Sprintf("ok tokens=%d", cost.PromptTokens+cost.CompletionTokens)
	if cost.Estimated {
		tokensDetail += " estimated"
	}
	tb.Append("done", cand.Provider.ID, tokensDetail)
	h.emit(key, reqID, body.Model, store.RequestRow{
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
	}, tb, raw, res.Body)

	if h.Metrics != nil {
		h.Metrics.IncRequest(cand.Provider.ID, body.Model, "ok")
		h.Metrics.AddTokens(cand.Provider.ID, "prompt", cost.PromptTokens)
		h.Metrics.AddTokens(cand.Provider.ID, "completion", cost.CompletionTokens)
		h.Metrics.AddCost(cand.Provider.ID, body.Model, cost.USD)
	}

	w.Header().Set("Content-Type", "application/json")
	// Responses over the idempotency cap are served but not stored; flag it so
	// the client knows a resend will re-execute.
	if idemKey != "" {
		if len(res.Body) <= idemMaxBody {
			h.finishIdem(reqID, idemKey, res.Body, http.StatusOK, "application/json", &idemDone)
		} else {
			w.Header().Set("X-Idempotency", "skipped")
		}
	}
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
	writeJSON(w, http.StatusServiceUnavailable, circuitOpenEnvelope(open))
}

// circuitOpenEnvelope builds the 503 body for a circuit-open rejection, shared
// by the writer and the trace body so both stay byte-identical.
func circuitOpenEnvelope(open []router.Candidate) map[string]any {
	seen := map[string]bool{}
	var ids []string
	for _, c := range open {
		if !seen[c.Provider.ID] {
			seen[c.Provider.ID] = true
			ids = append(ids, c.Provider.ID)
		}
	}
	msg := fmt.Sprintf("all candidate providers are circuit-open (skipped: %s); retry later", strings.Join(ids, ", "))
	return map[string]any{
		"error": map[string]any{"message": msg, "type": "relaymeter_error", "code": "circuit_open"},
	}
}

// circuitOpenBody marshals a circuit-open envelope for the stored trace body.
func circuitOpenBody(cand router.Candidate) []byte {
	b, _ := json.Marshal(circuitOpenEnvelope([]router.Candidate{cand}))
	return append(b, '\n')
}

// completeWithFailover runs the non-stream request through the retry/failover
// loop and returns the successful result (or the last error). Retry events are
// one per retry, so retry_count == len(events).
func (h *Handler) completeWithFailover(r *http.Request, alias string, raw []byte, cands []router.Candidate, tb *trace.Builder) (*provider.CompleteResult, router.Candidate, []store.RetryEvent, error) {
	var res *provider.CompleteResult
	cand, events, err := h.runWithRetry(r.Context(), cands, tb, func(ctx context.Context, c router.Candidate) error {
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
func (h *Handler) writeCompleteError(w http.ResponseWriter, key store.APIKey, reqID, alias string, cand router.Candidate, events []store.RetryEvent, err error, start time.Time, tb *trace.Builder, reqBody []byte) {
	// A circuit-open rejection is reported to the client as 503. Two cases share
	// the wire response but differ in attribution: one where an upstream was
	// already touched (mid-request open -> 'failed'), and one where nothing was
	// reached (all skipped -> 'error', cost 0).
	if errors.Is(err, errCircuitOpen) || errors.Is(err, errCircuitOpenMid) {
		row := store.RequestRow{
			HTTPStatus: http.StatusServiceUnavailable, Status: "error", ErrorCode: "circuit_open",
			RetryCount: len(events), RetryEvents: events,
			TotalMs: elapsedMs(start, h.now()), CreatedAt: start,
		}
		if errors.Is(err, errCircuitOpenMid) {
			// An attempt was made on this candidate before it opened: mark failed and
			// attribute the row to it so usage stats reflect the touched provider.
			row.Status = "failed"
			row.ProviderID = cand.Provider.ID
			row.UpstreamModel = cand.Target.UpstreamModel
		}
		// errCircuitOpen (all skipped): leave provider_id empty so a provider that
		// was never contacted is not counted in per-provider usage dashboards.
		tb.Append("circuit_open", row.ProviderID, "opened mid-request")
		tb.Append("error", row.ProviderID, "circuit_open 503")
		h.emit(key, reqID, alias, row, tb, reqBody, circuitOpenBody(cand))
		if h.Metrics != nil {
			h.Metrics.IncRequest(row.ProviderID, alias, row.Status)
		}
		writeCircuitOpen(w, []router.Candidate{cand})
		return
	}

	status, code := statusForErr(err)
	var respBody []byte
	var ue *provider.UpstreamError
	if errors.As(err, &ue) && ue.Kind == provider.ErrUpstream4xx {
		// A client-side 4xx from the upstream is passed through verbatim.
		respBody = nonEmptyJSON(ue.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(ue.Status)
		_, _ = w.Write(respBody)
	} else {
		respBody = jsonErrBody(status, code, "upstream request failed")
	}
	tb.Append("error", cand.Provider.ID, fmt.Sprintf("%s %d", code, status))
	h.emit(key, reqID, alias, store.RequestRow{
		ProviderID: cand.Provider.ID, UpstreamModel: cand.Target.UpstreamModel,
		HTTPStatus: status, Status: "failed", ErrorCode: code,
		RetryCount: len(events), RetryEvents: events,
		TotalMs: elapsedMs(start, h.now()), CreatedAt: start,
	}, tb, reqBody, respBody)
	if h.Metrics != nil {
		h.Metrics.IncRequest(cand.Provider.ID, alias, "failed")
	}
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

// errorResponseFor renders the body + status a failed non-stream request would
// send, so it can be stored for idempotent replay of the same failure. It
// mirrors writeCompleteError's mapping: a passthrough upstream 4xx keeps its own
// status and body; everything else becomes a relaymeter_error envelope.
func errorResponseFor(err error) ([]byte, int) {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) && ue.Kind == provider.ErrUpstream4xx {
		return nonEmptyJSON(ue.Body), ue.Status
	}
	status, code := statusForErr(err)
	return jsonErrBody(status, code, "upstream request failed"), status
}

// jsonErrBody marshals the canonical OpenAI-style error envelope with the same
// trailing newline writeJSON (json.Encoder) emits, so a stored failure body is
// byte-identical to the live response.
func jsonErrBody(_ int, code, msg string) []byte {
	b, _ := json.Marshal(map[string]any{
		"error": map[string]any{"message": msg, "type": "relaymeter_error", "code": code},
	})
	return append(b, '\n')
}

// finishIdem stores a completed response so a later same-X-Request-Id request
// replays it. On a store error it logs and leaves the row running — the defer
// in handleChat releases it so the next attempt re-executes rather than being
// stuck behind a claim that was never completed.
func (h *Handler) finishIdem(reqID, idemKey string, body []byte, status int, contentType string, done *bool) {
	if err := h.Store.MarkIdempotencyDone(context.Background(), idemKey, body, status, contentType); err != nil {
		h.Log.Error("mark idempotency done failed", "req", reqID, "idem", idemKey, "err", err)
		return
	}
	*done = true
}

// orJSON returns ct, or application/json when ct is empty/unset.
func orJSON(ct string) string {
	if ct == "" {
		return "application/json"
	}
	return ct
}

// writeIdemError writes a non-replayable idempotency rejection (a 409 for an
// in-progress request). It is not recorded as a requests row: it is not a real
// upstream call and must not appear in usage/billing.
func writeIdemError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{"message": msg, "type": "relaymeter_error", "code": code},
	})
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

// emitErr records a streaming-pre-open failure (no body yet) as a requests row
// plus a trace, and updates metrics. tb may be nil.
func (h *Handler) emitErr(key store.APIKey, reqID, alias string, cand router.Candidate, events []store.RetryEvent, httpStatus int, status, code string, start time.Time, tb *trace.Builder, reqBody, respBody []byte) {
	h.emit(key, reqID, alias, store.RequestRow{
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
	}, tb, reqBody, respBody)
	if h.Metrics != nil {
		h.Metrics.IncRequest(cand.Provider.ID, alias, status)
	}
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
