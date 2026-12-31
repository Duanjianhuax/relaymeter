// Package admin serves the read-only admin API and /metrics on a private
// listener, separate from the data plane so alias/provider labels never leak
// through the client-facing port. It is fail-closed: without RELAYMETER_ADMIN_TOKEN
// the listener is never started.
package admin

import (
	"crypto/subtle"
	"encoding/json"
	"net/http"
	"strconv"

	"github.com/Duanjianhuax/relaymeter/internal/metrics"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// maxListLimit caps /admin/requests.
const maxListLimit = 200

// Server holds the admin dependencies. Token gates all endpoints except
// /admin/healthz.
type Server struct {
	Store   *store.Store
	Metrics *metrics.Registry
	Token   string
	Version string
}

// Handler builds the admin mux. /admin/healthz is unauthenticated; everything
// else requires the X-Admin-Token header.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /admin/healthz", s.healthz)
	mux.Handle("GET /admin/traces", s.auth(http.HandlerFunc(s.traces)))
	mux.Handle("GET /admin/requests", s.auth(http.HandlerFunc(s.requests)))
	mux.Handle("GET /metrics", s.auth(http.HandlerFunc(s.metrics)))
	// The console HTML is served without a token so the page can render and ask
	// for one; every /admin/* call it makes still carries X-Admin-Token.
	mux.Handle("GET /ui/", uiHandler())
	return mux
}

func (s *Server) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "version": s.Version})
}

// auth rejects any request whose X-Admin-Token doesn't match in constant time.
// A missing/empty configured token is treated as "no access" (though the caller
// never starts the server in that case).
func (s *Server) auth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("X-Admin-Token")
		if s.Token == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.Token)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]any{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) traces(w http.ResponseWriter, r *http.Request) {
	id := r.URL.Query().Get("id")
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "missing id"})
		return
	}
	t, err := s.Store.GetTrace(r.Context(), id)
	if err == store.ErrNotFound {
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "not_found"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal_error"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"request_id":       t.RequestID,
		"request_preview":  t.RequestPreview,
		"request_sha256":   t.RequestSHA256,
		"response_preview": t.ResponsePreview,
		"response_sha256":  t.ResponseSHA256,
		"events":           json.RawMessage(eventsOrEmpty(t.Events)),
	})
}

// eventsOrEmpty returns t.Events if it is valid JSON, else an empty array, so
// the admin API never emits a malformed events field.
func eventsOrEmpty(events string) string {
	if events == "" || !json.Valid([]byte(events)) {
		return "[]"
	}
	return events
}

func (s *Server) requests(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			limit = n
		}
	}
	if limit <= 0 {
		limit = 50
	}
	if limit > maxListLimit {
		limit = maxListLimit
	}
	rows, err := s.Store.ListRequestsFiltered(r.Context(), limit,
		r.URL.Query().Get("status"), r.URL.Query().Get("alias"))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal_error"})
		return
	}
	out := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		out = append(out, requestJSON(row))
	}
	writeJSON(w, http.StatusOK, map[string]any{"requests": out})
}

// requestJSON mirrors the requests table columns (snake_case, DB names) so M4
// renders directly without a mapping layer.
func requestJSON(row store.RequestRow) map[string]any {
	return map[string]any{
		"id":                row.ID,
		"key_id":            row.KeyID,
		"tenant":            row.Tenant,
		"alias":             row.Alias,
		"provider_id":       row.ProviderID,
		"upstream_model":    row.UpstreamModel,
		"status":            row.Status,
		"http_status":       row.HTTPStatus,
		"stream":            row.Stream,
		"prompt_tokens":     row.PromptTokens,
		"completion_tokens": row.CompletionTokens,
		"estimated":         row.Estimated,
		"cost_usd":          row.CostUSD,
		"ttfb_ms":           row.TTFBMs,
		"total_ms":          row.TotalMs,
		"retry_count":       row.RetryCount,
		"error_code":        row.ErrorCode,
		"created_at":        row.CreatedAt.Unix(),
	}
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if s.Metrics == nil {
		_, _ = w.Write([]byte{})
		return
	}
	_, _ = w.Write([]byte(s.Metrics.Render()))
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
