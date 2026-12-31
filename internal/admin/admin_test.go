package admin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/metrics"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

func testServer(t *testing.T) (*Server, *store.Store) {
	t.Helper()
	st, err := store.Open(context.Background(), t.TempDir()+"/a.db")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return &Server{Store: st, Metrics: metrics.New(), Token: "secret", Version: "test"}, st
}

func serve(s *Server, method, path, token string) *httptest.ResponseRecorder {
	mux := s.Handler()
	req := httptest.NewRequest(method, path, nil)
	if token != "" {
		req.Header.Set("X-Admin-Token", token)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestAdminAuthRequired(t *testing.T) {
	s, _ := testServer(t)
	if rec := serve(s, "GET", "/admin/requests", ""); rec.Code != http.StatusUnauthorized {
		t.Fatalf("no token: %d, want 401", rec.Code)
	}
	if rec := serve(s, "GET", "/admin/requests", "wrong"); rec.Code != http.StatusUnauthorized {
		t.Fatalf("wrong token: %d, want 401", rec.Code)
	}
	if rec := serve(s, "GET", "/admin/requests", "secret"); rec.Code != http.StatusOK {
		t.Fatalf("right token: %d, want 200", rec.Code)
	}
	// healthz needs no token.
	if rec := serve(s, "GET", "/admin/healthz", ""); rec.Code != http.StatusOK {
		t.Fatalf("healthz should be open: %d", rec.Code)
	}
}

func TestAdminTracesNotFound(t *testing.T) {
	s, _ := testServer(t)
	if rec := serve(s, "GET", "/admin/traces?id=nope", "secret"); rec.Code != http.StatusNotFound {
		t.Fatalf("missing trace: %d, want 404", rec.Code)
	}
}

func TestAdminTracesReturnsRow(t *testing.T) {
	s, st := testServer(t)
	ctx := context.Background()
	if err := st.InsertTrace(ctx, store.TraceRow{
		RequestID: "r1", RequestPreview: "req", RequestSHA256: "abc",
		ResponsePreview: "resp", ResponseSHA256: "def", Events: `[{"ts_ms":0,"type":"done","provider":"p","detail":"ok"}]`,
	}); err != nil {
		t.Fatalf("insert trace: %v", err)
	}
	rec := serve(s, "GET", "/admin/traces?id=r1", "secret")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	for _, want := range []string{`"request_id":"r1"`, `"request_preview":"req"`, `"events"`} {
		if !strings.Contains(rec.Body.String(), want) {
			t.Fatalf("trace body missing %s: %s", want, rec.Body.String())
		}
	}
}

func TestAdminRequestsLimitClamped(t *testing.T) {
	s, st := testServer(t)
	// Seed 205 rows; limit=500 must clamp to 200.
	for i := 0; i < 205; i++ {
		if err := st.InsertRequest(context.Background(), store.RequestRow{
			ID: "r" + itoa(i), Status: "ok", HTTPStatus: 200, CreatedAt: time.Now(),
		}); err != nil {
			t.Fatalf("insert req: %v", err)
		}
	}
	rec := serve(s, "GET", "/admin/requests?limit=500", "secret")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	// Count occurrences of "id": as a cheap length check.
	n := strings.Count(rec.Body.String(), `"id":"`)
	if n != 200 {
		t.Fatalf("limit should clamp to 200, got %d rows", n)
	}
}

func TestMetricsEndpointContentType(t *testing.T) {
	s, _ := testServer(t)
	rec := serve(s, "GET", "/metrics", "secret")
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/plain") || !strings.Contains(ct, "version=0.0.4") {
		t.Fatalf("content-type wrong: %q", ct)
	}
}

// itoa avoids importing strconv in a test file that only needs a tiny integer
// string.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}
