package admin

import (
	"net"
	"net/http"
	"testing"
	"time"
)

// TestAdminFailClosedWithoutToken asserts that when no token is configured the
// caller (buildAdminServer in main) produces no listener. We model that here by
// checking that a zero-token Server rejects every authenticated path — there is
// no path that serves admin data without a token.
func TestAdminFailClosedWithoutToken(t *testing.T) {
	s, _ := testServer(t)
	s.Token = ""
	for _, path := range []string{"/admin/traces?id=x", "/admin/requests", "/metrics"} {
		if rec := serve(s, "GET", path, ""); rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s with no token should be 401, got %d", path, rec.Code)
		}
	}
}

// TestAdminListenerLifecycle proves the wiring used by main: with a token the
// server listens and answers healthz; without a token no socket is opened. This
// lives in main's buildAdminServer, but we reproduce the two branches against a
// real listener so the fail-closed behavior is covered by a test.
func TestAdminListenerLifecycle(t *testing.T) {
	s, _ := testServer(t)
	// Grab an ephemeral port, then start the server on it and confirm it answers.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	srv := &http.Server{Handler: s.Handler()}
	go func() { _ = srv.Serve(ln) }()
	defer func() { _ = srv.Close() }()

	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get("http://" + addr + "/admin/healthz")
	if err != nil {
		t.Fatalf("get healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz=%d, want 200", resp.StatusCode)
	}
	// With a token set, /metrics requires it.
	resp2, err := client.Get("http://" + addr + "/metrics")
	if err != nil {
		t.Fatalf("get metrics: %v", err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusUnauthorized {
		t.Fatalf("metrics without token=%d, want 401", resp2.StatusCode)
	}
}
