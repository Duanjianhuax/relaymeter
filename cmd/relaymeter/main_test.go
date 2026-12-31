package main

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/Duanjianhuax/relaymeter/internal/config"
	"github.com/Duanjianhuax/relaymeter/internal/metrics"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// TestBuildAdminServerFailClosed: with no token configured, no listener is
// built (nil server + a WARN); with a token, a server is returned.
func TestBuildAdminServerFailClosed(t *testing.T) {
	st, err := store.Open(context.Background(), t.TempDir()+"/m.db")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer st.Close()
	reg := metrics.New()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	off := &config.Config{AdminAddr: "127.0.0.1:0", AdminToken: ""}
	if srv := buildAdminServer(off, st, reg, log); srv != nil {
		t.Fatal("no token must yield no admin server (fail-closed)")
	}
	on := &config.Config{AdminAddr: "127.0.0.1:0", AdminToken: "secret"}
	if srv := buildAdminServer(on, st, reg, log); srv == nil {
		t.Fatal("with token must yield an admin server")
	}
}
