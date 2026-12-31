// Command relaymeter is a single-binary, observable LLM gateway.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/admin"
	"github.com/Duanjianhuax/relaymeter/internal/config"
	"github.com/Duanjianhuax/relaymeter/internal/cryptoutil"
	"github.com/Duanjianhuax/relaymeter/internal/metrics"
	"github.com/Duanjianhuax/relaymeter/internal/proxy"
	"github.com/Duanjianhuax/relaymeter/internal/quota"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
	"github.com/Duanjianhuax/relaymeter/internal/store/bootstrap"
)

var version = "dev"

func main() {
	var (
		showVersion = flag.Bool("version", false, "print version and exit")
	)
	flag.Usage = func() {
		fmt.Fprintf(flag.CommandLine.Output(), `relaymeter %s — single-binary observable LLM gateway

Usage:
  relaymeter [flags]

Flags:
`, version)
		flag.PrintDefaults()
		fmt.Fprint(flag.CommandLine.Output(), `
Configuration is via environment variables:
  RELAYMETER_LISTEN_ADDR   listen address for the data plane (default :8080)
  RELAYMETER_ADMIN_ADDR    admin API address (default 127.0.0.1:9090)
  RELAYMETER_DB_PATH       SQLite database path (default ./relaymeter.db)
  RELAYMETER_ENC_KEY       required; AES key for sealing provider keys (raw/base64/hex)
  RELAYMETER_BOOTSTRAP     optional YAML file seeding providers/models/keys
  RELAYMETER_LOG_LEVEL     debug|info|warn|error (default info)
`)
	}
	flag.Parse()

	if *showVersion {
		fmt.Println("relaymeter", version)
		return
	}

	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log := newLogger(cfg.LogLevel)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	st, err := store.Open(ctx, cfg.DBPath)
	if err != nil {
		return err
	}
	defer st.Close()

	sealer, err := cryptoutil.NewSealer(cfg.EncKey)
	if err != nil {
		return err
	}

	if len(cfg.Bootstrap.Providers) > 0 || len(cfg.Bootstrap.Models) > 0 || len(cfg.Bootstrap.Keys) > 0 {
		if err := bootstrap.Apply(ctx, st, sealer, cfg.Bootstrap, log); err != nil {
			return fmt.Errorf("bootstrap: %w", err)
		}
		log.Info("bootstrap applied",
			"providers", len(cfg.Bootstrap.Providers),
			"models", len(cfg.Bootstrap.Models))
	}

	rt := router.New(st)
	limiter := quota.New(st, nil)
	breakers := proxy.NewBreakers(nil)
	reg := metrics.New()
	h := &proxy.Handler{Store: st, Router: rt, Sealer: sealer, Quota: limiter, Breakers: breakers, Metrics: reg, Log: log}

	mux := http.NewServeMux()
	h.Routes(mux)

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	// Admin listener: fail-closed. Without RELAYMETER_ADMIN_TOKEN it never starts.
	errCh := make(chan error, 2)
	adminSrv := buildAdminServer(cfg, st, reg, log)
	if adminSrv != nil {
		go func() {
			log.Info("admin listening", "addr", cfg.AdminAddr)
			if err := adminSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	go func() {
		log.Info("data plane listening", "addr", cfg.ListenAddr, "version", version)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case err := <-errCh:
		return err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if adminSrv != nil {
		_ = adminSrv.Shutdown(shutdownCtx)
	}
	return srv.Shutdown(shutdownCtx)
}

// buildAdminServer constructs the admin listener, or returns nil (with a WARN)
// when RELAYMETER_ADMIN_TOKEN is unset — the admin/metrics surface is
// fail-closed and never listens without a token.
func buildAdminServer(cfg *config.Config, st *store.Store, reg *metrics.Registry, log *slog.Logger) *http.Server {
	if cfg.AdminToken == "" {
		log.Warn("admin disabled: RELAYMETER_ADMIN_TOKEN unset")
		return nil
	}
	as := &admin.Server{Store: st, Metrics: reg, Token: cfg.AdminToken, Version: version}
	return &http.Server{
		Addr:              cfg.AdminAddr,
		Handler:           as.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch level {
	case "debug":
		lvl = slog.LevelDebug
	case "warn":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
