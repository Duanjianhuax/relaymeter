package config

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config holds all runtime configuration. Scalars come from env (with sane
// defaults); the optional bootstrap file seeds providers/models/keys on first
// start so the data plane is usable without an admin UI (added in a later
// milestone).
type Config struct {
	ListenAddr string // RELAYMETER_LISTEN_ADDR, default :8080
	AdminAddr  string // RELAYMETER_ADMIN_ADDR, default 127.0.0.1:9090 (unused until M3)
	AdminToken string // RELAYMETER_ADMIN_TOKEN (unused until M3)
	DBPath     string // RELAYMETER_DB_PATH, default ./relaymeter.db
	LogLevel   string // RELAYMETER_LOG_LEVEL, default info
	EncKey     []byte // decoded AES-GCM key (16/24/32 bytes) from RELAYMETER_ENC_KEY

	Bootstrap Bootstrap // parsed from RELAYMETER_BOOTSTRAP yaml file, optional
}

// Bootstrap is the optional seed file. It is applied idempotently at startup:
// existing rows (by natural key) are left untouched.
type Bootstrap struct {
	Providers []ProviderSeed `yaml:"providers"`
	// Models declares alias prices. An alias's provider bindings live in
	// Targets (M2b); a Model may appear without Targets and still route if a
	// legacy single-target model row exists.
	Models  []ModelSeed  `yaml:"models"`
	Targets []TargetSeed `yaml:"targets"`
	Keys    []KeySeed    `yaml:"keys"`
}

type ProviderSeed struct {
	ID      string `yaml:"id"`
	Name    string `yaml:"name"`
	Type    string `yaml:"type"` // openai | anthropic | dashscope
	BaseURL string `yaml:"base_url"`
	APIKey  string `yaml:"api_key"`
	Weight  int    `yaml:"weight"`
	Enabled *bool  `yaml:"enabled"`
}

// ModelSeed now carries only the alias price. Provider bindings move to
// TargetSeed so one alias can be served by several weighted providers.
type ModelSeed struct {
	Alias       string  `yaml:"alias"`
	InputPrice  float64 `yaml:"input_price"`
	OutputPrice float64 `yaml:"output_price"`
	Enabled     *bool   `yaml:"enabled"`
}

// TargetSeed binds an alias to a provider + upstream model with a weight.
// weight > 0 = normal traffic (SWRR); weight == 0 = standby (failover only).
type TargetSeed struct {
	Alias         string `yaml:"alias"`
	ProviderID    string `yaml:"provider_id"`
	UpstreamModel string `yaml:"upstream_model"`
	Weight        int    `yaml:"weight"`
	Enabled       *bool  `yaml:"enabled"`
}

type KeySeed struct {
	Name           string  `yaml:"name"`
	Tenant         string  `yaml:"tenant"`
	Key            string  `yaml:"key"` // plaintext; hashed before store
	RPMLimit       int     `yaml:"rpm_limit"`
	DailyBudgetUSD float64 `yaml:"daily_budget_usd"`
}

// Load reads env + optional bootstrap file, validates required fields, and
// returns a ready Config or a descriptive error naming the missing env var.
func Load() (*Config, error) {
	c := &Config{
		ListenAddr: env("RELAYMETER_LISTEN_ADDR", ":8080"),
		AdminAddr:  env("RELAYMETER_ADMIN_ADDR", "127.0.0.1:9090"),
		AdminToken: os.Getenv("RELAYMETER_ADMIN_TOKEN"),
		DBPath:     env("RELAYMETER_DB_PATH", "./relaymeter.db"),
		LogLevel:   env("RELAYMETER_LOG_LEVEL", "info"),
	}

	rawKey := os.Getenv("RELAYMETER_ENC_KEY")
	if rawKey == "" {
		return nil, fmt.Errorf("missing required env RELAYMETER_ENC_KEY (32-byte key; raw, base64 or hex)")
	}
	key, err := decodeKey(rawKey)
	if err != nil {
		return nil, fmt.Errorf("invalid RELAYMETER_ENC_KEY: %w", err)
	}
	c.EncKey = key

	if path := os.Getenv("RELAYMETER_BOOTSTRAP"); path != "" {
		b, err := loadBootstrap(path, c.EncKey)
		if err != nil {
			return nil, fmt.Errorf("loading bootstrap %q: %w", path, err)
		}
		c.Bootstrap = b
	}
	return c, nil
}

func loadBootstrap(path string, _ []byte) (Bootstrap, error) {
	var b Bootstrap
	raw, err := os.ReadFile(path)
	if err != nil {
		return b, err
	}
	if err := yaml.Unmarshal(raw, &b); err != nil {
		return b, fmt.Errorf("yaml: %w", err)
	}
	return b, nil
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// decodeKey accepts a raw 32-byte string, or a base64/hex encoding of a
// 16/24/32-byte AES key.
func decodeKey(s string) ([]byte, error) {
	if len(s) == 16 || len(s) == 24 || len(s) == 32 {
		return []byte(s), nil
	}
	if b, err := hex.DecodeString(strings.TrimSpace(s)); err == nil {
		if isAESKeyLen(len(b)) {
			return b, nil
		}
	}
	if b, err := base64.StdEncoding.DecodeString(s); err == nil {
		if isAESKeyLen(len(b)) {
			return b, nil
		}
	}
	if b, err := base64.RawURLEncoding.DecodeString(s); err == nil {
		if isAESKeyLen(len(b)) {
			return b, nil
		}
	}
	return nil, fmt.Errorf("must decode to 16, 24 or 32 bytes (got %d raw chars)", len(s))
}

func isAESKeyLen(n int) bool { return n == 16 || n == 24 || n == 32 }
