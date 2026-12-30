package store

import (
	"time"
)

// Provider is a stored upstream channel. APIKeyEnc holds the AES-GCM sealed
// key; plaintext is never persisted or returned by the admin API.
type Provider struct {
	ID        string
	Name      string
	Type      string // openai | anthropic | dashscope
	BaseURL   string
	APIKeyEnc []byte
	Weight    int
	Enabled   bool
	CreatedAt time.Time
}

// Model maps a client-facing alias to its per-1M-token USD prices. Which
// providers serve an alias is stored separately in ModelTarget (an alias may
// have several weighted targets in M2b).
type Model struct {
	Alias       string
	InputPrice  float64 // USD / 1M tokens
	OutputPrice float64 // USD / 1M tokens
	Enabled     bool
}

// ModelTarget binds an alias to a provider + upstream model with a weight.
// weight > 0 → normal traffic (smooth weighted round-robin); weight == 0 →
// standby: not used for normal traffic, only taken over on primary failure.
type ModelTarget struct {
	Alias         string
	ProviderID    string
	UpstreamModel string
	Weight        int
	Enabled       bool
}

// APIKey is a gateway-issued credential. KeyHash is sha256(plaintext).
type APIKey struct {
	ID             string
	KeyHash        string
	Name           string
	Tenant         string
	RPMLimit       int
	DailyBudgetUSD float64
	Enabled        bool
	CreatedAt      time.Time
}

// RequestRow is one metered request, written after the upstream call returns.
//
// Status has exactly four values:
//
//	ok          completed normally; upstream reached; cost actual
//	failed      upstream reached and failed / retries exhausted; cost actual
//	incomplete  client disconnected mid-stream; upstream reached; cost actual
//	error       gateway-side rejection (auth / unknown alias / bad parameter /
//	            rate limited / over budget); upstream NOT reached; cost 0
type RequestRow struct {
	ID               string
	KeyID            string
	Tenant           string
	Alias            string
	ProviderID       string
	UpstreamModel    string
	Status           string
	HTTPStatus       int
	Stream           bool
	PromptTokens     int
	CompletionTokens int
	Estimated        bool
	CostUSD          float64
	TTFBMs           int
	TotalMs          int
	RetryCount       int
	ErrorCode        string
	// RetryEvents records only the failed attempts of this request — one event
	// per retry (so N attempts → N-1 events). The final successful hop is NOT
	// recorded here; it is carried by T4's traces.events "done" event, whose
	// provider must be the provider that ultimately succeeded (never blank).
	RetryEvents []RetryEvent // failover/retry hops (M2b), nil when none
	CreatedAt   time.Time
}

// RetryEvent is one failover/retry hop recorded for trace replay. The column
// lives on requests.retry_events (JSON array); M3 renders it as a timeline.
type RetryEvent struct {
	Attempt   int    `json:"attempt"`
	Provider  string `json:"provider"`
	Error     string `json:"error"`
	ElapsedMs int    `json:"elapsed_ms"`
	Outcome   string `json:"outcome"` // failed | succeed
}

// TraceRow is the replayable per-request record. Previews are truncated;
// SHA256 is over the full body.
type TraceRow struct {
	RequestID       string
	RequestPreview  string
	RequestSHA256   string
	ResponsePreview string
	ResponseSHA256  string
	Events          string // JSON array
}

// UsageBucket is an aggregated usage row.
type UsageBucket struct {
	Bucket           string  `json:"bucket"` // day | provider | alias value
	Requests         int64   `json:"requests"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CostUSD          float64 `json:"cost_usd"`
}
