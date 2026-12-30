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

// Model maps a client-facing alias to a concrete provider + upstream model
// with per-1M-token USD prices.
type Model struct {
	Alias         string
	ProviderID    string
	UpstreamModel string
	InputPrice    float64 // USD / 1M tokens
	OutputPrice   float64 // USD / 1M tokens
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
	CreatedAt        time.Time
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
