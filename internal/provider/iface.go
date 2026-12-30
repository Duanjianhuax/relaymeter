// Package provider adapts the gateway's internal chat request to each
// upstream's wire protocol. Adapters translate model aliases, auth, and
// response shapes so the proxy layer only deals with one interface.
package provider

import (
	"context"
	"encoding/json"
)

// Usage is token accounting returned by an upstream (or estimated).
type Usage struct {
	PromptTokens     int
	CompletionTokens int
	Estimated        bool
}

// ChatRequest is the normalized request the proxy hands to an adapter.
// Raw holds the original client body so fields the gateway does not model
// (tools, response_format, stop, ...) pass through untouched. Adapters only
// rewrite the "model" field.
type ChatRequest struct {
	Model       string
	UpstreamMod string
	Stream      bool
	Raw         []byte
}

// CompleteResult is a non-streaming upstream response.
type CompleteResult struct {
	Body  []byte // OpenAI-shaped JSON to return to the client
	Usage Usage
}

// ErrKind classifies upstream failures so the resilience layer can decide
// whether to retry (timeouts / 5xx / 429) or pass through (4xx).
type ErrKind int

const (
	ErrUnknown ErrKind = iota
	ErrTimeout
	ErrConn
	ErrUpstream5xx
	ErrUpstream4xx
	ErrRateLimited
)

// UpstreamError carries an HTTP status and classification from the adapter.
type UpstreamError struct {
	Status int
	Kind   ErrKind
	Body   []byte
	Msg    string
}

func (e *UpstreamError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	return "upstream error"
}

// Client is implemented per provider type.
type Client interface {
	// Complete performs a non-streaming chat completion.
	Complete(ctx context.Context, req ChatRequest) (*CompleteResult, error)
	// Stream opens a streaming (SSE) completion. The caller drives the stream
	// via the returned session and must Close it.
	Stream(ctx context.Context, req ChatRequest) (StreamSession, error)
}

// StreamEvent is one SSE frame read from the upstream. Raw is the exact bytes
// (data lines + terminating blank line) so the proxy can write them verbatim;
// Data is the joined payload (without the "data: " prefix); Done marks the
// [DONE] sentinel; HasError marks a frame whose payload is an error object.
type StreamEvent struct {
	Raw      []byte
	Data     []byte
	Done     bool
	HasError bool
}

// StreamSession yields upstream SSE frames one at a time. It accumulates token
// usage (or flags it estimated) and the completion text as frames are read, so
// the proxy can meter even a stream that is cut short.
type StreamSession interface {
	// Next returns the next frame, or io.EOF at a clean end of stream.
	Next() (StreamEvent, error)
	// Usage returns accumulated token usage. Estimated is true when the
	// upstream never sent a usage-bearing frame.
	Usage() Usage
	// CompletionText returns the concatenated delta content seen so far, used
	// for character-count estimation when usage is absent.
	CompletionText() string
	// Close releases the upstream connection (and cancels its context).
	Close() error
}

// completionEnvelope is the subset of an OpenAI chat completion we parse for
// token usage. Unknown fields are ignored.
type completionEnvelope struct {
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
}

func parseUsage(body []byte) (Usage, bool) {
	var env completionEnvelope
	if err := json.Unmarshal(body, &env); err != nil || env.Usage == nil {
		return Usage{}, false
	}
	return Usage{PromptTokens: env.Usage.PromptTokens, CompletionTokens: env.Usage.CompletionTokens}, true
}
