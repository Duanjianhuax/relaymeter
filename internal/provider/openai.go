package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"
)

// timeouts are per-request; connection establishment is bounded inside DialContext.
const (
	connTimeout = 3 * time.Second
	firstByte   = 30 * time.Second
	totalBudget = 300 * time.Second
)

// OpenAICompat is an adapter for any OpenAI-compatible endpoint (OpenAI,
// DeepSeek, self-hosted). Only the model field is rewritten; everything else
// passes through verbatim.
type OpenAICompat struct {
	BaseURL string // e.g. https://api.deepseek.com
	APIKey  string
	HTTP    *http.Client
}

// NewOpenAICompat builds an adapter. baseURL should be the API root; the
// adapter appends /v1/chat/completions unless it already ends with
// /chat/completions.
func NewOpenAICompat(baseURL, apiKey string) *OpenAICompat {
	return &OpenAICompat{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		HTTP:    defaultHTTPClient(),
	}
}

// defaultHTTPClient is the transport shared by all adapters: bounded connect
// and TLS handshake, HTTP/2 attempted.
func defaultHTTPClient() *http.Client {
	dialer := &net.Dialer{Timeout: connTimeout}
	return &http.Client{
		Transport: &http.Transport{
			DialContext:         dialer.DialContext,
			TLSHandshakeTimeout: connTimeout,
			ForceAttemptHTTP2:   true,
		},
	}
}

func (o *OpenAICompat) endpoint() string {
	if strings.HasSuffix(o.BaseURL, "/chat/completions") {
		return o.BaseURL
	}
	return o.BaseURL + "/v1/chat/completions"
}

func (o *OpenAICompat) Complete(ctx context.Context, req ChatRequest) (*CompleteResult, error) {
	ctx, cancel := context.WithTimeout(ctx, totalBudget)
	defer cancel()

	body, err := rewriteModel(req.Raw, req.UpstreamMod)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, o.endpoint(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+o.APIKey)

	resp, err := o.HTTP.Do(httpReq)
	if err != nil {
		return nil, classifyTransport(ctx, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, classifyTransport(ctx, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &UpstreamError{
			Status: resp.StatusCode,
			Kind:   kindForStatus(resp.StatusCode),
			Body:   respBody,
			Msg:    fmt.Sprintf("upstream %d", resp.StatusCode),
		}
	}
	usage, ok := parseUsage(respBody)
	if !ok {
		// Upstream omitted usage; mark estimated and let metering fill it in.
		usage = Usage{Estimated: true}
	}
	return &CompleteResult{Body: respBody, Usage: usage}, nil
}

// rewriteModel returns req.Raw with only the top-level "model" set to model.
func rewriteModel(raw []byte, model string) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("request body is not a JSON object: %w", err)
	}
	mb, _ := json.Marshal(model)
	m["model"] = mb
	return json.Marshal(m)
}

// ensureIncludeUsage sets stream_options.include_usage=true unless the client
// already specified stream_options, so the upstream emits a final usage frame.
func ensureIncludeUsage(raw []byte) ([]byte, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("request body is not a JSON object: %w", err)
	}
	if _, ok := m["stream_options"]; ok {
		return raw, nil // respect client's explicit choice
	}
	m["stream_options"] = json.RawMessage(`{"include_usage":true}`)
	return json.Marshal(m)
}

func kindForStatus(status int) ErrKind {
	switch {
	case status == http.StatusTooManyRequests:
		return ErrRateLimited
	case status >= 500:
		return ErrUpstream5xx
	case status >= 400:
		return ErrUpstream4xx
	default:
		return ErrUnknown
	}
}

// classifyTransport maps net/timeout errors to an UpstreamError so the
// resilience layer can retry only the "result unknown" cases.
func classifyTransport(ctx context.Context, err error) error {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return &UpstreamError{Kind: ErrTimeout, Msg: "upstream timeout", Status: 0}
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &UpstreamError{Kind: ErrTimeout, Msg: "upstream timeout", Status: 0}
	}
	if errors.Is(err, context.Canceled) {
		return err // client canceled, not retryable
	}
	return &UpstreamError{Kind: ErrConn, Msg: err.Error(), Status: 0}
}
