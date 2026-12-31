package proxy

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/provider"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// okBody is a minimal successful OpenAI completion.
const okBody = `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`

// statusUpstream returns a handler that always answers the given status.
func statusUpstream(status int, hits *int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(hits, 1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		if status >= 200 && status < 300 {
			_, _ = io.WriteString(w, okBody)
			return
		}
		_, _ = io.WriteString(w, `{"error":"boom"}`)
	})
}

// TestRetryConstant5xxSingleProvider: an alias with ONE provider that always
// 500s is retried within budget: 3 upstream hits, retry_count 2, 2 events, and
// the client gets a 502.
func TestRetryConstant5xxSingleProvider(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(500, &hits)})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status=%d, want 502", rec.Code)
	}
	if hits != 3 {
		t.Fatalf("upstream hits=%d, want 3 (first + 2 retries)", hits)
	}
	row := onlyRequest(t, h)
	if row.Status != "failed" {
		t.Fatalf("status=%q, want failed", row.Status)
	}
	if row.RetryCount != 2 {
		t.Fatalf("retry_count=%d, want 2", row.RetryCount)
	}
	if len(row.RetryEvents) != 2 {
		t.Fatalf("retry_events=%d, want 2: %+v", len(row.RetryEvents), row.RetryEvents)
	}
	for _, e := range row.RetryEvents {
		if e.Outcome != "failed" {
			t.Fatalf("retry event outcome=%q, want failed", e.Outcome)
		}
	}
}

// TestRetryConstant400NoRetry: a 400 from the upstream is a client error — one
// hit, passed through with its original status, no retries.
func TestRetryConstant400NoRetry(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(400, &hits)})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status=%d, want 400 passthrough", rec.Code)
	}
	if hits != 1 {
		t.Fatalf("upstream hits=%d, want 1 (no retry on 4xx)", hits)
	}
	row := onlyRequest(t, h)
	if row.RetryCount != 0 || len(row.RetryEvents) != 0 {
		t.Fatalf("4xx must not retry: retry_count=%d events=%d", row.RetryCount, len(row.RetryEvents))
	}
}

// TestRetryConstant429SingleProvider: a lone provider that always 429s is hit
// ONCE (no same-provider retry — it is our quota); the client gets 429, not 502.
func TestRetryConstant429SingleProvider(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(429, &hits)})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("status=%d, want 429 (client should back off, not see 502)", rec.Code)
	}
	if hits != 1 {
		t.Fatalf("upstream hits=%d, want 1 (429 never retries same provider)", hits)
	}
	row := onlyRequest(t, h)
	if row.RetryCount != 0 {
		t.Fatalf("retry_count=%d, want 0", row.RetryCount)
	}
}

// Test429FailsOverToStandby: a 429 on the primary moves to the standby (not a
// same-provider retry), which succeeds.
func Test429FailsOverToStandby(t *testing.T) {
	var p1, p2 int64
	h, key := setupMulti(t,
		[]store.ModelTarget{
			{Alias: "chat-fast", ProviderID: "p1", UpstreamModel: "m", Weight: 1, Enabled: true},
			{Alias: "chat-fast", ProviderID: "p2", UpstreamModel: "m", Weight: 0, Enabled: true},
		},
		map[string]http.Handler{"p1": statusUpstream(429, &p1), "p2": statusUpstream(200, &p2)})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200 (failover to standby)", rec.Code)
	}
	if p1 != 1 || p2 != 1 {
		t.Fatalf("hits primary=%d standby=%d, want 1/1", p1, p2)
	}
	row := onlyRequest(t, h)
	if row.ProviderID != "p2" || row.Status != "ok" || row.RetryCount != 1 {
		t.Fatalf("should finish on standby with one retry: %+v", row)
	}
}

// TestRetryThenSuccess: primary 500 then 200 (same provider) → client 200,
// retry_count 1, 2 hits.
func TestRetryThenSuccess(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := atomic.AddInt64(&hits, 1)
			w.Header().Set("Content-Type", "application/json")
			if n == 1 {
				w.WriteHeader(500)
				_, _ = io.WriteString(w, `{"error":"boom"}`)
				return
			}
			_, _ = io.WriteString(w, okBody)
		})})

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200", rec.Code)
	}
	if hits != 2 {
		t.Fatalf("hits=%d, want 2", hits)
	}
	row := onlyRequest(t, h)
	if row.RetryCount != 1 || row.Status != "ok" {
		t.Fatalf("retry_count=%d status=%q, want 1/ok", row.RetryCount, row.Status)
	}
}

// TestBackoffScheduleInjected: the retry backoff is 200ms then 600ms (±20%),
// recorded via the injected sleeper — no real waiting.
func TestBackoffScheduleInjected(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(500, &hits)})

	var delays []time.Duration
	h.Sleep = func(d time.Duration) { delays = append(delays, d) }

	rec := doChat(h, key, `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status=%d, want 502", rec.Code)
	}
	if len(delays) != 2 {
		t.Fatalf("backoff count=%d, want 2: %v", len(delays), delays)
	}
	// 200ms ±20% → [160,240]; 600ms ±20% → [480,720].
	if delays[0] < 160*time.Millisecond || delays[0] > 240*time.Millisecond {
		t.Fatalf("first backoff %v outside [160,240]ms", delays[0])
	}
	if delays[1] < 480*time.Millisecond || delays[1] > 720*time.Millisecond {
		t.Fatalf("second backoff %v outside [480,720]ms", delays[1])
	}
}

// TestRetryableAndBreakerFault locks the two classification functions apart:
// 429 is retryable but NOT a breaker fault; 401/403 is a breaker fault but NOT
// retryable; 5xx/timeout/conn are both.
func TestRetryableAndBreakerFault(t *testing.T) {
	mk := func(kind provider.ErrKind, status int) error {
		return &provider.UpstreamError{Kind: kind, Status: status}
	}
	cases := []struct {
		name       string
		err        error
		retryable  bool
		breakerHit bool
	}{
		{"timeout", mk(provider.ErrTimeout, 0), true, true},
		{"conn", mk(provider.ErrConn, 0), true, true},
		{"5xx", mk(provider.ErrUpstream5xx, 500), true, true},
		{"429", mk(provider.ErrRateLimited, 429), true, false},      // retry yes, breaker no
		{"4xx-400", mk(provider.ErrUpstream4xx, 400), false, false}, // neither
		{"4xx-401", mk(provider.ErrUpstream4xx, 401), false, true},  // breaker yes, retry no
		{"4xx-403", mk(provider.ErrUpstream4xx, 403), false, true},  // breaker yes, retry no
		{"4xx-422", mk(provider.ErrUpstream4xx, 422), false, false}, // neither
	}
	for _, c := range cases {
		if got := retryable(c.err); got != c.retryable {
			t.Errorf("%s: retryable=%v, want %v", c.name, got, c.retryable)
		}
		if got := breakerFault(c.err); got != c.breakerHit {
			t.Errorf("%s: breakerFault=%v, want %v", c.name, got, c.breakerHit)
		}
	}
}

// TestClientCancelNoRetry: when the client's context is already canceled, the
// retry loop makes no further attempts even after a would-be-retryable failure.
func TestClientCancelNoRetry(t *testing.T) {
	h, _ := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {})})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // canceled before the request even starts retrying

	// One candidate so a non-canceled run would retry the same provider up to
	// the budget; a canceled ctx must stop after the first attempt.
	cands := []router.Candidate{{Provider: store.Provider{ID: "p"}}}
	var attempts int
	_, events, _ := h.runWithRetry(ctx, cands, nil, func(context.Context, router.Candidate) error {
		attempts++
		return &provider.UpstreamError{Kind: provider.ErrUpstream5xx, Status: 500}
	})
	if attempts != 1 {
		t.Fatalf("attempts=%d, want 1 (canceled ctx must not retry)", attempts)
	}
	if len(events) != 0 {
		t.Fatalf("canceled ctx should produce no retry events, got %+v", events)
	}
}

// TestStreamOpenRetriesThenStreams: a stream-open failure (before any bytes
// reach the client) is retried within budget; on the third attempt the upstream
// streams. The client gets a 200 stream, one retry event, one request row
// (failed open attempts are not separately metered).
func TestStreamOpenRetriesThenStreams(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := atomic.AddInt64(&hits, 1)
			if n < 3 {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, `{"error":"boom"}`)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fl := w.(http.Flusher)
			_, _ = io.WriteString(w, frame1)
			fl.Flush()
			_, _ = io.WriteString(w, frameDone)
			fl.Flush()
		})})

	rec := doStream(h, key, `{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200 stream, body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("expected streamed frames + [DONE], got %q", rec.Body.String())
	}
	if hits != 3 {
		t.Fatalf("upstream hits=%d, want 3 (2 failed opens + 1 success)", hits)
	}
	row := onlyRequest(t, h)
	if row.Status != "ok" || row.RetryCount != 2 || len(row.RetryEvents) != 2 {
		t.Fatalf("want ok with two retry events (3 attempts), got %+v", row)
	}
}

// TestStreamUpstreamMidStreamErrorNoRetry: after at least one frame has reached
// the client, an upstream break must NOT be retried (no second upstream hit);
// the client keeps the frames it got plus one injected error frame.
func TestStreamUpstreamMidStreamErrorNoRetry(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt64(&hits, 1)
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("no hijacker")
				return
			}
			conn, bw, err := hj.Hijack()
			if err != nil {
				t.Errorf("hijack: %v", err)
				return
			}
			_, _ = bw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
			_, _ = bw.WriteString("34\r\n" + frame1 + "\r\n")
			_ = bw.Flush()
			_ = conn.Close()
		})})

	rec := doStream(h, key, `{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if hits != 1 {
		t.Fatalf("upstream hits=%d, want 1 (no retry after first byte)", hits)
	}
	if !strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("expected an injected in-stream error frame, got %q", rec.Body.String())
	}
	row := onlyRequest(t, h)
	if row.Status != "failed" {
		t.Fatalf("status=%q, want failed", row.Status)
	}
	if row.RetryCount != 0 || len(row.RetryEvents) != 0 {
		t.Fatalf("mid-stream break must not retry: retry_count=%d events=%d", row.RetryCount, len(row.RetryEvents))
	}
}

// TestStreamAllOpensFailReturns502: stream:true where every open attempt fails
// must return a real HTTP 502 (not a 200 SSE header followed by an error frame).
// The status code is still changeable because no frame has been written — the
// WriteHeader(200) in handleStream sits after the retry loop and is only reached
// when a session opened.
func TestStreamAllOpensFailReturns502(t *testing.T) {
	var hits int64
	h, key := setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(500, &hits)})

	rec := doStream(h, key, `{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status=%d, want 502", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); strings.Contains(ct, "text/event-stream") {
		t.Fatalf("Content-Type=%q must NOT be event-stream when no frame was sent", ct)
	}
	if strings.Contains(rec.Body.String(), "data:") {
		t.Fatalf("body must not contain SSE frames, got %q", rec.Body.String())
	}
	if hits != 3 {
		t.Fatalf("upstream hits=%d, want 3 (full retry budget)", hits)
	}
}
