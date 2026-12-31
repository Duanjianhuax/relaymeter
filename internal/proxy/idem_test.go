package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/quota"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// idemSetup builds a one-provider handler whose upstream is the given handler,
// returning the handler, key, and request-login helper. Idempotency is exercised
// through the real HTTP path; there is no separate enable flag — an empty
// X-Request-Id simply opts out.
func idemSetup(t *testing.T, up http.Handler) (*Handler, string) {
	t.Helper()
	return setupMulti(t,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": up})
}

// doChatID posts a non-stream chat with an optional X-Request-Id header.
func doChatID(h *Handler, key, id, body string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	h.Routes(mux)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	if id != "" {
		req.Header.Set("X-Request-Id", id)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

// doStreamID posts a stream:true chat with an optional X-Request-Id header.
func doStreamID(h *Handler, key, id, body string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	h.Routes(mux)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	if id != "" {
		req.Header.Set("X-Request-Id", id)
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

const okChat = `{"choices":[{"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":3,"completion_tokens":2}}`

// slowUpstream serves okChat after a small processing delay so a concurrent
// second request is guaranteed to still see the first one running.
func slowUpstream(hits *int64) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(hits, 1)
		time.Sleep(20 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(okChat))
	})
}

// TestIdemConcurrentSingleExecution: five concurrent requests sharing one
// X-Request-Id produce exactly one upstream call and one requests row; the other
// four get a hard 409 request_in_progress. A start channel makes them launch
// together (semantics of errgroup without the dependency).
func TestIdemConcurrentSingleExecution(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, slowUpstream(&hits))

	const n = 5
	start := make(chan struct{})
	codes := make([]int, n)
	bodies := make([]string, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			rec := doChatID(h, key, "concurrent-1", `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`)
			codes[i] = rec.Code
			bodies[i] = rec.Body.String()
		}(i)
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt64(&hits); got != 1 {
		t.Fatalf("exactly one upstream call expected, got %d", got)
	}
	var okCount, conflict int
	for i, c := range codes {
		switch c {
		case http.StatusOK:
			okCount++
		case http.StatusConflict:
			conflict++
			if !strings.Contains(bodies[i], "request_in_progress") {
				t.Fatalf("409 body missing request_in_progress: %s", bodies[i])
			}
		default:
			t.Fatalf("unexpected status %d", c)
		}
	}
	if okCount != 1 || conflict != n-1 {
		t.Fatalf("want 1x200 + %dx409, got %dx200 + %dx409", n-1, okCount, conflict)
	}
	if rows := requestCount(t, h); rows != 1 {
		t.Fatalf("want exactly 1 requests row, got %d", rows)
	}
}

// requestCount returns how many rows the handler recorded in requests.
func requestCount(t *testing.T, h *Handler) int {
	t.Helper()
	rows, err := h.Store.ListRequests(context.Background(), 100)
	if err != nil {
		t.Fatalf("list requests: %v", err)
	}
	return len(rows)
}

// newRPM1Limiter seeds the key with rpm_limit=1 (no daily budget) and installs a
// quota limiter bound to the handler's store.
func newRPM1Limiter(t *testing.T, h *Handler, key string) *quota.Limiter {
	t.Helper()
	k, err := h.Store.GetKeyByHash(context.Background(), storeKeyHash(t, key))
	if err != nil {
		t.Fatalf("get key: %v", err)
	}
	k.RPMLimit = 1
	k.DailyBudgetUSD = 0
	if err := h.Store.UpsertKey(context.Background(), k); err != nil {
		t.Fatalf("upsert key: %v", err)
	}
	return quota.New(h.Store, nil)
}

// TestIdemReplayAfterDone: after a request completes, the same X-Request-Id
// returns 200 + X-Idempotent-Replay: true + the identical body, no new upstream
// call, no new requests row.
func TestIdemReplayAfterDone(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, slowUpstream(&hits))

	first := doChatID(h, key, "replay-1", `{"model":"chat-fast","messages":[]}`)
	if first.Code != http.StatusOK {
		t.Fatalf("first status=%d", first.Code)
	}
	if first.Header().Get("X-Idempotent-Replay") != "" {
		t.Fatal("first response must not be flagged a replay")
	}

	second := doChatID(h, key, "replay-1", `{"model":"chat-fast","messages":[]}`)
	if second.Code != http.StatusOK {
		t.Fatalf("replay status=%d", second.Code)
	}
	if second.Header().Get("X-Idempotent-Replay") != "true" {
		t.Fatal("replay must carry X-Idempotent-Replay: true")
	}
	if second.Body.String() != first.Body.String() {
		t.Fatalf("replay body differs:\n first=%q\nsecond=%q", first.Body.String(), second.Body.String())
	}
	if got := atomic.LoadInt64(&hits); got != 1 {
		t.Fatalf("replay must not hit upstream: hits=%d", got)
	}
	if rows := requestCount(t, h); rows != 1 {
		t.Fatalf("replay must not add a requests row: rows=%d", rows)
	}
}

// TestIdemNoHeaderNotIdempotent: without X-Request-Id, two requests both execute.
func TestIdemNoHeaderNotIdempotent(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, slowUpstream(&hits))

	if rec := doChatID(h, key, "", `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusOK {
		t.Fatalf("first status=%d", rec.Code)
	}
	if rec := doChatID(h, key, "", `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusOK {
		t.Fatalf("second status=%d", rec.Code)
	}
	if got := atomic.LoadInt64(&hits); got != 2 {
		t.Fatalf("no-id requests must both execute: hits=%d", got)
	}
}

// TestIdemStreamingNotReplayed: stream:true never participates in idempotency;
// two requests with the same X-Request-Id both reach the upstream.
func TestIdemStreamingNotReplayed(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte(frameDone))
	}))

	body := `{"model":"chat-fast","stream":true,"messages":[]}`
	if rec := doStreamID(h, key, "stream-1", body); rec.Code != http.StatusOK {
		t.Fatalf("stream first status=%d", rec.Code)
	}
	if rec := doStreamID(h, key, "stream-1", body); rec.Code != http.StatusOK {
		t.Fatalf("stream second status=%d", rec.Code)
	}
	if got := atomic.LoadInt64(&hits); got != 2 {
		t.Fatalf("streaming must not be idempotent: hits=%d", got)
	}
}

// TestIdemOversizeSkipped: a response over 64KB is served with
// X-Idempotency: skipped and is NOT replayable — a resend hits the upstream
// again.
func TestIdemOversizeSkipped(t *testing.T) {
	var hits int64
	big := `{"choices":[{"message":{"role":"assistant","content":"` + strings.Repeat("x", 70<<10) + `"}}]}`
	h, key := idemSetup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(big))
	}))

	first := doChatID(h, key, "big-1", `{"model":"chat-fast","messages":[]}`)
	if first.Code != http.StatusOK {
		t.Fatalf("first status=%d", first.Code)
	}
	if first.Header().Get("X-Idempotency") != "skipped" {
		t.Fatalf("oversize response must set X-Idempotency: skipped, got %q", first.Header().Get("X-Idempotency"))
	}
	if first.Header().Get("X-Idempotent-Replay") != "" {
		t.Fatal("oversize response must not claim to be replayable")
	}
	second := doChatID(h, key, "big-1", `{"model":"chat-fast","messages":[]}`)
	if second.Code != http.StatusOK {
		t.Fatalf("second status=%d", second.Code)
	}
	if got := atomic.LoadInt64(&hits); got != 2 {
		t.Fatalf("oversize response must re-execute on resend: hits=%d", got)
	}
}

// TestIdemFailureReplays: a failed request's result is deterministic and
// replayed. First execution 502 (upstream 500 retried to the 3-attempt budget)
// = 3 upstream hits, 1 requests row; the resend returns the same 502 with no new
// upstream hit and no new requests row.
func TestIdemFailureReplays(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, statusUpstream(500, &hits))

	reqBody := `{"model":"chat-fast","messages":[]}`
	first := doChatID(h, key, "fail-1", reqBody)
	if first.Code != http.StatusBadGateway {
		t.Fatalf("first status=%d, want 502", first.Code)
	}
	firstHits := atomic.LoadInt64(&hits)
	if firstHits != 3 {
		t.Fatalf("first execution should hit upstream 3x (retry budget), got %d", firstHits)
	}

	second := doChatID(h, key, "fail-1", reqBody)
	if second.Code != http.StatusBadGateway {
		t.Fatalf("replay status=%d, want 502", second.Code)
	}
	if second.Header().Get("X-Idempotent-Replay") != "true" {
		t.Fatal("failure replay must carry X-Idempotent-Replay: true")
	}
	if second.Body.String() != first.Body.String() {
		t.Fatalf("replayed failure body differs:\n first=%q\nsecond=%q", first.Body.String(), second.Body.String())
	}
	if got := atomic.LoadInt64(&hits); got != firstHits {
		t.Fatalf("replay must not hit upstream: hits %d->%d", firstHits, got)
	}
	if rows := requestCount(t, h); rows != 1 {
		t.Fatalf("replay must not add a requests row: rows=%d", rows)
	}
}

// TestIdemStaleRunningReclaimed: a running row older than 60s is treated as
// crashed and reclaimed, so the request executes instead of being locked out.
func TestIdemStaleRunningReclaimed(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, slowUpstream(&hits))

	// Seed a stale running row as if a prior owner crashed.
	stale := time.Now().Add(-idemStaleAfter - time.Minute)
	if _, err := h.Store.ClaimIdempotency(context.Background(), "stale-1", stale, idemStaleAfter); err != nil {
		t.Fatalf("seed claim: %v", err)
	}
	// Confirm it is not done (only a running row was inserted).

	rec := doChatID(h, key, "stale-1", `{"model":"chat-fast","messages":[]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("stale running should be reclaimed and executed, got %d", rec.Code)
	}
	if got := atomic.LoadInt64(&hits); got != 1 {
		t.Fatalf("stale reclaim should execute once: hits=%d", got)
	}
}

// TestIdemDoesNotConsumeRPM: the idempotency claim is taken before the quota
// gate. With rpm_limit=1: first 200 consumes the slot; a same-ID replay still
// returns 200 (it never reaches the quota gate); a NEW id is then 429 because
// the single slot is still consumed by the first.
func TestIdemDoesNotConsumeRPM(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, slowUpstream(&hits))
	h.Quota = newRPM1Limiter(t, h, key)

	if rec := doChatID(h, key, "rpm-1", `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusOK {
		t.Fatalf("first status=%d, want 200", rec.Code)
	}
	// Replay bypasses quota entirely: must be 200 even though the RPM window is full.
	rep := doChatID(h, key, "rpm-1", `{"model":"chat-fast","messages":[]}`)
	if rep.Code != http.StatusOK {
		t.Fatalf("same-ID replay status=%d, want 200 (must bypass quota)", rep.Code)
	}
	if rep.Header().Get("X-Idempotent-Replay") != "true" {
		t.Fatal("expected replay header")
	}
	// A new id is a real request: the single RPM slot is spent -> 429.
	if rec := doChatID(h, key, "rpm-2", `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("new-ID status=%d, want 429 (slot consumed by first)", rec.Code)
	}
}

// TestIdemReplayDoesNotTripBreaker guards against a future refactor that moves
// the failure/breaker accounting onto the replay path. A constant-500 upstream:
// the first execution fails 3 times (streak 3, 502). Replaying the same ID five
// more times must return the SAME stored 502 every time and must NOT report
// faults — if a replay counted, the streak would cross 5 within three replays
// and users would see their retries mysteriously turn into 503 circuit_open.
func TestIdemReplayDoesNotTripBreaker(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(500, &hits)})

	body := `{"model":"chat-fast","messages":[]}`
	first := doChatID(h, key, "breaker-replay-1", body)
	if first.Code != http.StatusBadGateway {
		t.Fatalf("first status=%d, want 502", first.Code)
	}
	if got := atomic.LoadInt64(&hits); got != 3 {
		t.Fatalf("first execution should hit upstream 3x (retry budget), got %d", got)
	}
	hitsAfterFirst := atomic.LoadInt64(&hits)

	for i := 0; i < 5; i++ {
		rec := doChatID(h, key, "breaker-replay-1", body)
		if rec.Code != http.StatusBadGateway {
			t.Fatalf("replay %d status=%d, want stored 502", i, rec.Code)
		}
		if strings.Contains(rec.Body.String(), "circuit_open") {
			t.Fatalf("replay %d must not report circuit_open: %s", i, rec.Body.String())
		}
		if rec.Header().Get("X-Idempotent-Replay") != "true" {
			t.Fatalf("replay %d missing X-Idempotent-Replay", i)
		}
	}
	if h.Breakers.Open("p") {
		t.Fatal("replays must not trip the breaker")
	}
	if got := atomic.LoadInt64(&hits); got != hitsAfterFirst {
		t.Fatalf("replays must not hit upstream: hits %d->%d", hitsAfterFirst, got)
	}
}
