package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/quota"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// storeKeyHash returns the sha256 hex of a plaintext key, matching how auth
// looks a key up.
func storeKeyHash(t *testing.T, plain string) string {
	t.Helper()
	sum := sha256.Sum256([]byte(plain))
	return hex.EncodeToString(sum[:])
}

// fakeClock is a settable clock for breaker tests (no real sleeping).
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// setupBreaker builds a handler with a fresh, isolated breaker registry driven
// by the given clock. Every case gets its own store, breakers, and upstreams, so
// accumulated streaks never leak between cases.
func setupBreaker(t *testing.T, clk *fakeClock, targets []store.ModelTarget, upstreams map[string]http.Handler) (*Handler, string) {
	t.Helper()
	h, key := setupMulti(t, targets, upstreams)
	h.Breakers = NewBreakers(clk.now)
	h.Sleep = func(time.Duration) {}
	return h, key
}

// forceOpen puts a provider's breaker into the open state directly, for tests
// that need a provider already tripped without driving five real failures.
func forceOpen(h *Handler, id string) {
	b := h.Breakers.get(id)
	b.mu.Lock()
	b.state = breakerOpen
	b.until = b.now().Add(breakerOpenFor)
	b.mu.Unlock()
}

const chatPayload = `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`

// TestBreakerOpensAfterFiveFaults (attempt granularity): a single always-500
// provider. Request #1 makes 3 failed attempts; request #2 makes 2 more
// (streak hits 5), the breaker opens mid-request, that request returns 503, and
// the upstream is never hit again.
func TestBreakerOpensAfterFiveFaults(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(500, &hits)})

	if rec := doChat(h, key, chatPayload); rec.Code != http.StatusBadGateway {
		t.Fatalf("req1 status=%d, want 502", rec.Code)
	}
	if hits != 3 {
		t.Fatalf("after req1 hits=%d, want 3", hits)
	}

	rec := doChat(h, key, chatPayload)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("req2 status=%d, want 503 circuit_open", rec.Code)
	}
	if hits != 5 {
		t.Fatalf("after req2 hits=%d, want 5 (breaker opened exactly at 5)", hits)
	}

	before := atomic.LoadInt64(&hits)
	start := time.Now()
	rec = doChat(h, key, chatPayload)
	elapsed := time.Since(start)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("req3 status=%d, want 503", rec.Code)
	}
	if atomic.LoadInt64(&hits) != before {
		t.Fatalf("open breaker must not hit upstream: hits %d->%d", before, hits)
	}
	if elapsed > 50*time.Millisecond {
		t.Fatalf("open breaker should fail fast, took %v", elapsed)
	}
	if !strings.Contains(rec.Body.String(), "circuit_open") {
		t.Fatalf("missing circuit_open: %s", rec.Body.String())
	}

	// The two circuit_open cases must record DIFFERENT statuses — that is the
	// whole point of the four-value vocabulary (did we touch the upstream?):
	//   req2 (opened mid-request, 2 upstream calls already failed) -> 'failed'
	//   req3 (all skipped, nothing reached the upstream)            -> 'error', cost 0
	rows, err := h.Store.ListRequests(context.Background(), 50)
	if err != nil {
		t.Fatalf("list requests: %v", err)
	}
	var midReq, skipped *store.RequestRow
	for i := range rows {
		if rows[i].ErrorCode != "circuit_open" {
			continue
		}
		switch rows[i].Status {
		case "failed":
			midReq = &rows[i]
		case "error":
			skipped = &rows[i]
		}
	}
	if midReq == nil || midReq.HTTPStatus != 503 || midReq.ProviderID != "p" {
		t.Fatalf("mid-request open should record status=failed, http=503, provider=p: %+v", midReq)
	}
	if skipped == nil || skipped.HTTPStatus != 503 || skipped.CostUSD != 0 || skipped.ProviderID != "" {
		t.Fatalf("all-skipped should record status=error, http=503, cost=0, provider empty: %+v", skipped)
	}
}

// TestBreakerOpensOnRepeated401: upstream 401s (broken provider credential) count
// toward the breaker. A 401 is not retryable, so each request makes exactly one
// attempt: requests 1-4 pass the 401 through; request #5 is the one whose attempt
// tips the streak to 5 and opens the breaker mid-request -> 503 (status failed);
// request #6 is an immediate 503 (status error) that never reaches the upstream.
// Covers the "401/403 counts as a fault" rule end-to-end, not just the classifier.
func TestBreakerOpensOnRepeated401(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(401, &hits)})

	for i := 0; i < breakerThreshold-1; i++ {
		if rec := doChat(h, key, chatPayload); rec.Code != http.StatusUnauthorized {
			t.Fatalf("req %d status=%d, want 401 passthrough", i, rec.Code)
		}
	}
	if h.Breakers.Open("p") {
		t.Fatal("breaker must not be open before threshold faults")
	}

	// The 5th request's single attempt reaches the threshold and opens mid-request.
	if rec := doChat(h, key, chatPayload); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("opening request status=%d, want 503", rec.Code)
	}
	if atomic.LoadInt64(&hits) != breakerThreshold {
		t.Fatalf("want %d upstream hits (1 per request, no retry), got %d", breakerThreshold, hits)
	}

	before := atomic.LoadInt64(&hits)
	rec := doChat(h, key, chatPayload)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("post-open req status=%d, want 503 circuit_open", rec.Code)
	}
	if atomic.LoadInt64(&hits) != before {
		t.Fatal("open breaker must not hit the upstream")
	}
	if !strings.Contains(rec.Body.String(), "circuit_open") {
		t.Fatalf("missing circuit_open: %s", rec.Body.String())
	}
}

// TestBreakerRecoversAfterWindow: after the 30s window, one probe is let
// through; if the upstream recovered, the breaker closes and stays closed.
func TestBreakerRecoversAfterWindow(t *testing.T) {
	clk := newFakeClock()
	var fail atomic.Bool
	fail.Store(true)
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt64(&hits, 1)
			if fail.Load() {
				w.WriteHeader(500)
				_, _ = w.Write([]byte(`{"error":"boom"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(okBody))
		})})

	doChat(h, key, chatPayload) // 3 faults
	doChat(h, key, chatPayload) // opens
	if rec := doChat(h, key, chatPayload); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected open 503, got %d", rec.Code)
	}

	fail.Store(false)
	clk.advance(breakerOpenFor + time.Second)
	before := atomic.LoadInt64(&hits)
	rec := doChat(h, key, chatPayload)
	if rec.Code != http.StatusOK {
		t.Fatalf("probe after window status=%d, want 200", rec.Code)
	}
	if atomic.LoadInt64(&hits) != before+1 {
		t.Fatalf("recovery probe should hit upstream once: hits %d->%d", before, atomic.LoadInt64(&hits))
	}

	for i := 0; i < 4; i++ {
		if rec := doChat(h, key, chatPayload); rec.Code != http.StatusOK {
			t.Fatalf("post-recovery req %d status=%d", i, rec.Code)
		}
	}
	if h.Breakers.Open("p") {
		t.Fatal("breaker should be closed after successful probe")
	}
}

// TestBreakerFailedProbeReopens: a probe that fails re-opens for another window.
func TestBreakerFailedProbeReopens(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(500, &hits)})

	doChat(h, key, chatPayload)
	doChat(h, key, chatPayload) // opens
	clk.advance(breakerOpenFor + time.Second)

	before := atomic.LoadInt64(&hits)
	if rec := doChat(h, key, chatPayload); rec.Code == http.StatusOK {
		t.Fatal("failing probe should not be 200")
	}
	if atomic.LoadInt64(&hits) != before+1 {
		t.Fatalf("probe should hit upstream exactly once, hits %d->%d", before, atomic.LoadInt64(&hits))
	}

	before = atomic.LoadInt64(&hits)
	rec := doChat(h, key, chatPayload)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("after failed probe status=%d, want 503", rec.Code)
	}
	if atomic.LoadInt64(&hits) != before {
		t.Fatal("re-opened breaker must not hit upstream")
	}
}

// TestBreakerIgnores429: a provider that always 429s never opens; 10x 429.
func TestBreakerIgnores429(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(429, &hits)})

	for i := 0; i < 10; i++ {
		if rec := doChat(h, key, chatPayload); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("req %d status=%d, want 429", i, rec.Code)
		}
	}
	if hits != 10 {
		t.Fatalf("429 must never open the breaker: hits=%d, want 10", hits)
	}
	if h.Breakers.Open("p") {
		t.Fatal("429 must not open the breaker")
	}
}

// TestBreakerIgnores400: a provider that always 400s never opens; 10x 400.
func TestBreakerIgnores400(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(400, &hits)})

	for i := 0; i < 10; i++ {
		if rec := doChat(h, key, chatPayload); rec.Code != http.StatusBadRequest {
			t.Fatalf("req %d status=%d, want 400", i, rec.Code)
		}
	}
	if hits != 10 {
		t.Fatalf("400 must never open the breaker: hits=%d, want 10", hits)
	}
}

// TestBreakerFailsOverToHealthyStandby: primary breaker already open, standby
// healthy -> the request goes to the standby (not 503) and the row names it.
func TestBreakerFailsOverToHealthyStandby(t *testing.T) {
	clk := newFakeClock()
	var pHits, sHits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{
			{Alias: "chat-fast", ProviderID: "p1", UpstreamModel: "m", Weight: 1, Enabled: true},
			{Alias: "chat-fast", ProviderID: "p2", UpstreamModel: "m", Weight: 0, Enabled: true},
		},
		map[string]http.Handler{"p1": statusUpstream(500, &pHits), "p2": statusUpstream(200, &sHits)})

	forceOpen(h, "p1")
	rec := doChat(h, key, chatPayload)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d, want 200 on standby", rec.Code)
	}
	if atomic.LoadInt64(&pHits) != 0 {
		t.Fatalf("open p1 must not be hit: hits=%d", pHits)
	}
	if atomic.LoadInt64(&sHits) != 1 {
		t.Fatalf("standby should serve once, hits=%d", sHits)
	}
	row := onlyRequest(t, h)
	if row.ProviderID != "p2" || row.Status != "ok" {
		t.Fatalf("should finish on standby p2: %+v", row)
	}
}

// TestBreakerAllOpen503: both providers open -> 503, no upstream hits, error row.
func TestBreakerAllOpen503(t *testing.T) {
	clk := newFakeClock()
	var h1, h2 int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{
			{Alias: "chat-fast", ProviderID: "p1", UpstreamModel: "m", Weight: 1, Enabled: true},
			{Alias: "chat-fast", ProviderID: "p2", UpstreamModel: "m", Weight: 0, Enabled: true},
		},
		map[string]http.Handler{"p1": statusUpstream(500, &h1), "p2": statusUpstream(500, &h2)})

	forceOpen(h, "p1")
	forceOpen(h, "p2")

	rec := doChat(h, key, chatPayload)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("all-open status=%d, want 503", rec.Code)
	}
	if atomic.LoadInt64(&h1)+atomic.LoadInt64(&h2) != 0 {
		t.Fatal("all-open must not hit any upstream")
	}
	row := onlyRequest(t, h)
	if row.Status != "error" || row.HTTPStatus != 503 || row.ErrorCode != "circuit_open" || row.CostUSD != 0 {
		t.Fatalf("all-open rejection row wrong: %+v", row)
	}
	// Nothing was contacted, so the row must not name a provider (a per-provider
	// usage dashboard would otherwise count a provider that was never hit).
	if row.ProviderID != "" || row.UpstreamModel != "" {
		t.Fatalf("all-skipped row must leave provider attribution empty: %+v", row)
	}
}

// TestBreakerOpenDoesNotConsumeQuota: a request rejected because every candidate
// is open must fail BEFORE the quota gate, so it does not burn the key's RPM.
// The key is seeded with RPM=1; after 3 breaker-rejected requests the breaker
// closes, and the very next request must still serve 200 (slot never consumed).
func TestBreakerOpenDoesNotConsumeQuota(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(200, &hits)})

	// Re-seed the same key with RPM=1 and no daily budget (setupBreaker seeds it
	// with 1000 / $5); isolating to RPM keeps the assertion about the window only.
	k, err := h.Store.GetKeyByHash(context.Background(), storeKeyHash(t, key))
	if err != nil {
		t.Fatalf("get key: %v", err)
	}
	k.RPMLimit = 1
	k.DailyBudgetUSD = 0
	if err := h.Store.UpsertKey(context.Background(), k); err != nil {
		t.Fatalf("upsert key: %v", err)
	}
	h.Quota = quota.New(h.Store, clk.now)

	// While open, 3 requests are rejected with 503 — none may touch RPM.
	forceOpen(h, "p")
	for i := 0; i < 3; i++ {
		if rec := doChat(h, key, chatPayload); rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("req %d while open status=%d, want 503", i, rec.Code)
		}
	}

	// Close the breaker: the very next request must serve 200, proving the three
	// rejected requests never consumed the single RPM slot.
	b := h.Breakers.get("p")
	b.mu.Lock()
	b.state = breakerClosed
	b.failStreak = 0
	b.mu.Unlock()

	if rec := doChat(h, key, chatPayload); rec.Code != http.StatusOK {
		t.Fatalf("post-recovery first req status=%d, want 200 (RPM slot must be intact)", rec.Code)
	}
	if rec := doChat(h, key, chatPayload); rec.Code != http.StatusTooManyRequests {
		t.Fatalf("second req status=%d, want 429 (RPM=1 now consumed)", rec.Code)
	}
}

// TestBreakerHalfOpenSingleProbe: after the window, of many concurrent requests
// exactly one is admitted as the half-open probe; the rest are rejected. Fully
// deterministic: the probe blocks upstream until all others have returned, so it
// never closes-mid-flight and lets a straggler slip through.
func TestBreakerHalfOpenSingleProbe(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	gate := make(chan struct{})
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt64(&hits, 1)
			<-gate // hold the probe until every other request has been rejected
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(okBody))
		})})

	// Open the breaker with a window already elapsed -> next acquire probes.
	b := h.Breakers.get("p")
	b.mu.Lock()
	b.state = breakerOpen
	b.until = clk.now().Add(-time.Second)
	b.failStreak = breakerThreshold
	b.mu.Unlock()

	const n = 8
	var done int64
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			doChat(h, key, chatPayload)
			atomic.AddInt64(&done, 1)
		}()
	}
	// Exactly one request holds the probe slot and blocks upstream; the other n-1
	// are rejected and return. Wait until all n-1 have returned — the probe cannot
	// increment done (it is blocked), so done can reach at most n-1 here. Then
	// release the probe. No sleeps, no scheduling assumptions.
	waitFor(t, func() bool { return atomic.LoadInt64(&done) == n-1 })
	close(gate)
	wg.Wait()

	if got := atomic.LoadInt64(&hits); got != 1 {
		t.Fatalf("half-open must admit exactly 1 probe: upstream hits=%d", got)
	}
	// The other n-1 requests must be clean 503 rejections (not panics, not served).
	rows, err := h.Store.ListRequests(context.Background(), 20)
	if err != nil {
		t.Fatalf("list requests: %v", err)
	}
	var rejected, served int
	for _, row := range rows {
		switch row.ErrorCode {
		case "circuit_open":
			if row.HTTPStatus != 503 {
				t.Fatalf("rejected row not 503: %+v", row)
			}
			rejected++
		case "":
			served++
		}
	}
	if rejected != n-1 || served != 1 {
		t.Fatalf("want %d rejected + 1 served, got rejected=%d served=%d", n-1, rejected, served)
	}
}
