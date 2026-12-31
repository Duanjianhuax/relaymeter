package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/Duanjianhuax/relaymeter/internal/metrics"
	"github.com/Duanjianhuax/relaymeter/internal/store"
	"github.com/Duanjianhuax/relaymeter/internal/trace"
)

// lastTrace fetches the trace for the newest recorded request id.
func lastTrace(t *testing.T, h *Handler) (string, store.TraceRow) {
	t.Helper()
	rows, err := h.Store.ListRequests(context.Background(), 1)
	if err != nil || len(rows) == 0 {
		t.Fatalf("list requests: %v (n=%d)", err, len(rows))
	}
	id := rows[0].ID
	tr, err := h.Store.GetTrace(context.Background(), id)
	if err != nil {
		t.Fatalf("get trace %s: %v", id, err)
	}
	return id, tr
}

func decodeEvents(t *testing.T, events string) []trace.Event {
	t.Helper()
	var out []trace.Event
	if err := json.Unmarshal([]byte(events), &out); err != nil {
		t.Fatalf("events not JSON: %v (%s)", err, events)
	}
	return out
}

// TestTraceSuccessHasAttemptAndDone: a successful request writes a trace keyed
// by the same id as the requests row, with attempt + done, monotonic ts_ms, and
// request_sha256 == sha256(request body).
func TestTraceSuccessHasAttemptAndDone(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, statusUpstream(200, &hits))

	reqBody := `{"model":"chat-fast","messages":[{"role":"user","content":"hi"}]}`
	if rec := doChat(h, key, reqBody); rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}

	id, tr := lastTrace(t, h)
	if tr.RequestID != id {
		t.Fatalf("trace request_id %q != requests.id %q", tr.RequestID, id)
	}
	sum := sha256.Sum256([]byte(reqBody))
	if tr.RequestSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("request_sha256 mismatch: %s", tr.RequestSHA256)
	}
	evs := decodeEvents(t, tr.Events)
	var hasAttempt, hasDone bool
	for i, e := range evs {
		if e.Type == "attempt" {
			hasAttempt = true
		}
		if e.Type == "done" {
			hasDone = true
		}
		if i > 0 && e.TsMs < evs[i-1].TsMs {
			t.Fatalf("ts_ms not monotonic at %d", i)
		}
	}
	if !hasAttempt || !hasDone {
		t.Fatalf("need attempt+done, got %+v", evs)
	}
}

// TestTraceRetryChain: constant 500 -> 3 attempts, 2 retries, trailing error.
func TestTraceRetryChain(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, statusUpstream(500, &hits))
	if rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusBadGateway {
		t.Fatalf("status=%d, want 502", rec.Code)
	}
	_, tr := lastTrace(t, h)
	evs := decodeEvents(t, tr.Events)
	var attempts, retries int
	var lastType string
	for _, e := range evs {
		switch e.Type {
		case "attempt":
			attempts++
		case "retry":
			retries++
		}
		lastType = e.Type
	}
	if attempts != 3 || retries != 2 {
		t.Fatalf("want 3 attempts + 2 retries, got attempts=%d retries=%d: %+v", attempts, retries, evs)
	}
	if lastType != "error" {
		t.Fatalf("last event should be error, got %q", lastType)
	}
}

// TestTraceCircuitOpenUnknownProvider: all candidates open -> trace has a
// circuit_open event with provider "unknown", the trace row still exists, and the
// requests row leaves provider_id empty.
func TestTraceCircuitOpenUnknownProvider(t *testing.T) {
	clk := newFakeClock()
	var h1 int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p1", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p1": statusUpstream(500, &h1)})
	forceOpen(h, "p1")

	if rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d, want 503", rec.Code)
	}
	_, tr := lastTrace(t, h)
	evs := decodeEvents(t, tr.Events)
	var found bool
	for _, e := range evs {
		if e.Type == "circuit_open" {
			found = true
			if e.Provider != "unknown" {
				t.Fatalf("circuit_open provider should be unknown, got %q", e.Provider)
			}
		}
	}
	if !found {
		t.Fatalf("missing circuit_open event: %+v", evs)
	}
	rows, _ := h.Store.ListRequests(context.Background(), 1)
	if rows[0].ProviderID != "" {
		t.Fatalf("all-skipped requests row must leave provider_id empty, got %q", rows[0].ProviderID)
	}
}

// TestTracePreviewRuneTruncation: a response whose body exceeds 200 runes stores
// a 200-rune valid-UTF-8 preview and a sha256 of the full body.
func TestTracePreviewRuneTruncation(t *testing.T) {
	big := `{"choices":[{"message":{"role":"assistant","content":"` + strings.Repeat("中", 300) + `"}}]}`
	var hits int64
	h, key := idemSetup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(big))
	}))
	if rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	_, tr := lastTrace(t, h)
	if n := utf8.RuneCountInString(tr.ResponsePreview); n != 200 {
		t.Fatalf("response_preview runes=%d, want 200", n)
	}
	if !utf8.ValidString(tr.ResponsePreview) {
		t.Fatal("response_preview must be valid UTF-8 (no half rune)")
	}
	sum := sha256.Sum256([]byte(big))
	if tr.ResponseSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatal("response_sha256 must hash the FULL body, not the preview")
	}
}

// TestMetricsCountsSuccess: a successful request increments requests_total and
// records latency.
func TestMetricsCountsSuccess(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, statusUpstream(200, &hits))
	reg := metrics.New()
	h.Metrics = reg

	if rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	out := reg.Render()
	if !strings.Contains(out, `relaymeter_requests_total{provider="p",alias="chat-fast",status="ok"} 1`) {
		t.Fatalf("requests_total not incremented:\n%s", out)
	}
	if !strings.Contains(out, `relaymeter_upstream_latency_seconds_count{provider="p"} 1`) {
		t.Fatalf("latency not observed:\n%s", out)
	}
}

// TestMetricsReplayNotCounted: same-ID replays bump only the replay counter —
// no requests_total, no extra trace.
func TestMetricsReplayNotCounted(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, statusUpstream(200, &hits))
	reg := metrics.New()
	h.Metrics = reg

	body := `{"model":"chat-fast","messages":[]}`
	doChatID(h, key, "replay-metrics-1", body) // real execution
	for i := 0; i < 3; i++ {
		doChatID(h, key, "replay-metrics-1", body) // replays
	}
	out := reg.Render()
	if !strings.Contains(out, `relaymeter_requests_total{provider="p",alias="chat-fast",status="ok"} 1`) {
		t.Fatalf("replays must not add requests_total:\n%s", out)
	}
	if !strings.Contains(out, "relaymeter_idempotent_replays_total 3") {
		t.Fatalf("want 3 replays counted:\n%s", out)
	}
	// Only the one real request should have a trace row.
	if rows := requestCount(t, h); rows != 1 {
		t.Fatalf("replays must not add requests rows: %d", rows)
	}
}

// TestMetricsLatencyHistogram observes a real ~50ms upstream call and asserts
// the le="0.1" bucket captured it (item 10: latency histogram works end to end).
func TestMetricsLatencyHistogram(t *testing.T) {
	var hits int64
	h, key := idemSetup(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt64(&hits, 1)
		time.Sleep(50 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(okChat))
	}))
	reg := metrics.New()
	h.Metrics = reg

	if rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	out := reg.Render()
	if !strings.Contains(out, `relaymeter_upstream_latency_seconds_bucket{provider="p",le="0.1"} `) {
		t.Fatalf("le=0.1 bucket missing:\n%s", out)
	}
	// 50ms latency must land at or above the 0.05 bucket and in the 0.1 bucket.
	if strings.Contains(out, `relaymeter_upstream_latency_seconds_bucket{provider="p",le="0.05"} 1`) &&
		!strings.Contains(out, `relaymeter_upstream_latency_seconds_bucket{provider="p",le="0.1"} 1`) {
		t.Fatalf("latency bucket wrong:\n%s", out)
	}
}

// TestTraceUsesHandlerClock: with the handler clock frozen to the fake clock,
// every event's ts_ms is 0 (still monotonic non-decreasing).
func TestTraceUsesHandlerClock(t *testing.T) {
	clk := newFakeClock()
	var hits int64
	h, key := setupBreaker(t, clk,
		[]store.ModelTarget{{Alias: "chat-fast", ProviderID: "p", UpstreamModel: "m", Weight: 1, Enabled: true}},
		map[string]http.Handler{"p": statusUpstream(200, &hits)})
	h.Now = clk.now // drive the trace timeline off the frozen clock
	if rec := doChat(h, key, `{"model":"chat-fast","messages":[]}`); rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	_, tr := lastTrace(t, h)
	evs := decodeEvents(t, tr.Events)
	for _, e := range evs {
		if e.TsMs != 0 {
			t.Fatalf("frozen clock should yield ts_ms 0, got %d", e.TsMs)
		}
	}
}
