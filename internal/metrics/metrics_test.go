package metrics

import (
	"strings"
	"testing"
)

func TestRenderAllMetricNames(t *testing.T) {
	r := New()
	r.IncRequest("p1", "chat-fast", "ok")
	r.AddTokens("p1", "prompt", 10)
	r.AddTokens("p1", "completion", 5)
	r.AddCost("p1", "chat-fast", 0.000042)
	r.ObserveLatency("p1", 0.07)
	r.IncReplay()

	out := r.Render()
	for _, name := range []string{
		"relaymeter_requests_total",
		"relaymeter_tokens_total",
		"relaymeter_cost_usd_total",
		"relaymeter_upstream_latency_seconds_bucket",
		"relaymeter_upstream_latency_seconds_sum",
		"relaymeter_upstream_latency_seconds_count",
		"relaymeter_idempotent_replays_total",
	} {
		if !strings.Contains(out, name) {
			t.Fatalf("missing %q in exposition", name)
		}
	}
}

func TestRequestsTotalLabelOrderAndValue(t *testing.T) {
	r := New()
	r.IncRequest("p1", "chat-fast", "ok")
	out := r.Render()
	want := `relaymeter_requests_total{provider="p1",alias="chat-fast",status="ok"} 1`
	if !strings.Contains(out, want) {
		t.Fatalf("missing/wrong line:\n want %q\n in:\n%s", want, out)
	}
}

func TestLatencyBucketAndCostFormat(t *testing.T) {
	r := New()
	r.ObserveLatency("p1", 0.07) // <= 0.1
	r.AddCost("p1", "a", 0.000001)
	r.AddCost("p1", "b", 1.5)
	out := r.Render()
	if !strings.Contains(out, `relaymeter_upstream_latency_seconds_bucket{provider="p1",le="0.1"} 1`) {
		t.Fatalf("0.1 bucket should be 1:\n%s", out)
	}
	if !strings.Contains(out, `relaymeter_upstream_latency_seconds_count{provider="p1"} 1`) {
		t.Fatalf("count should be 1:\n%s", out)
	}
	// cost uses strconv.FormatFloat('g'), which is the canonical form the spec
	// fixed (a normal value renders plainly; a 1.5 total stays "1.5").
	if !strings.Contains(out, `relaymeter_cost_usd_total{provider="p1",alias="b"} 1.5`) {
		t.Fatalf("cost line wrong:\n%s", out)
	}
}

func TestUnknownProviderLabel(t *testing.T) {
	r := New()
	r.IncRequest("", "chat-fast", "error")
	if !strings.Contains(r.Render(), `provider="unknown"`) {
		t.Fatal("empty provider must render as \"unknown\"")
	}
}
