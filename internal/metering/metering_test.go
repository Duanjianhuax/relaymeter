package metering

import (
	"testing"

	"github.com/Duanjianhuax/relaymeter/internal/provider"
)

func TestComputeFromUsage(t *testing.T) {
	prices := Prices{InputPer1M: 0.27, OutputPer1M: 1.10}
	c := Compute(nil, nil, provider.Usage{PromptTokens: 1_000_000, CompletionTokens: 1_000_000}, prices)
	want := 0.27 + 1.10
	if diff := c.USD - want; diff > 1e-9 || diff < -1e-9 {
		t.Fatalf("USD = %v, want %v", c.USD, want)
	}
	if c.Estimated {
		t.Fatal("should not be estimated when usage present")
	}
}

func TestComputeEstimatesWhenUsageMissing(t *testing.T) {
	req := []byte(`{"messages":[{"role":"user","content":"hello world"}]}`)
	resp := []byte(`{"choices":[{"message":{"content":"你好世界"}}]}`)
	c := Compute(req, resp, provider.Usage{Estimated: true}, Prices{InputPer1M: 1, OutputPer1M: 1})
	if !c.Estimated {
		t.Fatal("expected estimated=true")
	}
	if c.PromptTokens == 0 || c.CompletionTokens == 0 {
		t.Fatalf("expected non-zero estimates, got %+v", c)
	}
	// CJK counts as 1 token each: 4 chars -> 4 tokens.
	if c.CompletionTokens != 4 {
		t.Fatalf("completion estimate = %d, want 4", c.CompletionTokens)
	}
}

func TestRound6(t *testing.T) {
	if got := round6(0.0000001234); got != 0 {
		t.Fatalf("round6 = %v", got)
	}
	if got := round6(0.0000125); got != 0.000013 {
		t.Fatalf("round6 = %v", got)
	}
}
