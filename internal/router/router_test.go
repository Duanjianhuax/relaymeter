package router

import (
	"context"
	"testing"

	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// newRouter builds a Router over a temp store with the given targets.
func newRouter(t *testing.T, alias string, targets []store.ModelTarget) *Router {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(ctx, t.TempDir()+"/r.db")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	if err := st.UpsertModel(ctx, store.Model{Alias: alias, InputPrice: 1, OutputPrice: 1, Enabled: true}); err != nil {
		t.Fatalf("model: %v", err)
	}
	for _, tg := range targets {
		if err := st.UpsertProvider(ctx, store.Provider{
			ID: tg.ProviderID, Name: tg.ProviderID, Type: "openai", BaseURL: "http://x",
			APIKeyEnc: []byte("x"), Weight: 1, Enabled: true,
		}); err != nil {
			t.Fatalf("provider %s: %v", tg.ProviderID, err)
		}
		if err := st.UpsertModelTarget(ctx, tg); err != nil {
			t.Fatalf("target: %v", err)
		}
	}
	return New(st)
}

// countPicks resolves N times and tallies which provider became primary.
func countPicks(t *testing.T, r *Router, alias string, n int) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for i := 0; i < n; i++ {
		cands, err := r.Resolve(context.Background(), alias)
		if err != nil {
			t.Fatalf("resolve: %v", err)
		}
		counts[cands[0].Provider.ID]++
	}
	return counts
}

// TestWeighted1to1 verifies smooth weighted round-robin distributes ~50/50 over
// 100 picks (spec M2b: n=100, each side within 30%–70%). SWRR is near-exact, so
// this should be 50/50 exactly.
func TestWeighted1to1(t *testing.T) {
	r := newRouter(t, "chat-fast", []store.ModelTarget{
		{Alias: "chat-fast", ProviderID: "pa", UpstreamModel: "m", Weight: 1, Enabled: true},
		{Alias: "chat-fast", ProviderID: "pb", UpstreamModel: "m", Weight: 1, Enabled: true},
	})
	got := countPicks(t, r, "chat-fast", 100)
	a, b := got["pa"], got["pb"]
	if a+b != 100 {
		t.Fatalf("picks total = %d, want 100", a+b)
	}
	if a < 30 || a > 70 || b < 30 || b > 70 {
		t.Fatalf("weight 1:1 not within 30–70%%: pa=%d pb=%d", a, b)
	}
	t.Logf("weight 1:1 over 100 → pa=%d pb=%d", a, b)
}

// TestWeighted3to1 verifies a 3:1 weight split lands ~75/25 (within tolerance).
func TestWeighted3to1(t *testing.T) {
	r := newRouter(t, "chat-fast", []store.ModelTarget{
		{Alias: "chat-fast", ProviderID: "pa", UpstreamModel: "m", Weight: 3, Enabled: true},
		{Alias: "chat-fast", ProviderID: "pb", UpstreamModel: "m", Weight: 1, Enabled: true},
	})
	got := countPicks(t, r, "chat-fast", 100)
	a := got["pa"]
	if a < 65 || a > 85 {
		t.Fatalf("weight 3:1 expected ~75%%, got pa=%d pb=%d", a, got["pb"])
	}
	t.Logf("weight 3:1 over 100 → pa=%d pb=%d", a, got["pb"])
}

// TestWeightZeroIsStandby verifies weight==0 never receives normal traffic but
// appears as the failover (second) candidate.
func TestWeightZeroIsStandby(t *testing.T) {
	r := newRouter(t, "chat-fast", []store.ModelTarget{
		{Alias: "chat-fast", ProviderID: "primary", UpstreamModel: "m", Weight: 1, Enabled: true},
		{Alias: "chat-fast", ProviderID: "standby", UpstreamModel: "m", Weight: 0, Enabled: true},
	})
	counts := countPicks(t, r, "chat-fast", 100)
	if counts["primary"] != 100 || counts["standby"] != 0 {
		t.Fatalf("weight=0 must get no normal traffic: %+v", counts)
	}
	cands, err := r.Resolve(context.Background(), "chat-fast")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if len(cands) != 2 || cands[0].Provider.ID != "primary" {
		t.Fatalf("primary must be first: %+v", cands)
	}
	if cands[1].Provider.ID != "standby" {
		t.Fatalf("weight=0 standby must be the failover option: %+v", cands)
	}
}

// TestProviderDisabledSkipped verifies a disabled provider drops out of routing.
func TestProviderDisabledSkipped(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(ctx, t.TempDir()+"/r.db")
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	_ = st.UpsertModel(ctx, store.Model{Alias: "x", InputPrice: 1, OutputPrice: 1, Enabled: true})
	_ = st.UpsertProvider(ctx, store.Provider{ID: "only", Name: "only", Type: "openai", BaseURL: "http://x", APIKeyEnc: []byte("x"), Weight: 1, Enabled: false})
	_ = st.UpsertModelTarget(ctx, store.ModelTarget{Alias: "x", ProviderID: "only", UpstreamModel: "m", Weight: 1, Enabled: true})

	if _, err := New(st).Resolve(ctx, "x"); err == nil {
		t.Fatal("expected ErrUnknownModel when the only provider is disabled")
	}
}
