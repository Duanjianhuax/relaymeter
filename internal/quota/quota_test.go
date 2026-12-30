package quota

import (
	"context"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// fakeSource returns a fixed spend and records calls.
type fakeSource struct{ sum float64 }

func (f *fakeSource) SumCostSince(context.Context, string, time.Time) (float64, error) {
	return f.sum, nil
}

// errSource always fails the seed read, to exercise the fail-open path.
type errSource struct{}

func (errSource) SumCostSince(context.Context, string, time.Time) (float64, error) {
	return 0, context.DeadlineExceeded
}

// fakeClock is a settable clock for the limiter.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

func TestRPMWindow(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	l := New(&fakeSource{}, clk.now)
	key := store.APIKey{ID: "k1", RPMLimit: 10, DailyBudgetUSD: 100}
	ctx := context.Background()

	// First 10 allowed.
	for i := 0; i < 10; i++ {
		if err := l.Allow(ctx, key); err != nil {
			t.Fatalf("request %d should be allowed: %v", i+1, err)
		}
	}
	// 11th within the same minute is rejected.
	if err := l.Allow(ctx, key); err == nil {
		t.Fatal("11th request should be rate_limited")
	} else if e, ok := err.(*Error); !ok || e.Code != CodeRateLimited {
		t.Fatalf("want rate_limited, got %v", err)
	}

	// Advance past the 60s window: allowed again.
	clk.t = clk.t.Add(61 * time.Second)
	if err := l.Allow(ctx, key); err != nil {
		t.Fatalf("after window should be allowed: %v", err)
	}
}

func TestDailyBudgetSeedAndCharge(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)}
	src := &fakeSource{sum: 0.008} // already spent 0.008 today (seeded from DB)
	l := New(src, clk.now)
	key := store.APIKey{ID: "k1", RPMLimit: 1000, DailyBudgetUSD: 0.01}
	ctx := context.Background()

	// Seed pulls 0.008 (< 0.01) → allowed.
	if err := l.Allow(ctx, key); err != nil {
		t.Fatalf("should be allowed under budget: %v", err)
	}
	// Charge 0.005 → total 0.013 > 0.01 → next rejected as quota_exceeded.
	l.Charge("k1", 0.005)
	if err := l.Allow(ctx, key); err == nil {
		t.Fatal("should be quota_exceeded after crossing budget")
	} else if e, ok := err.(*Error); !ok || e.Code != CodeQuotaExceeded {
		t.Fatalf("want quota_exceeded, got %v", err)
	}
}

func TestFailedRequestsChargeBudgetToo(t *testing.T) {
	// A failed/incomplete request's consumed cost must count toward the budget.
	clk := &fakeClock{t: time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)}
	l := New(&fakeSource{}, clk.now)
	key := store.APIKey{ID: "k1", RPMLimit: 1000, DailyBudgetUSD: 0.01}
	ctx := context.Background()

	_ = l.Allow(ctx, key)
	l.Charge("k1", 0.02) // e.g. a failed request that burned tokens
	if err := l.Allow(ctx, key); err == nil {
		t.Fatal("budget should include failed-request cost")
	}
}

func TestWindowPruningKeepsRecent(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)}
	l := New(&fakeSource{}, clk.now)
	key := store.APIKey{ID: "k1", RPMLimit: 2, DailyBudgetUSD: 100}
	ctx := context.Background()

	_ = l.Allow(ctx, key) // t0
	_ = l.Allow(ctx, key) // t0
	if err := l.Allow(ctx, key); err == nil {
		t.Fatal("3rd within window should be limited")
	}
	// 59s later the first two are still in the window → still limited.
	clk.t = clk.t.Add(59 * time.Second)
	if err := l.Allow(ctx, key); err == nil {
		t.Fatal("still within 60s window, should be limited")
	}
	// 2s later the first two aged out → allowed.
	clk.t = clk.t.Add(2 * time.Second)
	if err := l.Allow(ctx, key); err != nil {
		t.Fatalf("after ageing out, should be allowed: %v", err)
	}
}

// TestFailOpenStillCountsRPM guards the invariant that a DB seed failure fails
// open on the *budget* but still counts the request in the RPM window. Dropping
// the entry would disable rate limiting for the entire duration of the outage.
func TestFailOpenStillCountsRPM(t *testing.T) {
	clk := &fakeClock{t: time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)}
	l := New(errSource{}, clk.now)
	key := store.APIKey{ID: "k1", RPMLimit: 2, DailyBudgetUSD: 100}
	ctx := context.Background()

	// Seed read fails every time → budget check is skipped (fail open), but RPM
	// must still be enforced: two pass, the third is rate_limited.
	if err := l.Allow(ctx, key); err != nil {
		t.Fatalf("1st should fail open and pass: %v", err)
	}
	if err := l.Allow(ctx, key); err != nil {
		t.Fatalf("2nd should fail open and pass: %v", err)
	}
	if err := l.Allow(ctx, key); err == nil {
		t.Fatal("3rd must be rate_limited even while seed fails: RPM must still count")
	} else if e, ok := err.(*Error); !ok || e.Code != CodeRateLimited {
		t.Fatalf("want rate_limited, got %v", err)
	}
}
