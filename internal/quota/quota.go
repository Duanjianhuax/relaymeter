// Package quota enforces per-key rate limits (RPM) and daily spend budgets.
//
// Design (single-instance, M2b): RPM uses an in-memory 60s sliding window per
// key; the daily budget seeds from the requests table (SUM(cost_usd) for the
// current natural day) on first use each day, then accrues in memory as
// requests complete. Every recorded request — including incomplete/failed ones
// with non-zero consumed cost — is charged, so the budget reflects real spend.
package quota

import (
	"context"
	"sync"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// Code values surfaced to the client (mapped to HTTP 429).
const (
	CodeRateLimited   = "rate_limited"
	CodeQuotaExceeded = "quota_exceeded"
)

// Error is a typed rejection returned by Allow.
type Error struct{ Code string }

func (e *Error) Error() string { return e.Code }

// CostSource is the minimal store surface the limiter needs. Kept tiny so the
// limiter is trivial to fake in tests.
type CostSource interface {
	SumCostSince(ctx context.Context, keyID string, since time.Time) (float64, error)
}

// Limiter enforces RPM + daily budget per API key.
type Limiter struct {
	src CostSource
	now func() time.Time

	mu      sync.Mutex
	windows map[string][]time.Time // keyID -> allowed request timestamps (last 60s)
	spent   map[string]float64     // keyID -> accrued cost today
	day     map[string]string      // keyID -> "YYYY-MM-DD" the spent value belongs to
}

// New builds a Limiter. now may be nil (defaults to time.Now).
func New(src CostSource, now func() time.Time) *Limiter {
	if now == nil {
		now = time.Now
	}
	return &Limiter{
		src:     src,
		now:     now,
		windows: map[string][]time.Time{},
		spent:   map[string]float64{},
		day:     map[string]string{},
	}
}

const windowSeconds = 60

// Allow checks RPM and budget for key. On success it records the request in the
// RPM window and returns nil. On rejection it returns *Error with a Code.
func (l *Limiter) Allow(ctx context.Context, key store.APIKey) error {
	now := l.now()

	l.mu.Lock()
	defer l.mu.Unlock()

	// --- RPM sliding window ---
	w := prune(l.windows[key.ID], now.Add(-windowSeconds*time.Second))
	if key.RPMLimit > 0 && len(w) >= key.RPMLimit {
		l.windows[key.ID] = w
		return &Error{Code: CodeRateLimited}
	}

	// --- Daily budget ---
	day := now.Format("2006-01-02")
	if l.day[key.ID] != day {
		// First touch today: seed from the DB so a restart mid-day is correct.
		start := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
		sum, err := l.src.SumCostSince(ctx, key.ID, start)
		if err != nil {
			// Fail open on a metrics read error rather than block traffic, but
			// still count the request toward the RPM window: budget depends on
			// the DB, RPM does not. Dropping the window entry would disable
			// rate limiting for the whole duration of the read failure.
			l.windows[key.ID] = append(w, now)
			return nil
		}
		l.spent[key.ID] = sum
		l.day[key.ID] = day
	}
	if key.DailyBudgetUSD > 0 && l.spent[key.ID] >= key.DailyBudgetUSD {
		l.windows[key.ID] = w
		return &Error{Code: CodeQuotaExceeded}
	}

	// Allowed: record in the window.
	l.windows[key.ID] = append(w, now)
	return nil
}

// Charge accrues cost for a completed request (ok / failed / incomplete alike).
func (l *Limiter) Charge(keyID string, cost float64) {
	if cost <= 0 {
		return
	}
	l.mu.Lock()
	l.spent[keyID] += cost
	l.mu.Unlock()
}

// prune drops timestamps older than cutoff (keeps order; append-only slice).
func prune(ts []time.Time, cutoff time.Time) []time.Time {
	i := 0
	for i < len(ts) && ts[i].Before(cutoff) {
		i++
	}
	if i == 0 {
		return ts
	}
	return ts[i:]
}
