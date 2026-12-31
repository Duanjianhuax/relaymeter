package proxy

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/provider"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// Retry budget and backoff (M3-1). One client request may make at most
// maxAttempts upstream calls in total — first try, same-provider retries, and
// cross-provider failover all draw from this one budget.
const (
	maxAttempts   = 3
	backoffFirst  = 200 * time.Millisecond
	backoffSecond = 600 * time.Millisecond
)

// retryable reports whether an error is worth another upstream call — a retry
// on the same provider or a failover to the next one. It answers "is trying
// again potentially useful?", NOT "did the upstream break?" (that is
// breakerFault). True for transient / result-unknown failures: connection
// errors, timeouts, 5xx, and 429. Client-facing 4xx (including an upstream
// 401/403 — a bad provider key), gateway-side errors, and a client cancel are
// not retried.
func retryable(err error) bool {
	var ue *provider.UpstreamError
	if !errors.As(err, &ue) {
		return false
	}
	switch ue.Kind {
	case provider.ErrTimeout, provider.ErrConn, provider.ErrUpstream5xx, provider.ErrRateLimited:
		return true
	}
	return false
}

// breakerFault reports whether an error should count against the provider's
// circuit breaker (T2). This is a deliberately different question from
// retryable: 429 means WE are over quota on that key, not that the upstream is
// unhealthy, so it never opens the breaker. An upstream 401/403 DOES — the
// provider's own credential is broken and the channel should be tripped fast.
func breakerFault(err error) bool {
	var ue *provider.UpstreamError
	if !errors.As(err, &ue) {
		return false
	}
	switch ue.Kind {
	case provider.ErrTimeout, provider.ErrConn, provider.ErrUpstream5xx:
		return true
	case provider.ErrUpstream4xx:
		return ue.Status == 401 || ue.Status == 403
	}
	return false
}

// errKindName gives a short, trace-friendly label for a failover event.
func errKindName(err error) string {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		switch ue.Kind {
		case provider.ErrTimeout:
			return "timeout"
		case provider.ErrConn:
			return "conn_error"
		case provider.ErrUpstream5xx:
			return "upstream_5xx"
		case provider.ErrRateLimited:
			return "rate_limited"
		case provider.ErrUpstream4xx:
			return "upstream_4xx"
		}
	}
	return "error"
}

// kindIs reports whether err is an UpstreamError of the given kind.
func kindIs(err error, kind provider.ErrKind) bool {
	var ue *provider.UpstreamError
	return errors.As(err, &ue) && ue.Kind == kind
}

// backoffDelay returns the delay before the retryIndex-th retry (0-based), with
// ±20% jitter. Only two retries exist within the budget, so index 0→200ms and
// index ≥1→600ms.
func backoffDelay(retryIndex int) time.Duration {
	base := backoffFirst
	if retryIndex >= 1 {
		base = backoffSecond
	}
	return time.Duration(float64(base) * (0.8 + 0.4*rand.Float64()))
}

// attemptFunc performs one upstream call to cand, storing any result via its
// closure and returning nil on success.
type attemptFunc func(ctx context.Context, cand router.Candidate) error

// runWithRetry drives up to maxAttempts upstream calls across cands, applying
// the failover/retry rules and backoff:
//   - not retryable (4xx, 401/403, cancel)      → stop, return that error
//   - 429                                       → fail over to the next provider,
//     never retry the same one (it is our quota)
//   - 5xx / timeout / conn                      → fail over to the next provider
//     if one exists, else retry the same one with backoff
//
// Backoff is applied only before a same-provider retry — never before the first
// try and never before a cross-provider failover, where waiting only adds
// latency to a target that is not the failing one.
//
// It returns the last attempted candidate, the retry events (one per retry —
// NOT per attempt — so 3 attempts yields 2 events), and the last error (nil on
// success). retry_count downstream is therefore len(events).
//
// Breaker accounting (when h.Breakers is set) is reported per attempt, not per
// request: a request that fails three times adds three to the streak. Only
// breakerFault errors count toward opening; 429 and non-auth 4xx are neutral;
// a success closes. If the active provider's breaker opens mid-request, the
// loop stops hitting it and returns errCircuitOpen.
func (h *Handler) runWithRetry(ctx context.Context, cands []router.Candidate, attempt attemptFunc) (router.Candidate, []store.RetryEvent, error) {
	events := make([]store.RetryEvent, 0, maxAttempts-1)
	var lastCand router.Candidate
	var lastErr error
	total := 0
	ci := 0
	prevProvider := ""

	for total < maxAttempts && ci < len(cands) {
		if total > 0 && ctx.Err() != nil {
			break // client went away; retrying would burn tokens for nothing
		}
		cand := cands[ci]
		if h.Breakers != nil && !h.Breakers.Acquire(cand.Provider.ID) {
			// This provider is open (or a half-open probe is in flight): skip it.
			ci++
			continue
		}
		if total > 0 && cand.Provider.ID == prevProvider {
			h.sleep(backoffDelay(total - 1))
		}
		start := h.now()
		err := attempt(ctx, cand)
		total++
		lastCand = cand

		if err == nil {
			if h.Breakers != nil {
				h.Breakers.MarkSuccess(cand.Provider.ID)
			}
			if total > 1 {
				events = append(events, store.RetryEvent{
					Attempt: len(events) + 1, Provider: cand.Provider.ID,
					ElapsedMs: elapsedMs(start, h.now()), Outcome: "ok",
				})
			}
			return cand, events, nil
		}
		lastErr = err
		if total > 1 {
			events = append(events, store.RetryEvent{
				Attempt: len(events) + 1, Provider: cand.Provider.ID,
				Error: errKindName(err), ElapsedMs: elapsedMs(start, h.now()), Outcome: "failed",
			})
		}
		h.Log.Warn("upstream attempt failed", "provider", cand.Provider.ID, "kind", errKindName(err))

		if h.Breakers != nil {
			if breakerFault(err) {
				h.Breakers.MarkFailure(cand.Provider.ID)
				if h.Breakers.Open(cand.Provider.ID) {
					// The breaker opened on this attempt, after an upstream call
					// already failed: report the distinct mid-request case.
					return cand, events, errCircuitOpenMid
				}
			} else {
				h.Breakers.MarkNeutral(cand.Provider.ID)
			}
		}

		if !retryable(err) {
			break
		}
		prevProvider = cand.Provider.ID
		if kindIs(err, provider.ErrRateLimited) {
			// 429 is our quota on this key: fail over to a different upstream,
			// never retry the same one. With no other candidate, surface the 429
			// to the client so it backs off — do not burn budget re-hitting it.
			if ci+1 < len(cands) {
				ci++
				continue
			}
			break
		}
		// 5xx / timeout / conn: fail over to the next provider if one exists,
		// else retry the same one (backoff applied at the top of the next loop).
		if ci+1 < len(cands) {
			ci++
		}
	}
	if total == 0 {
		// Every candidate was skipped by the breaker: either all were open by the
		// time we tried, or a concurrent request had already taken the single
		// half-open probe slot. Nothing was attempted, so signal circuit-open —
		// returning a nil error here would hand callers a nil result to deref.
		return router.Candidate{}, events, errCircuitOpen
	}
	return lastCand, events, lastErr
}
