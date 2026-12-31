package proxy

import (
	"errors"
	"sync"
	"time"
)

// Circuit-breaker tunables (M3-2). Counted per attempt (not per request): a
// request that fails three times adds three to the streak.
const (
	breakerThreshold = 5                // consecutive faults to open
	breakerOpenFor   = 30 * time.Second // how long a broken provider is skipped
)

// Two circuit-open sentinels, because the four-value status vocabulary must
// tell "did we touch the upstream?" apart:
//   - errCircuitOpen: nothing was attempted (every candidate skipped before any
//     upstream call). The request is a gateway rejection -> status 'error'.
//   - errCircuitOpenMid: the breaker opened mid-request, after at least one
//     upstream call had already failed. Upstream WAS touched -> status 'failed'.
var (
	errCircuitOpen    = errors.New("circuit_open")
	errCircuitOpenMid = errors.New("circuit_open_midrequest")
)

type breakerState int

const (
	breakerClosed breakerState = iota
	breakerOpen
	breakerHalfOpen
)

// breaker is a per-provider circuit breaker. All state transitions happen
// inside Acquire/Report based on the injected clock — there is no background
// ticker, so tests can fast-forward time instead of sleeping.
type breaker struct {
	mu         sync.Mutex
	now        func() time.Time
	state      breakerState
	failStreak int
	until      time.Time // when an open breaker becomes half-open
	probing    bool      // a half-open probe is in flight
}

// available is a read-only check used to build the candidate list: it reports
// whether the provider could take a request now, WITHOUT consuming a probe.
func (b *breaker) available() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case breakerClosed:
		return true
	case breakerOpen:
		return !b.now().Before(b.until) // eligible for a probe once the window elapses
	case breakerHalfOpen:
		return !b.probing
	}
	return false
}

// acquire reserves the right to make one attempt. It drives the open→half-open
// transition and lets exactly one concurrent caller hold the probe slot.
func (b *breaker) acquire() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	switch b.state {
	case breakerClosed:
		return true
	case breakerOpen:
		if now.Before(b.until) {
			return false
		}
		b.state = breakerHalfOpen
		b.probing = true
		return true
	case breakerHalfOpen:
		if b.probing {
			return false
		}
		b.probing = true
		return true
	}
	return false
}

// success records a healthy outcome: close the breaker, clear the streak, and
// release any half-open probe slot.
func (b *breaker) success() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = breakerClosed
	b.failStreak = 0
	b.probing = false
}

// neutral records an outcome that says nothing about upstream health (a 429 or
// a non-auth 4xx): it neither opens nor closes the breaker and does not touch
// the streak. It only releases a half-open probe slot so the next request may
// probe again.
func (b *breaker) neutral() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.probing = false
}

// failure records an upstream fault: it increments the streak and, past the
// threshold (or on a failed half-open probe), opens the breaker for another
// full window.
func (b *breaker) failure() {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	if b.state == breakerHalfOpen {
		// The probe failed: re-open for a fresh window.
		b.state = breakerOpen
		b.until = now.Add(breakerOpenFor)
		b.probing = false
		b.failStreak++
		return
	}
	b.failStreak++
	if b.state == breakerClosed && b.failStreak >= breakerThreshold {
		b.state = breakerOpen
		b.until = now.Add(breakerOpenFor)
	}
}

// Breakers is the process-wide registry of per-provider breakers.
type Breakers struct {
	mu  sync.Mutex
	now func() time.Time
	m   map[string]*breaker
}

// NewBreakers builds a registry. now may be nil (defaults to time.Now); it is
// the single clock shared by every breaker, so tests can fast-forward once.
func NewBreakers(now func() time.Time) *Breakers {
	if now == nil {
		now = time.Now
	}
	return &Breakers{now: now, m: map[string]*breaker{}}
}

func (bs *Breakers) get(id string) *breaker {
	bs.mu.Lock()
	defer bs.mu.Unlock()
	b := bs.m[id]
	if b == nil {
		b = &breaker{now: bs.now, state: breakerClosed}
		bs.m[id] = b
	}
	return b
}

// Available reports whether provider id could serve a request now (read-only).
func (bs *Breakers) Available(id string) bool { return bs.get(id).available() }

// Acquire reserves one attempt against provider id.
func (bs *Breakers) Acquire(id string) bool { return bs.get(id).acquire() }

// MarkSuccess records a healthy attempt outcome for provider id.
func (bs *Breakers) MarkSuccess(id string) { bs.get(id).success() }

// MarkNeutral records an attempt outcome that says nothing about upstream
// health (429 / non-auth 4xx); it never opens the breaker.
func (bs *Breakers) MarkNeutral(id string) { bs.get(id).neutral() }

// MarkFailure records an upstream fault for provider id (caller has already
// confirmed breakerFault).
func (bs *Breakers) MarkFailure(id string) { bs.get(id).failure() }

// Open reports whether provider id is currently open (rejecting) — i.e. it has
// been opened and its window has not yet elapsed. Used to detect a breaker that
// opened mid-request so the loop can stop hitting it.
func (bs *Breakers) Open(id string) bool {
	b := bs.get(id)
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state == breakerOpen && b.now().Before(b.until)
}
