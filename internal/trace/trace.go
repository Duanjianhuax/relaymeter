// Package trace builds the per-request event timeline written to traces.events.
// Events are accumulated in a Builder during the request and rendered once at
// the end; the future web console (M4) renders them as a timeline, so the field
// names and order are frozen here.
package trace

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

// Event is one timeline entry. Field order is the JSON order (ts_ms, type,
// provider, detail) — M4 depends on it.
type Event struct {
	TsMs     int    `json:"ts_ms"`
	Type     string `json:"type"`
	Provider string `json:"provider"`
	Detail   string `json:"detail"`
}

// Caps. A request stores at most MaxEvents entries (including a trailing
// "truncated" marker) and at most maxBytes of JSON.
const (
	MaxEvents      = 64
	maxBytes       = 32 << 10
	maxDetailRunes = 120
	previewRunes   = 200
	unknownProv    = "unknown"
)

// Builder accumulates a request's events. It is not safe for concurrent use; a
// single request goroutine owns it.
type Builder struct {
	start     time.Time
	now       func() time.Time
	events    []Event
	size      int // running JSON-size estimate
	truncated bool
	lastTs    int
}

// New starts a timeline at start, using now for event timestamps (injectable so
// tests are deterministic).
func New(start time.Time, now func() time.Time) *Builder {
	if now == nil {
		now = time.Now
	}
	return &Builder{start: start, now: now}
}

// Append records one event. Empty provider becomes "unknown" (never a blank
// label). Detail is clipped to 120 runes with newlines flattened. Once either
// cap is reached, further appends are dropped and a "truncated" marker will be
// appended by Events — nothing is silently lost.
func (b *Builder) Append(typ, provider, detail string) {
	if b.truncated {
		return
	}
	if len(b.events) >= MaxEvents-1 {
		b.truncated = true
		return
	}
	if provider == "" {
		provider = unknownProv
	}
	detail = clipDetail(detail)
	ts := int(b.now().Sub(b.start).Milliseconds())
	if ts < b.lastTs {
		ts = b.lastTs // monotonic non-decreasing
	}
	ev := Event{TsMs: ts, Type: typ, Provider: provider, Detail: detail}
	// Size guard: a single event is roughly len(fields)+json overhead.
	approx := len(provider) + len(detail) + 48
	if b.size+approx > maxBytes {
		b.truncated = true
		return
	}
	b.size += approx
	b.lastTs = ts
	b.events = append(b.events, ev)
}

// Events returns the final timeline, adding a trailing "truncated" marker if a
// cap was hit. The slice is a copy, safe to marshal.
func (b *Builder) Events() []Event {
	if !b.truncated {
		return b.events
	}
	out := make([]Event, len(b.events), len(b.events)+1)
	copy(out, b.events)
	ts := b.lastTs
	out = append(out, Event{
		TsMs:     ts,
		Type:     "truncated",
		Provider: unknownProv,
		Detail:   "events capped at 64",
	})
	return out
}

// JSON renders the timeline as a compact JSON array.
func (b *Builder) JSON() string {
	evs := b.Events()
	if evs == nil {
		evs = []Event{}
	}
	raw, err := json.Marshal(evs)
	if err != nil {
		return "[]"
	}
	return string(raw)
}

// Len returns the number of stored events (excluding a pending truncated
// marker).
func (b *Builder) Len() int { return len(b.events) }

func clipDetail(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	if utf8.RuneCountInString(s) <= maxDetailRunes {
		return s
	}
	r := []rune(s)
	return string(r[:maxDetailRunes])
}

// Preview truncates body to 200 runes (not bytes) so a multi-byte rune is never
// cut in half. No ellipsis is appended — M4 shows the preview verbatim.
func Preview(body []byte) string {
	if utf8.RuneCount(body) <= previewRunes {
		return string(body)
	}
	r := []rune(string(body))
	return string(r[:previewRunes])
}

// SHA256Hex is the lowercase hex sha256 of body.
func SHA256Hex(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}
