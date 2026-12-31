package trace

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestBuilderMonotonicAndTypes(t *testing.T) {
	clk := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cur := clk
	b := New(clk, func() time.Time { return cur })
	b.Append("attempt", "p1", "chat-fast / m")
	cur = cur.Add(210 * time.Millisecond)
	b.Append("retry", "p1", "502 backoff=200ms")
	cur = cur.Add(220 * time.Millisecond)
	b.Append("done", "p1", "ok tokens=312")

	evs := b.Events()
	if len(evs) != 3 {
		t.Fatalf("want 3 events, got %d", len(evs))
	}
	if evs[0].TsMs != 0 || evs[0].Type != "attempt" {
		t.Fatalf("first event wrong: %+v", evs[0])
	}
	for i := 1; i < len(evs); i++ {
		if evs[i].TsMs < evs[i-1].TsMs {
			t.Fatalf("ts_ms not monotonic: %d < %d", evs[i].TsMs, evs[i-1].TsMs)
		}
	}
}

func TestBuilderEmptyProviderBecomesUnknown(t *testing.T) {
	b := New(time.Now(), nil)
	b.Append("attempt", "", "x")
	if b.Events()[0].Provider != "unknown" {
		t.Fatalf("empty provider must become unknown, got %q", b.Events()[0].Provider)
	}
}

func TestBuilderDetailClippedNoNewline(t *testing.T) {
	b := New(time.Now(), nil)
	b.Append("attempt", "p", strings.Repeat("x", 200)+"\ny")
	d := b.Events()[0].Detail
	if utf8.RuneCountInString(d) > maxDetailRunes {
		t.Fatalf("detail not clipped: %d runes", utf8.RuneCountInString(d))
	}
	if strings.ContainsAny(d, "\n\r") {
		t.Fatalf("detail must not contain newlines: %q", d)
	}
}

func TestBuilderTruncationCap(t *testing.T) {
	b := New(time.Now(), nil)
	for i := 0; i < 100; i++ {
		b.Append("attempt", "p", "x")
	}
	evs := b.Events()
	if len(evs) != MaxEvents {
		t.Fatalf("want %d events, got %d", MaxEvents, len(evs))
	}
	last := evs[len(evs)-1]
	if last.Type != "truncated" {
		t.Fatalf("last event should be truncated, got %q", last.Type)
	}
	if last.Provider != "unknown" {
		t.Fatalf("truncated provider should be unknown, got %q", last.Provider)
	}
}

func TestPreviewTruncatesByRune(t *testing.T) {
	// 300 Chinese runes -> 200-rune preview, still valid UTF-8 (no half char).
	body := strings.Repeat("中", 300)
	p := Preview([]byte(body))
	if utf8.RuneCountInString(p) != previewRunes {
		t.Fatalf("want %d runes, got %d", previewRunes, utf8.RuneCountInString(p))
	}
	if !utf8.ValidString(p) {
		t.Fatal("preview must be valid UTF-8 (no half rune)")
	}
}

func TestJSONValid(t *testing.T) {
	b := New(time.Now(), nil)
	b.Append("done", "p1", "ok")
	var out []Event
	if err := json.Unmarshal([]byte(b.JSON()), &out); err != nil {
		t.Fatalf("JSON invalid: %v", err)
	}
	if len(out) != 1 || out[0].Type != "done" {
		t.Fatalf("unexpected: %+v", out)
	}
}
