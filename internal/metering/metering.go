// Package metering computes token usage (or estimates it) and turns it into a
// USD cost from per-alias prices.
package metering

import (
	"encoding/json"
	"math"
	"unicode/utf8"

	"github.com/Duanjianhuax/relaymeter/internal/provider"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// Cost is the metered result of one request.
type Cost struct {
	PromptTokens     int
	CompletionTokens int
	Estimated        bool
	USD              float64
}

// Prices mirrors the relevant columns of a model alias.
type Prices struct {
	InputPer1M  float64 // USD / 1M input tokens
	OutputPer1M float64 // USD / 1M output tokens
}

// FromModel builds Prices from a stored model row.
func FromModel(m store.Model) Prices {
	return Prices{InputPer1M: m.InputPrice, OutputPer1M: m.OutputPrice}
}

// Compute turns upstream usage into a cost. When usage is missing/estimated it
// falls back to a character-count estimate (~4 chars/token for English + CJK).
func Compute(reqRaw, respRaw []byte, u provider.Usage, p Prices) Cost {
	pt, ct, est := u.PromptTokens, u.CompletionTokens, u.Estimated
	if pt == 0 && ct == 0 {
		// No usable usage at all → estimate both sides from raw bytes.
		pt = approxTokens(extractPromptText(reqRaw))
		ct = approxTokens(extractCompletionText(respRaw))
		est = true
	}
	usd := float64(pt)/1e6*p.InputPer1M + float64(ct)/1e6*p.OutputPer1M
	return Cost{
		PromptTokens:     pt,
		CompletionTokens: ct,
		Estimated:        est,
		USD:              round6(usd),
	}
}

// EstimateFromText builds a Cost when the upstream never returned usage,
// estimating tokens from the prompt bytes and the streamed completion text.
func EstimateFromText(reqRaw []byte, completionText string, p Prices) Cost {
	pt := approxTokens(extractPromptText(reqRaw))
	ct := approxTokens(completionText)
	usd := float64(pt)/1e6*p.InputPer1M + float64(ct)/1e6*p.OutputPer1M
	return Cost{PromptTokens: pt, CompletionTokens: ct, Estimated: true, USD: round6(usd)}
}

func round6(v float64) float64 { return math.Round(v*1e6) / 1e6 }

// approxTokens estimates tokens from text length. CJK chars count ~1 token,
// other runes ~0.25; this is a coarse heuristic and the result is flagged
// estimated=true.
func approxTokens(text string) int {
	cjk, other := 0, 0
	for _, r := range text {
		if isCJK(r) {
			cjk++
		} else {
			other++
		}
	}
	n := cjk + other/4
	if n == 0 && len(text) > 0 {
		n = 1
	}
	return n
}

func isCJK(r rune) bool {
	return (r >= 0x4E00 && r <= 0x9FFF) || // CJK Unified Ideographs
		(r >= 0x3040 && r <= 0x30FF) || // Hiragana/Katakana
		(r >= 0xAC00 && r <= 0xD7A3) // Hangul
}

// extractPromptText pulls user message contents out of an OpenAI-shaped
// request for estimation purposes.
func extractPromptText(raw []byte) string {
	var req struct {
		Messages []struct {
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(raw, &req); err != nil {
		return string(raw)
	}
	var b []byte
	for _, m := range req.Messages {
		b = append(b, flattenContent(m.Content)...)
	}
	return string(b)
}

// extractCompletionText pulls the assistant message content out of an
// OpenAI-shaped response for estimation purposes.
func extractCompletionText(raw []byte) string {
	var resp struct {
		Choices []struct {
			Message struct {
				Content json.RawMessage `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return string(raw)
	}
	var b []byte
	for _, c := range resp.Choices {
		b = append(b, flattenContent(c.Message.Content)...)
	}
	return string(b)
}

// flattenContent handles both a string and an array-of-parts content value.
func flattenContent(raw json.RawMessage) []byte {
	if len(raw) == 0 {
		return nil
	}
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return []byte(str)
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err == nil {
		var b []byte
		for _, p := range parts {
			b = append(b, p.Text...)
		}
		return b
	}
	return raw
}

// RuneLen is an exported helper for tests that assert token heuristics.
func RuneLen(s string) int { return utf8.RuneCountInString(s) }
