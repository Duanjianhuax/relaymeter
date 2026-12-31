package proxy

import (
	"context"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/metering"
	"github.com/Duanjianhuax/relaymeter/internal/provider"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// handleStream serves a streaming (SSE) chat completion. It opens the upstream
// stream (failing over across candidates only before any bytes reach the
// client), forwards each frame as it arrives, meters usage as the stream is
// parsed, and records the request even when the client disconnects mid-stream.
func (h *Handler) handleStream(w http.ResponseWriter, r *http.Request, key store.APIKey, reqID, alias string, raw []byte, cands []router.Candidate, start time.Time) {
	// Open a stream, retrying / failing over only before any response bytes are
	// written. Once a session is live we commit to it — no retry after the first
	// frame (see the firstOut guard below).
	var sess provider.StreamSession
	cand, events, openErr := h.runWithRetry(r.Context(), cands, func(ctx context.Context, c router.Candidate) error {
		apiKey, err := h.Sealer.Open(c.Provider.APIKeyEnc)
		if err != nil {
			h.Log.Error("unseal provider key failed", "provider", c.Provider.ID, "err", err)
			return err
		}
		client := provider.NewClient(c.Provider.Type, c.Provider.BaseURL, string(apiKey))
		s, err := client.Stream(ctx, provider.ChatRequest{
			Model:       alias,
			UpstreamMod: c.Target.UpstreamModel,
			Stream:      true,
			Raw:         raw,
		})
		if err == nil {
			sess = s
		}
		return err
	})
	if sess == nil {
		if errors.Is(openErr, errCircuitOpen) || errors.Is(openErr, errCircuitOpenMid) {
			// All skipped (nothing reached the upstream) -> 'error'; opened
			// mid-request (an attempt already failed) -> 'failed'. Both 503.
			status := "error"
			if errors.Is(openErr, errCircuitOpenMid) {
				status = "failed"
			}
			h.recordErr(key, reqID, alias, cand, events, http.StatusServiceUnavailable, status, "circuit_open", start)
			writeCircuitOpen(w, []router.Candidate{cand})
			return
		}
		status, code := statusForErr(openErr)
		h.recordErr(key, reqID, alias, cand, events, status, "failed", code, start)
		writeUpstreamError(w, openErr)
		return
	}
	defer sess.Close()

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "internal_error", "streaming unsupported")
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	var (
		ttfbMs   int
		firstOut bool
		doneSeen bool
		status   = "ok"
		errCode  string
	)

	for {
		ev, rerr := sess.Next()
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			if r.Context().Err() != nil {
				// Client went away mid-stream: keep what we metered so far.
				status = "incomplete"
				errCode = "client_disconnected"
			} else {
				// Upstream broke after some frames were already sent; the 200 is
				// already on the wire, so inject an in-stream error frame.
				status = "failed"
				errCode = "upstream_stream_error"
				writeStreamError(w, errCode, "upstream stream error")
				flusher.Flush()
			}
			break
		}

		if !firstOut {
			firstOut = true
			ttfbMs = elapsedMs(start, h.now())
		}

		_, _ = w.Write(ev.Raw)
		flusher.Flush()

		if ev.HasError {
			status = "failed"
			errCode = "upstream_stream_error"
		}
		if ev.Done {
			doneSeen = true
			break
		}
	}

	if status == "ok" && !doneSeen {
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	}

	cost := meterStream(raw, sess, cand)
	h.record(key, reqID, alias, store.RequestRow{
		ProviderID:       cand.Provider.ID,
		UpstreamModel:    cand.Target.UpstreamModel,
		HTTPStatus:       http.StatusOK,
		Status:           status,
		Stream:           true,
		PromptTokens:     cost.PromptTokens,
		CompletionTokens: cost.CompletionTokens,
		Estimated:        cost.Estimated,
		CostUSD:          cost.USD,
		TTFBMs:           ttfbMs,
		TotalMs:          elapsedMs(start, h.now()),
		RetryCount:       len(events),
		RetryEvents:      events,
		ErrorCode:        errCode,
		CreatedAt:        start,
	})
}

// meterStream derives cost from the session's accumulated usage, falling back
// to a text-length estimate when the upstream never sent usage.
func meterStream(raw []byte, sess provider.StreamSession, cand router.Candidate) metering.Cost {
	u := sess.Usage()
	p := metering.FromModel(cand.Model)
	if u.Estimated || (u.PromptTokens == 0 && u.CompletionTokens == 0) {
		return metering.EstimateFromText(raw, sess.CompletionText(), p)
	}
	return metering.Compute(raw, nil, u, p)
}

func writeStreamError(w http.ResponseWriter, code, msg string) {
	body := `data: {"error":{"message":"` + msg + `","type":"relaymeter_error","code":"` + code + `"}}` + "\n\n"
	_, _ = w.Write([]byte(body))
}
