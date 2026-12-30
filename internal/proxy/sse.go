package proxy

import (
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/metering"
	"github.com/Duanjianhuax/relaymeter/internal/provider"
	"github.com/Duanjianhuax/relaymeter/internal/router"
	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// handleStream serves a streaming (SSE) chat completion. It forwards each
// upstream frame to the client as it arrives, meters usage as the stream is
// parsed, and records the request even when the client disconnects mid-stream.
func (h *Handler) handleStream(w http.ResponseWriter, r *http.Request, key store.APIKey, reqID, alias string, raw []byte, cand router.Candidate, start time.Time) {
	apiKey, err := h.Sealer.Open(cand.Provider.APIKeyEnc)
	if err != nil {
		h.Log.Error("unseal provider key failed", "provider", cand.Provider.ID, "err", err)
		writeErr(w, http.StatusInternalServerError, "internal_error", "provider key error")
		return
	}
	client := provider.NewOpenAICompat(cand.Provider.BaseURL, string(apiKey))

	sess, err := client.Stream(r.Context(), provider.ChatRequest{
		Model:       alias,
		UpstreamMod: cand.Model.UpstreamModel,
		Stream:      true,
		Raw:         raw,
	})
	if err != nil {
		h.recordErr(key, reqID, alias, cand, httpStatusFor(err), errCodeFor(err), true, start)
		writeUpstreamError(w, err)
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
		UpstreamModel:    cand.Model.UpstreamModel,
		HTTPStatus:       http.StatusOK,
		Status:           status,
		Stream:           true,
		PromptTokens:     cost.PromptTokens,
		CompletionTokens: cost.CompletionTokens,
		Estimated:        cost.Estimated,
		CostUSD:          cost.USD,
		TTFBMs:           ttfbMs,
		TotalMs:          elapsedMs(start, h.now()),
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
