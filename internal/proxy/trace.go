package proxy

import (
	"context"

	"github.com/Duanjianhuax/relaymeter/internal/store"
	"github.com/Duanjianhuax/relaymeter/internal/trace"
)

// writeTrace persists a request's timeline + body previews/hashes. It is the
// single place a traces row is written. reqBody/respBody are the raw bytes the
// previews and sha256 are computed over; respBody may be empty for a gateway
// rejection that produced no body to replay.
func (h *Handler) writeTrace(reqID string, tb *trace.Builder, reqBody, respBody []byte) {
	if tb == nil {
		return
	}
	row := traceRowData(reqID, tb, reqBody, respBody)
	if err := h.Store.InsertTrace(context.Background(), row); err != nil {
		h.Log.Error("insert trace failed", "req", reqID, "err", err)
	}
}

// traceRowData builds the TraceRow (separated so it is testable without a DB).
func traceRowData(reqID string, tb *trace.Builder, reqBody, respBody []byte) store.TraceRow {
	return store.TraceRow{
		RequestID:       reqID,
		RequestPreview:  trace.Preview(reqBody),
		RequestSHA256:   trace.SHA256Hex(reqBody),
		ResponsePreview: trace.Preview(respBody),
		ResponseSHA256:  trace.SHA256Hex(respBody),
		Events:          tb.JSON(),
	}
}

// emit records the requests row and, when tb is non-nil, the matching trace.
func (h *Handler) emit(key store.APIKey, reqID, alias string, row store.RequestRow, tb *trace.Builder, reqBody, respBody []byte) {
	h.record(key, reqID, alias, row)
	h.writeTrace(reqID, tb, reqBody, respBody)
}
