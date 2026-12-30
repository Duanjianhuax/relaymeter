package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Duanjianhuax/relaymeter/internal/store"
)

// sseUpstream is a fake OpenAI-compatible streaming upstream. It records the
// request body it received (to assert stream_options injection) and streams the
// given frames, optionally withholding the trailing [DONE].
type sseUpstream struct {
	gotBody chan []byte
	frames  []string
}

func newSSEUpstream(t *testing.T, frames []string) (*httptest.Server, *sseUpstream) {
	t.Helper()
	u := &sseUpstream{gotBody: make(chan []byte, 1), frames: frames}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer up-key" {
			t.Errorf("bad auth: %q", r.Header.Get("Authorization"))
		}
		body := make([]byte, r.ContentLength)
		_, _ = r.Body.Read(body)
		if len(body) == 0 {
			body, _ = readAllLimited(r)
		}
		select {
		case u.gotBody <- body:
		default:
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		for i, f := range frames {
			// A small gap between frames makes ttfb/total measurable and
			// mirrors a real stream (frames don't all land in the same ms).
			if i == 0 {
				time.Sleep(3 * time.Millisecond)
			} else {
				time.Sleep(2 * time.Millisecond)
			}
			_, _ = w.Write([]byte(f))
			fl.Flush()
		}
	}))
	return srv, u
}

func readAllLimited(r *http.Request) ([]byte, error) {
	var b strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := r.Body.Read(buf)
		b.Write(buf[:n])
		if err != nil {
			return []byte(b.String()), nil
		}
	}
}

const (
	frame1    = "data: {\"choices\":[{\"delta\":{\"content\":\"Hel\"}}]}\n\n"
	frame2    = "data: {\"choices\":[{\"delta\":{\"content\":\"lo\"}}]}\n\n"
	frame3    = "data: {\"choices\":[{\"delta\":{\"content\":\"!\"}}],\"usage\":{\"prompt_tokens\":7,\"completion_tokens\":3}}\n\n"
	frameDone = "data: [DONE]\n\n"
)

func doStream(h *Handler, key, body string) *httptest.ResponseRecorder {
	mux := http.NewServeMux()
	h.Routes(mux)
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestStreamOrderedAndDoneAppended(t *testing.T) {
	srv, up := newSSEUpstream(t, []string{frame1, frame2, frame3}) // NO [DONE] from upstream
	defer srv.Close()
	h, key := setup(t, srv.URL)

	rec := doStream(h, key, `{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type=%q", ct)
	}
	got := rec.Body.String()
	// Frames arrive in order.
	i1 := strings.Index(got, `"Hel"`)
	i2 := strings.Index(got, `"lo"`)
	i3 := strings.Index(got, `"!"`)
	if !(i1 >= 0 && i1 < i2 && i2 < i3) {
		t.Fatalf("frames out of order: %q", got)
	}
	// [DONE] is appended because upstream omitted it.
	if !strings.Contains(got, "data: [DONE]") {
		t.Fatalf("missing appended [DONE]: %q", got)
	}

	// stream_options.include_usage was injected into the upstream request.
	select {
	case b := <-up.gotBody:
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		so, ok := m["stream_options"].(map[string]any)
		if !ok || so["include_usage"] != true {
			t.Fatalf("stream_options.include_usage not injected: %s", string(b))
		}
		if m["model"] != "up-model" {
			t.Fatalf("model not rewritten: %v", m["model"])
		}
	case <-time.After(time.Second):
		t.Fatal("upstream never received request body")
	}

	// Usage from the final frame must be metered, estimated=false.
	row := onlyRequest(t, h)
	if row.PromptTokens != 7 || row.CompletionTokens != 3 {
		t.Fatalf("usage not metered: %+v", row)
	}
	if row.Estimated {
		t.Fatal("should not be estimated when usage present")
	}
	if row.TTFBMs <= 0 || row.TotalMs < row.TTFBMs {
		t.Fatalf("ttfb/total wrong: ttfb=%d total=%d", row.TTFBMs, row.TotalMs)
	}
	if row.Status != "ok" {
		t.Fatalf("status=%q", row.Status)
	}
}

func TestStreamUsageMissingIsEstimated(t *testing.T) {
	srv, _ := newSSEUpstream(t, []string{frame1, frame2, frameDone}) // no usage frame
	defer srv.Close()
	h, key := setup(t, srv.URL)

	rec := doStream(h, key, `{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
	row := onlyRequest(t, h)
	if !row.Estimated {
		t.Fatal("expected estimated=true when upstream omits usage")
	}
	if row.CostUSD <= 0 {
		t.Fatalf("expected non-zero estimated cost, got %v", row.CostUSD)
	}
}

// TestStreamClientDisconnect verifies that when the client cancels mid-stream,
// the request is recorded as incomplete and still carries consumed cost. Uses a
// real gateway HTTP server (not ResponseRecorder) so canceling the client
// context cancels the request context the same way a real disconnect would.
func TestStreamClientDisconnect(t *testing.T) {
	// Upstream streams one frame, then blocks until its context is canceled.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fl := w.(http.Flusher)
		_, _ = w.Write([]byte(frame1))
		fl.Flush()
		<-r.Context().Done() // proxy cancels this when the client goes away
	}))
	defer srv.Close()
	h, key := setup(t, srv.URL)

	gw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mux := http.NewServeMux()
		h.Routes(mux)
		mux.ServeHTTP(w, r)
	}))
	defer gw.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Authorization", "Bearer "+key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	// Read the first frame so the proxy has emitted something, then cancel.
	buf := make([]byte, 64)
	_, _ = resp.Body.Read(buf)
	cancel()
	_ = resp.Body.Close()

	// The record is written after the handler returns; poll briefly.
	var row store.RequestRow
	waitFor(t, func() bool {
		rows, _ := h.Store.ListRequests(context.Background(), 10)
		if len(rows) == 1 {
			row = rows[0]
			return true
		}
		return false
	})
	if row.Status != "incomplete" {
		t.Fatalf("status=%q, want incomplete", row.Status)
	}
	if row.ErrorCode != "client_disconnected" {
		t.Fatalf("error_code=%q", row.ErrorCode)
	}
}

// TestStreamUpstreamMidStreamError verifies that an upstream abruptly closing
// its body after some frames yields status=failed and an in-stream error frame
// for the client.
func TestStreamUpstreamMidStreamError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("no hijacker")
			return
		}
		conn, bw, err := hj.Hijack()
		if err != nil {
			t.Errorf("hijack: %v", err)
			return
		}
		// Hand-write a chunked SSE response, then close abruptly (no terminal
		// chunk / no [DONE]) → the client sees an unexpected-EOF read error.
		_, _ = bw.WriteString("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n")
		_, _ = bw.WriteString("34\r\n" + frame1 + "\r\n") // 0x34 = 52 bytes ≈ frame1
		_ = bw.Flush()
		_ = conn.Close()
	}))
	defer srv.Close()
	h, key := setup(t, srv.URL)

	rec := doStream(h, key, `{"model":"chat-fast","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	if !strings.Contains(rec.Body.String(), `"error"`) {
		t.Fatalf("expected in-stream error frame, got: %q", rec.Body.String())
	}
	row := onlyRequest(t, h)
	if row.Status != "failed" {
		t.Fatalf("status=%q, want failed", row.Status)
	}
	if row.ErrorCode == "" {
		t.Fatal("expected error_code set")
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met within timeout")
}

func TestDeleteStreamNotSupported(t *testing.T) {
	// Regression: the M1 501 placeholder must be gone.
	srv, _ := newSSEUpstream(t, []string{frameDone})
	defer srv.Close()
	h, key := setup(t, srv.URL)
	rec := doStream(h, key, `{"model":"chat-fast","stream":true,"messages":[]}`)
	if strings.Contains(rec.Body.String(), "stream_not_supported") {
		t.Fatal("stream_not_supported branch should be removed")
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
}

func onlyRequest(t *testing.T, h *Handler) store.RequestRow {
	t.Helper()
	rows, err := h.Store.ListRequests(context.Background(), 10)
	if err != nil {
		t.Fatalf("list requests: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("want 1 request row, got %d", len(rows))
	}
	return rows[0]
}
