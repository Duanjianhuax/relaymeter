package provider

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestDashScopeRequestTranslation checks the OpenAI→DashScope nested rewrite:
// messages under input, params under parameters, model set to the upstream name.
func TestDashScopeRequestTranslation(t *testing.T) {
	raw := []byte(`{"messages":[{"role":"user","content":"hi"}],"max_tokens":256}`)
	body, err := dashscopeRequest(ChatRequest{Model: "alias", UpstreamMod: "qwen-plus", Raw: raw}, false)
	if err != nil {
		t.Fatalf("request translation: %v", err)
	}
	var got struct {
		Model string `json:"model"`
		Input struct {
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		} `json:"input"`
		Parameters struct {
			ResultFormat string `json:"result_format"`
			Stream       bool   `json:"stream"`
			MaxTokens    int    `json:"max_tokens"`
		} `json:"parameters"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Model != "qwen-plus" {
		t.Errorf("model = %q", got.Model)
	}
	if len(got.Input.Messages) != 1 || got.Input.Messages[0].Content != "hi" {
		t.Errorf("input.messages not nested correctly: %+v", got.Input.Messages)
	}
	if got.Parameters.ResultFormat != "message" {
		t.Errorf("result_format = %q, want message", got.Parameters.ResultFormat)
	}
	if got.Parameters.MaxTokens != 256 {
		t.Errorf("max_tokens = %d, want 256", got.Parameters.MaxTokens)
	}
	if got.Parameters.Stream {
		t.Error("stream should be false")
	}
}

// TestDashScopeCompleteTranslation fakes a native DashScope endpoint and asserts
// the response is turned into an OpenAI chat.completion.
func TestDashScopeCompleteTranslation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer test-key" {
			t.Errorf("Authorization = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{
			"output":{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":"hi there"}}]},
			"usage":{"input_tokens":8,"output_tokens":3,"total_tokens":11},
			"request_id":"req_1"
		}`)
	}))
	defer srv.Close()

	d := NewDashScope(srv.URL, "test-key")
	res, err := d.Complete(context.Background(), ChatRequest{
		Model: "alias", UpstreamMod: "qwen-plus",
		Raw: []byte(`{"messages":[{"role":"user","content":"hi"}]}`),
	})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	var got struct {
		Object  string `json:"object"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(res.Body, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Object != "chat.completion" || got.Choices[0].Message.Content != "hi there" {
		t.Errorf("not translated: %+v", got)
	}
	if got.Choices[0].FinishReason != "stop" {
		t.Errorf("finish_reason = %q", got.Choices[0].FinishReason)
	}
	if res.Usage.PromptTokens != 8 || res.Usage.CompletionTokens != 3 {
		t.Errorf("usage = %+v", res.Usage)
	}
}

// TestDashScopeStreamTranslation fakes a native SSE stream (incremental_output,
// cumulative usage, no [DONE]) and asserts OpenAI chunk frames, a synthesized
// terminal finish/usage/DONE, and assembled session usage.
func TestDashScopeStreamTranslation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-DashScope-SSE") != "enable" {
			t.Errorf("missing X-DashScope-SSE header")
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)
		w2 := func(data string) {
			io.WriteString(w, "data: "+data+"\n\n")
			fl.Flush()
		}
		w2(`{"output":{"choices":[{"finish_reason":"null","message":{"role":"assistant","content":"Hello"}}]},"usage":{"input_tokens":6,"output_tokens":1}}`)
		w2(`{"output":{"choices":[{"finish_reason":"null","message":{"role":"assistant","content":", there"}}]},"usage":{"input_tokens":6,"output_tokens":3}}`)
		w2(`{"output":{"choices":[{"finish_reason":"stop","message":{"role":"assistant","content":""}}]},"usage":{"input_tokens":6,"output_tokens":4}}`)
	}))
	defer srv.Close()

	d := NewDashScope(srv.URL, "k")
	sess, err := d.Stream(context.Background(), ChatRequest{
		Model: "alias", UpstreamMod: "qwen-plus", Stream: true,
		Raw: []byte(`{"messages":[{"role":"user","content":"hi"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer sess.Close()

	var (
		text      strings.Builder
		done      bool
		sawUsage  bool
		sawFinish bool
	)
	for {
		ev, err := sess.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		if ev.Done {
			done = true
			break
		}
		var chunk struct {
			Object  string `json:"object"`
			Choices []struct {
				Delta struct {
					Content string `json:"content"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(ev.Data, &chunk); err != nil {
			t.Fatalf("frame not a JSON chunk: %q: %v", ev.Data, err)
		}
		for _, c := range chunk.Choices {
			text.WriteString(c.Delta.Content)
			if c.FinishReason != nil && *c.FinishReason == "stop" {
				sawFinish = true
			}
		}
		if chunk.Usage != nil {
			sawUsage = true
			if chunk.Usage.PromptTokens != 6 || chunk.Usage.CompletionTokens != 4 {
				t.Errorf("usage chunk = %+v", chunk.Usage)
			}
		}
	}
	if !done {
		t.Error("stream did not terminate with [DONE]")
	}
	if got := text.String(); got != "Hello, there" {
		t.Errorf("streamed text = %q, want %q", got, "Hello, there")
	}
	if !sawFinish || !sawUsage {
		t.Errorf("missing finish(%v)/usage(%v) frames", sawFinish, sawUsage)
	}
	if u := sess.Usage(); u.Estimated || u.PromptTokens != 6 || u.CompletionTokens != 4 {
		t.Errorf("session usage = %+v, want 6/4", u)
	}
}

// TestDashScopeStreamError verifies an error-coded frame surfaces as HasError.
func TestDashScopeStreamError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `data: {"code":"Throttling","message":"rate limited","output":{"choices":[]}}`+"\n\n")
		w.(http.Flusher).Flush()
	}))
	defer srv.Close()

	d := NewDashScope(srv.URL, "k")
	sess, err := d.Stream(context.Background(), ChatRequest{
		Model: "alias", UpstreamMod: "qwen-plus", Stream: true,
		Raw: []byte(`{"messages":[{"role":"user","content":"hi"}],"stream":true}`),
	})
	if err != nil {
		t.Fatalf("Stream: %v", err)
	}
	defer sess.Close()

	ev, err := sess.Next()
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	if !ev.HasError {
		t.Errorf("error frame should set HasError, got %q", ev.Data)
	}
}

// TestFactorySelectsDashScope confirms the factory routes type "dashscope".
func TestFactorySelectsDashScope(t *testing.T) {
	if _, ok := NewClient("dashscope", "http://x", "k").(*DashScope); !ok {
		t.Error("type dashscope should yield *DashScope")
	}
}

// TestMapDashScopeFinish locks the finish_reason translation: a tool_calls stop
// maps to "stop" (never "tool_calls", since tools are not forwarded here), the
// non-terminal "null" is suppressed, and length passes through.
func TestMapDashScopeFinish(t *testing.T) {
	cases := map[string]string{
		"stop":       "stop",
		"tool_calls": "stop", // must NOT surface tool_calls without deltas
		"length":     "length",
		"null":       "",
		"none":       "",
		"":           "",
	}
	for in, want := range cases {
		if got := mapDashScopeFinish(in); got != want {
			t.Errorf("mapDashScopeFinish(%q) = %q, want %q", in, got, want)
		}
	}
}
