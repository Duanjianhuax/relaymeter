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

// TestAnthropicRequestTranslation checks the OpenAI→Anthropic request rewrite:
// system extracted to the top-level field, max_tokens defaulted, model set to
// the upstream name, and content passed as text.
func TestAnthropicRequestTranslation(t *testing.T) {
	raw := []byte(`{
		"model":"ignored",
		"messages":[
			{"role":"system","content":"be terse"},
			{"role":"user","content":"hi"}
		]
	}`)
	body, err := anthropicRequest(ChatRequest{Model: "alias", UpstreamMod: "claude-3-haiku", Raw: raw}, false)
	if err != nil {
		t.Fatalf("request translation: %v", err)
	}
	var got struct {
		Model     string `json:"model"`
		MaxTokens int    `json:"max_tokens"`
		System    string `json:"system"`
		Stream    bool   `json:"stream"`
		Messages  []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got.Model != "claude-3-haiku" {
		t.Errorf("model = %q, want upstream name", got.Model)
	}
	if got.MaxTokens != defaultMaxTokens {
		t.Errorf("max_tokens = %d, want default %d", got.MaxTokens, defaultMaxTokens)
	}
	if got.System != "be terse" {
		t.Errorf("system = %q, want extracted", got.System)
	}
	if got.Stream {
		t.Error("stream should be false for non-stream request")
	}
	if len(got.Messages) != 1 || got.Messages[0].Role != "user" {
		t.Fatalf("messages = %+v, want single user message (system removed)", got.Messages)
	}
}

// TestAnthropicCompleteTranslation fakes an Anthropic /v1/messages endpoint and
// asserts the adapter turns the response into an OpenAI chat.completion.
func TestAnthropicCompleteTranslation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("x-api-key"); got != "test-key" {
			t.Errorf("x-api-key = %q", got)
		}
		if got := r.Header.Get("anthropic-version"); got != anthropicVersion {
			t.Errorf("anthropic-version = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{
			"id":"msg_1",
			"type":"message",
			"role":"assistant",
			"content":[{"type":"text","text":"hello there"}],
			"stop_reason":"end_turn",
			"usage":{"input_tokens":12,"output_tokens":7}
		}`)
	}))
	defer srv.Close()

	a := NewAnthropic(srv.URL, "test-key")
	res, err := a.Complete(context.Background(), ChatRequest{
		Model:       "alias",
		UpstreamMod: "claude-3-haiku",
		Raw:         []byte(`{"messages":[{"role":"user","content":"hi"}]}`),
	})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	var got struct {
		Object  string `json:"object"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Role    string `json:"role"`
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
		t.Fatalf("unmarshal openai response: %v", err)
	}
	if got.Object != "chat.completion" {
		t.Errorf("object = %q", got.Object)
	}
	if len(got.Choices) != 1 || got.Choices[0].Message.Content != "hello there" {
		t.Fatalf("content not translated: %+v", got.Choices)
	}
	if got.Choices[0].FinishReason != "stop" {
		t.Errorf("finish_reason = %q, want stop", got.Choices[0].FinishReason)
	}
	if res.Usage.PromptTokens != 12 || res.Usage.CompletionTokens != 7 {
		t.Errorf("usage = %+v, want 12/7", res.Usage)
	}
	if got.Usage.PromptTokens != 12 || got.Usage.CompletionTokens != 7 || got.Usage.TotalTokens != 19 {
		t.Errorf("openai usage block = %+v", got.Usage)
	}
}

// TestAnthropicStreamTranslation fakes an Anthropic typed-event stream and
// asserts the adapter emits OpenAI-shaped chunk frames, assembles usage from
// message_start + message_delta, and terminates with [DONE].
func TestAnthropicStreamTranslation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fl := w.(http.Flusher)

		write := func(event, data string) {
			io.WriteString(w, "event: "+event+"\n")
			io.WriteString(w, "data: "+data+"\n\n")
			fl.Flush()
		}

		write("message_start", `{"type":"message_start","message":{"id":"msg_1","usage":{"input_tokens":10}}}`)
		write("content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`)
		write("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}`)
		write("content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":", world"}}`)
		write("content_block_stop", `{"type":"content_block_stop","index":0}`)
		write("message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`)
		write("message_stop", `{"type":"message_stop"}`)
	}))
	defer srv.Close()

	a := NewAnthropic(srv.URL, "k")
	sess, err := a.Stream(context.Background(), ChatRequest{
		Model:       "alias",
		UpstreamMod: "claude-3-haiku",
		Stream:      true,
		Raw:         []byte(`{"messages":[{"role":"user","content":"hi"}],"stream":true}`),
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
		// Every non-DONE frame we emit must be a valid OpenAI-shaped JSON chunk.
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
			t.Fatalf("frame is not a JSON chunk: %q: %v", ev.Data, err)
		}
		if chunk.Object != "chat.completion.chunk" {
			t.Errorf("chunk object = %q", chunk.Object)
		}
		for _, c := range chunk.Choices {
			text.WriteString(c.Delta.Content)
			if c.FinishReason != nil && *c.FinishReason == "stop" {
				sawFinish = true
			}
		}
		if chunk.Usage != nil {
			sawUsage = true
			if chunk.Usage.PromptTokens != 10 || chunk.Usage.CompletionTokens != 5 {
				t.Errorf("usage chunk = %+v, want 10/5", chunk.Usage)
			}
		}
	}
	if !done {
		t.Error("stream did not terminate with [DONE]")
	}
	if got := text.String(); got != "Hello, world" {
		t.Errorf("streamed text = %q, want %q", got, "Hello, world")
	}
	if !sawUsage {
		t.Error("no usage chunk emitted")
	}
	if !sawFinish {
		t.Error("no finish_reason=stop chunk emitted")
	}
	if u := sess.Usage(); u.Estimated || u.PromptTokens != 10 || u.CompletionTokens != 5 {
		t.Errorf("session usage = %+v, want 10/5 non-estimated", u)
	}
	if got := sess.CompletionText(); got != "Hello, world" {
		t.Errorf("CompletionText = %q", got)
	}
}

// TestAnthropicStreamError verifies an Anthropic error event is surfaced as a
// HasError frame (so the proxy can mark the request failed).
func TestAnthropicStreamError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, `event: error`+"\n")
		io.WriteString(w, `data: {"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}`+"\n\n")
		w.(http.Flusher).Flush()
	}))
	defer srv.Close()

	a := NewAnthropic(srv.URL, "k")
	sess, err := a.Stream(context.Background(), ChatRequest{
		Model: "alias", UpstreamMod: "claude-3-haiku", Stream: true,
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
		t.Errorf("event should be flagged HasError, got %q", ev.Data)
	}
}

// TestFactorySelectsAnthropic ensures the factory returns an Anthropic adapter
// for type "anthropic" and the OpenAI-compatible one otherwise.
func TestFactorySelectsAnthropic(t *testing.T) {
	if _, ok := NewClient("anthropic", "http://x", "k").(*Anthropic); !ok {
		t.Error("type anthropic should yield *Anthropic")
	}
	if _, ok := NewClient("openai", "http://x", "k").(*OpenAICompat); !ok {
		t.Error("type openai should yield *OpenAICompat")
	}
	if _, ok := NewClient("", "http://x", "k").(*OpenAICompat); !ok {
		t.Error("empty type should fall back to *OpenAICompat")
	}
}
