package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// defaultMaxTokens satisfies Anthropic's required max_tokens when the client
// omits it (OpenAI treats it as optional).
const defaultMaxTokens = 1024

// anthropicVersion is the Messages API version header value.
const anthropicVersion = "2023-06-01"

// Anthropic adapts the Messages API (POST /v1/messages). The wire shapes differ
// from OpenAI in both directions: the request needs system extracted to a
// top-level field and max_tokens filled, the non-stream response is a list of
// content blocks, and the stream is a sequence of typed events
// (message_start / content_block_delta / message_delta / message_stop) rather
// than per-frame choices[].delta. This adapter translates both directions into
// the OpenAI shapes the gateway (and its OpenAI-SDK clients) expect.
type Anthropic struct {
	BaseURL string // e.g. https://api.anthropic.com
	APIKey  string
	HTTP    *http.Client
}

// NewAnthropic builds an Anthropic adapter.
func NewAnthropic(baseURL, apiKey string) *Anthropic {
	return &Anthropic{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		HTTP:    defaultHTTPClient(),
	}
}

func (a *Anthropic) endpoint() string {
	if strings.HasSuffix(a.BaseURL, "/messages") {
		return a.BaseURL
	}
	return a.BaseURL + "/v1/messages"
}

func (a *Anthropic) newRequest(ctx context.Context, body []byte, stream bool) (*http.Request, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, a.endpoint(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if stream {
		httpReq.Header.Set("Accept", "text/event-stream")
	}
	httpReq.Header.Set("x-api-key", a.APIKey)
	httpReq.Header.Set("anthropic-version", anthropicVersion)
	return httpReq, nil
}

func (a *Anthropic) Complete(ctx context.Context, req ChatRequest) (*CompleteResult, error) {
	ctx, cancel := context.WithTimeout(ctx, totalBudget)
	defer cancel()

	body, err := anthropicRequest(req, false)
	if err != nil {
		return nil, err
	}
	httpReq, err := a.newRequest(ctx, body, false)
	if err != nil {
		return nil, err
	}
	resp, err := a.HTTP.Do(httpReq)
	if err != nil {
		return nil, classifyTransport(ctx, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, classifyTransport(ctx, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &UpstreamError{
			Status: resp.StatusCode,
			Kind:   kindForStatus(resp.StatusCode),
			Body:   respBody,
			Msg:    fmt.Sprintf("upstream %d", resp.StatusCode),
		}
	}

	out, usage, err := anthropicResponse(respBody, req.Model)
	if err != nil {
		return nil, err
	}
	return &CompleteResult{Body: out, Usage: usage}, nil
}

func (a *Anthropic) Stream(ctx context.Context, req ChatRequest) (StreamSession, error) {
	ctx, cancel := context.WithCancel(ctx)

	body, err := anthropicRequest(req, true)
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq, err := a.newRequest(ctx, body, true)
	if err != nil {
		cancel()
		return nil, err
	}
	resp, err := a.HTTP.Do(httpReq)
	if err != nil {
		cancel()
		return nil, classifyTransport(ctx, err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		b, _ := readAll(resp.Body)
		resp.Body.Close()
		cancel()
		return nil, &UpstreamError{
			Status: resp.StatusCode,
			Kind:   kindForStatus(resp.StatusCode),
			Body:   b,
			Msg:    fmt.Sprintf("upstream %d", resp.StatusCode),
		}
	}

	return &anthropicSession{
		ctx:     ctx,
		cancel:  cancel,
		resp:    resp,
		reader:  bufio.NewReaderSize(resp.Body, 32<<10),
		model:   req.Model,
		id:      "chatcmpl-anthropic",
		created: time.Now().Unix(),
	}, nil
}

// --- request translation (OpenAI → Anthropic) ---

type openAIMsg struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type openAIReq struct {
	Model       string          `json:"model"`
	Messages    []openAIMsg     `json:"messages"`
	MaxTokens   int             `json:"max_tokens"`
	Temperature *float64        `json:"temperature"`
	TopP        *float64        `json:"top_p"`
	Stop        json.RawMessage `json:"stop"`
}

type anthropicMsg struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

type anthropicReq struct {
	Model         string         `json:"model"`
	MaxTokens     int            `json:"max_tokens"`
	System        string         `json:"system,omitempty"`
	Messages      []anthropicMsg `json:"messages"`
	Temperature   *float64       `json:"temperature,omitempty"`
	TopP          *float64       `json:"top_p,omitempty"`
	StopSequences []string       `json:"stop_sequences,omitempty"`
	Stream        bool           `json:"stream,omitempty"`
}

// anthropicRequest converts an OpenAI-shaped request body into an Anthropic
// Messages request for the given upstream model.
func anthropicRequest(req ChatRequest, stream bool) ([]byte, error) {
	var in openAIReq
	if err := json.Unmarshal(req.Raw, &in); err != nil {
		return nil, fmt.Errorf("request body is not a JSON object: %w", err)
	}

	out := anthropicReq{
		Model:       req.UpstreamMod,
		MaxTokens:   in.MaxTokens,
		Temperature: in.Temperature,
		TopP:        in.TopP,
		Stream:      stream,
	}
	if out.MaxTokens <= 0 {
		out.MaxTokens = defaultMaxTokens
	}

	// Stop: OpenAI accepts a string or an array of strings.
	out.StopSequences = parseStop(in.Stop)

	var system []string
	for _, m := range in.Messages {
		if m.Role == "system" {
			if txt := contentText(m.Content); txt != "" {
				system = append(system, txt)
			}
			continue
		}
		content, err := anthropicContent(m.Content)
		if err != nil {
			return nil, err
		}
		out.Messages = append(out.Messages, anthropicMsg{Role: m.Role, Content: content})
	}
	out.System = strings.Join(system, "\n\n")

	if len(out.Messages) == 0 {
		return nil, fmt.Errorf("anthropic: request has no user/assistant messages")
	}
	return json.Marshal(out)
}

// anthropicContent translates an OpenAI content value (string or array of
// parts) into the Anthropic content value (string or array of text blocks).
func anthropicContent(raw json.RawMessage) (json.RawMessage, error) {
	if len(raw) == 0 {
		return json.RawMessage(`""`), nil
	}
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return raw, nil
	}
	var parts []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err != nil {
		return nil, fmt.Errorf("anthropic: unsupported content shape: %w", err)
	}
	blocks := make([]map[string]string, 0, len(parts))
	for _, p := range parts {
		if p.Type == "text" || p.Type == "" {
			blocks = append(blocks, map[string]string{"type": "text", "text": p.Text})
		}
	}
	out, _ := json.Marshal(blocks)
	return out, nil
}

// contentText flattens a content value to plain text (for the system field).
func contentText(raw json.RawMessage) string {
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return str
	}
	var parts []struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parts); err == nil {
		var b strings.Builder
		for _, p := range parts {
			b.WriteString(p.Text)
		}
		return b.String()
	}
	return string(raw)
}

func parseStop(raw json.RawMessage) []string {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		if s == "" {
			return nil
		}
		return []string{s}
	}
	var arr []string
	if err := json.Unmarshal(raw, &arr); err == nil {
		return arr
	}
	return nil
}

// --- response translation (Anthropic → OpenAI) ---

type anthropicResponseBody struct {
	ID      string `json:"id"`
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	StopReason string `json:"stop_reason"`
	Usage      struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
}

// anthropicResponse turns an Anthropic message into an OpenAI chat.completion.
func anthropicResponse(body []byte, model string) ([]byte, Usage, error) {
	var in anthropicResponseBody
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, Usage{}, fmt.Errorf("anthropic: decode response: %w", err)
	}
	var text strings.Builder
	for _, c := range in.Content {
		if c.Type == "text" {
			text.WriteString(c.Text)
		}
	}

	out := openAICompletion{
		ID:      in.ID,
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   model,
		Choices: []openAIChoice{{
			Index:        0,
			Message:      openAIMessage{Role: "assistant", Content: text.String()},
			FinishReason: mapStopReason(in.StopReason),
		}},
		Usage: openAIUsage{
			PromptTokens:     in.Usage.InputTokens,
			CompletionTokens: in.Usage.OutputTokens,
			TotalTokens:      in.Usage.InputTokens + in.Usage.OutputTokens,
		},
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, Usage{}, err
	}
	return raw, Usage{PromptTokens: in.Usage.InputTokens, CompletionTokens: in.Usage.OutputTokens}, nil
}

type openAIMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type openAIChoice struct {
	Index        int           `json:"index"`
	Message      openAIMessage `json:"message"`
	FinishReason string        `json:"finish_reason"`
}

type openAIUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type openAICompletion struct {
	ID      string         `json:"id"`
	Object  string         `json:"object"`
	Created int64          `json:"created"`
	Model   string         `json:"model"`
	Choices []openAIChoice `json:"choices"`
	Usage   openAIUsage    `json:"usage"`
}

// mapStopReason maps Anthropic stop reasons to OpenAI finish reasons.
//
// tool_use maps to "stop", not "tool_calls": the gateway rejects tool calling on
// non-openai upstreams, so a tool_use stop here can only mean the upstream had
// tools it was not asked for. Reporting "tool_calls" without any tool_calls
// deltas would leave clients waiting on arguments that will never arrive.
func mapStopReason(r string) string {
	switch r {
	case "max_tokens":
		return "length"
	case "stop_sequence", "end_turn", "tool_use":
		return "stop"
	default:
		return "stop"
	}
}

// --- streaming session (Anthropic events → OpenAI frames) ---

type anthropicSession struct {
	ctx    context.Context
	cancel context.CancelFunc
	resp   *http.Response
	reader *bufio.Reader

	model   string
	id      string
	created int64

	promptTokens int
	outputTokens int
	gotPrompt    bool
	gotOutput    bool
	stopReason   string

	completionText strings.Builder
	pending        []StreamEvent
}

// anthropicEvent is the subset of a Messages stream event we act on.
type anthropicEvent struct {
	Type    string `json:"type"`
	Message struct {
		ID    string `json:"id"`
		Usage struct {
			InputTokens int `json:"input_tokens"`
		} `json:"usage"`
	} `json:"message"`
	Index        int `json:"index"`
	ContentBlock struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content_block"`
	Delta struct {
		Type       string `json:"type"`
		Text       string `json:"text"`
		StopReason string `json:"stop_reason"`
	} `json:"delta"`
	Usage struct {
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func (s *anthropicSession) Next() (StreamEvent, error) {
	if err := s.ctx.Err(); err != nil {
		return StreamEvent{}, err
	}
	for {
		if len(s.pending) > 0 {
			ev := s.pending[0]
			s.pending = s.pending[1:]
			return ev, nil
		}

		data, err := s.readEvent()
		if err != nil {
			return StreamEvent{}, err
		}
		if len(data) == 0 {
			continue // comment / keep-alive
		}

		var ev anthropicEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			continue // tolerate unknown frame shapes
		}

		switch ev.Type {
		case "message_start":
			if ev.Message.ID != "" {
				s.id = ev.Message.ID
			}
			s.promptTokens = ev.Message.Usage.InputTokens
			s.gotPrompt = true
			return s.chunkEvent(openAIChunk{
				ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
				Choices: []chunkChoice{{Index: 0, Delta: chunkDelta{Role: "assistant"}}},
			}), nil

		case "content_block_start":
			if ev.ContentBlock.Text != "" {
				s.completionText.WriteString(ev.ContentBlock.Text)
				return s.textEvent(ev.ContentBlock.Text), nil
			}
			continue

		case "content_block_delta":
			if ev.Delta.Type == "text_delta" && ev.Delta.Text != "" {
				s.completionText.WriteString(ev.Delta.Text)
				return s.textEvent(ev.Delta.Text), nil
			}
			continue

		case "message_delta":
			s.outputTokens = ev.Usage.OutputTokens
			s.gotOutput = true
			if ev.Delta.StopReason != "" {
				s.stopReason = ev.Delta.StopReason
			}
			continue

		case "message_stop":
			s.pending = append(s.pending, s.finishFrames()...)
			continue

		case "error":
			return s.errorEvent(ev.Error.Message), nil
		}
		// ping and other event types: ignore.
	}
}

func (s *anthropicSession) textEvent(text string) StreamEvent {
	return s.chunkEvent(openAIChunk{
		ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
		Choices: []chunkChoice{{Index: 0, Delta: chunkDelta{Content: text}}},
	})
}

// finishFrames emits the terminal OpenAI chunks: a finish_reason chunk, a
// usage chunk (empty choices), then the [DONE] sentinel.
func (s *anthropicSession) finishFrames() []StreamEvent {
	fr := mapStopReason(s.stopReason)
	finish := openAIChunk{
		ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
		Choices: []chunkChoice{{Index: 0, Delta: chunkDelta{}, FinishReason: &fr}},
	}
	usage := openAIChunk{
		ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
		Choices: []chunkChoice{},
		Usage: &chunkUsage{
			PromptTokens:     s.promptTokens,
			CompletionTokens: s.outputTokens,
			TotalTokens:      s.promptTokens + s.outputTokens,
		},
	}
	return []StreamEvent{
		s.chunkEvent(finish),
		s.chunkEvent(usage),
		{Raw: []byte("data: [DONE]\n\n"), Data: []byte("[DONE]"), Done: true},
	}
}

func (s *anthropicSession) errorEvent(msg string) StreamEvent {
	if msg == "" {
		msg = "upstream stream error"
	}
	payload, _ := json.Marshal(map[string]any{
		"error": map[string]any{"message": msg, "type": "relaymeter_error", "code": "upstream_stream_error"},
	})
	raw := append([]byte("data: "), payload...)
	raw = append(raw, []byte("\n\n")...)
	return StreamEvent{Raw: raw, Data: payload, HasError: true}
}

// chunkEvent JSON-encodes an OpenAI chunk and wraps it as an SSE frame.
func (s *anthropicSession) chunkEvent(c openAIChunk) StreamEvent {
	payload, _ := json.Marshal(c)
	raw := append([]byte("data: "), payload...)
	raw = append(raw, []byte("\n\n")...)
	return StreamEvent{Raw: raw, Data: payload}
}

// readEvent reads one SSE event's data lines up to the blank-line separator.
func (s *anthropicSession) readEvent() ([]byte, error) {
	var data bytes.Buffer
	for {
		line, err := s.reader.ReadString('\n')
		trimmed := strings.TrimRight(line, "\r\n")
		if strings.HasPrefix(trimmed, "data:") {
			p := strings.TrimPrefix(trimmed, "data:")
			p = strings.TrimPrefix(p, " ")
			if data.Len() > 0 {
				data.WriteByte('\n')
			}
			data.WriteString(p)
		}
		if trimmed == "" && data.Len() > 0 {
			return data.Bytes(), nil
		}
		if err != nil {
			if data.Len() > 0 {
				return data.Bytes(), nil
			}
			return nil, err
		}
	}
}

func (s *anthropicSession) Usage() Usage {
	if s.gotPrompt && s.gotOutput {
		return Usage{PromptTokens: s.promptTokens, CompletionTokens: s.outputTokens}
	}
	return Usage{Estimated: true}
}

func (s *anthropicSession) CompletionText() string { return s.completionText.String() }

func (s *anthropicSession) Close() error {
	s.cancel()
	if s.resp != nil && s.resp.Body != nil {
		return s.resp.Body.Close()
	}
	return nil
}

// OpenAI chunk shapes used by the streaming translation.
type chunkDelta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

type chunkChoice struct {
	Index        int        `json:"index"`
	Delta        chunkDelta `json:"delta"`
	FinishReason *string    `json:"finish_reason"`
}

type chunkUsage struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	TotalTokens      int `json:"total_tokens"`
}

type openAIChunk struct {
	ID      string        `json:"id"`
	Object  string        `json:"object"`
	Created int64         `json:"created"`
	Model   string        `json:"model"`
	Choices []chunkChoice `json:"choices"`
	Usage   *chunkUsage   `json:"usage,omitempty"`
}
