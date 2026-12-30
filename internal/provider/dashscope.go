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

// dashscopeMaxTokens is DashScope's default output cap when the client omits it.
const dashscopeMaxTokens = 1500

// DashScope adapts Alibaba Cloud's native generation API
// (POST /api/v1/services/aigc/text-generation/generation). Its wire shape is
// not OpenAI's: input and parameters are nested, content lives under
// output.choices[].message, and the stream is a sequence of result frames with
// cumulative usage and no [DONE] sentinel. This adapter translates both
// directions into the OpenAI shapes the gateway and its clients expect.
//
// Providers that expose DashScope's OpenAI "compatible mode" should use the
// openai type with base_url .../compatible-mode instead; this is the native one.
type DashScope struct {
	BaseURL string // e.g. https://dashscope.aliyuncs.com
	APIKey  string
	HTTP    *http.Client
}

// NewDashScope builds a native DashScope adapter.
func NewDashScope(baseURL, apiKey string) *DashScope {
	return &DashScope{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		HTTP:    defaultHTTPClient(),
	}
}

func (d *DashScope) endpoint() string {
	if strings.HasSuffix(d.BaseURL, "/generation") {
		return d.BaseURL
	}
	return d.BaseURL + "/api/v1/services/aigc/text-generation/generation"
}

func (d *DashScope) newRequest(ctx context.Context, body []byte, stream bool) (*http.Request, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, d.endpoint(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Authorization", "Bearer "+d.APIKey)
	if stream {
		httpReq.Header.Set("Accept", "text/event-stream")
		httpReq.Header.Set("X-DashScope-SSE", "enable")
	}
	return httpReq, nil
}

func (d *DashScope) Complete(ctx context.Context, req ChatRequest) (*CompleteResult, error) {
	ctx, cancel := context.WithTimeout(ctx, totalBudget)
	defer cancel()

	body, err := dashscopeRequest(req, false)
	if err != nil {
		return nil, err
	}
	httpReq, err := d.newRequest(ctx, body, false)
	if err != nil {
		return nil, err
	}
	resp, err := d.HTTP.Do(httpReq)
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

	out, usage, err := dashscopeResponse(respBody, req.Model)
	if err != nil {
		return nil, err
	}
	return &CompleteResult{Body: out, Usage: usage}, nil
}

func (d *DashScope) Stream(ctx context.Context, req ChatRequest) (StreamSession, error) {
	ctx, cancel := context.WithCancel(ctx)

	body, err := dashscopeRequest(req, true)
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq, err := d.newRequest(ctx, body, true)
	if err != nil {
		cancel()
		return nil, err
	}
	resp, err := d.HTTP.Do(httpReq)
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

	return &dashscopeSession{
		ctx:     ctx,
		cancel:  cancel,
		resp:    resp,
		reader:  bufio.NewReaderSize(resp.Body, 32<<10),
		model:   req.Model,
		id:      "chatcmpl-dashscope",
		created: time.Now().Unix(),
	}, nil
}

// --- request translation (OpenAI → DashScope native) ---

type dashscopeReq struct {
	Model      string          `json:"model"`
	Input      dashscopeInput  `json:"input"`
	Parameters dashscopeParams `json:"parameters"`
}

type dashscopeInput struct {
	Messages []openAIMsg `json:"messages"`
}

type dashscopeParams struct {
	ResultFormat      string   `json:"result_format"`
	Stream            bool     `json:"stream"`
	IncrementalOutput bool     `json:"incremental_output"`
	MaxTokens         int      `json:"max_tokens,omitempty"`
	Temperature       *float64 `json:"temperature,omitempty"`
	TopP              *float64 `json:"top_p,omitempty"`
}

func dashscopeRequest(req ChatRequest, stream bool) ([]byte, error) {
	var in openAIReq
	if err := json.Unmarshal(req.Raw, &in); err != nil {
		return nil, fmt.Errorf("request body is not a JSON object: %w", err)
	}
	if len(in.Messages) == 0 {
		return nil, fmt.Errorf("dashscope: request has no messages")
	}
	out := dashscopeReq{
		Model: req.UpstreamMod,
		Input: dashscopeInput{Messages: in.Messages},
		Parameters: dashscopeParams{
			ResultFormat:      "message",
			Stream:            stream,
			IncrementalOutput: stream, // only meaningful when streaming
			MaxTokens:         in.MaxTokens,
			Temperature:       in.Temperature,
			TopP:              in.TopP,
		},
	}
	if out.Parameters.MaxTokens <= 0 {
		out.Parameters.MaxTokens = 0 // let DashScope apply its own default
	}
	return json.Marshal(out)
}

// --- response translation (DashScope → OpenAI) ---

type dashscopeChoice struct {
	FinishReason string `json:"finish_reason"`
	Message      struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"message"`
}

type dashscopeOutput struct {
	Choices []dashscopeChoice `json:"choices"`
}

type dashscopeUsage struct {
	InputTokens  int `json:"input_tokens"`
	OutputTokens int `json:"output_tokens"`
	TotalTokens  int `json:"total_tokens"`
}

type dashscopeResp struct {
	Output    dashscopeOutput `json:"output"`
	Usage     dashscopeUsage  `json:"usage"`
	RequestID string          `json:"request_id"`
	Code      string          `json:"code"`
	Message   string          `json:"message"`
}

func dashscopeResponse(body []byte, model string) ([]byte, Usage, error) {
	var in dashscopeResp
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, Usage{}, fmt.Errorf("dashscope: decode response: %w", err)
	}
	if len(in.Output.Choices) == 0 {
		msg := in.Message
		if msg == "" {
			msg = "dashscope: upstream returned no choices"
		}
		return nil, Usage{}, &UpstreamError{Status: http.StatusBadGateway, Kind: ErrUpstream5xx, Body: body, Msg: msg}
	}
	c := in.Output.Choices[0]
	out := openAICompletion{
		ID:      nonzeroOr(in.RequestID, "chatcmpl-dashscope"),
		Object:  "chat.completion",
		Created: time.Now().Unix(),
		Model:   model,
		Choices: []openAIChoice{{
			Index:        0,
			Message:      openAIMessage{Role: "assistant", Content: c.Message.Content},
			FinishReason: mapDashScopeFinish(c.FinishReason),
		}},
		Usage: openAIUsage{
			PromptTokens:     in.Usage.InputTokens,
			CompletionTokens: in.Usage.OutputTokens,
			TotalTokens:      in.Usage.TotalTokens,
		},
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, Usage{}, err
	}
	return raw, Usage{PromptTokens: in.Usage.InputTokens, CompletionTokens: in.Usage.OutputTokens}, nil
}

// mapDashScopeFinish normalizes DashScope's finish_reason (which is sometimes
// the literal string "null" for non-terminal frames) to an OpenAI value.
//
// tool_calls maps to "stop", not "tool_calls": the gateway rejects tool calling
// on this adapter, so a tool_calls stop can only mean the upstream had tools it
// was not asked for. Reporting "tool_calls" with no tool_calls deltas would leave
// clients waiting on arguments that never arrive (same reasoning as anthropic).
func mapDashScopeFinish(r string) string {
	switch r {
	case "length":
		return "length"
	case "", "null", "none":
		return ""
	default: // "stop", "tool_calls", and anything else terminal
		return "stop"
	}
}

func nonzeroOr(s, def string) string {
	if s != "" {
		return s
	}
	return def
}

// --- streaming session (DashScope frames → OpenAI chunks) ---

type dashscopeSession struct {
	ctx    context.Context
	cancel context.CancelFunc
	resp   *http.Response
	reader *bufio.Reader

	model   string
	id      string
	created int64

	promptTokens int
	outputTokens int
	gotUsage     bool
	stopReason   string

	completionText strings.Builder
	pending        []StreamEvent
	finalized      bool
}

func (s *dashscopeSession) Next() (StreamEvent, error) {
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
			if err == io.EOF {
				// DashScope streams have no [DONE]; the connection just ends.
				// Synthesize the terminal finish/usage/[DONE] frames once.
				if !s.finalized {
					s.pending = append(s.pending, s.finishFrames()...)
					continue
				}
			}
			return StreamEvent{}, err
		}
		if len(data) == 0 {
			continue
		}

		var in dashscopeResp
		if err := json.Unmarshal(data, &in); err != nil {
			continue // tolerate non-JSON comments/pings
		}
		if in.Code != "" && len(in.Output.Choices) == 0 {
			return s.errorEvent(in.Message), nil
		}
		if len(in.Output.Choices) == 0 {
			continue
		}

		c := in.Output.Choices[0]
		if in.Usage.InputTokens != 0 || in.Usage.OutputTokens != 0 {
			s.promptTokens = in.Usage.InputTokens
			s.outputTokens = in.Usage.OutputTokens
			s.gotUsage = true
		}
		if c.Message.Content != "" {
			s.completionText.WriteString(c.Message.Content)
			s.pending = append(s.pending, s.textEvent(c.Message.Content))
		}
		if fr := mapDashScopeFinish(c.FinishReason); fr != "" {
			s.stopReason = fr
			s.pending = append(s.pending, s.finishFrames()...)
		}
	}
}

func (s *dashscopeSession) textEvent(text string) StreamEvent {
	return s.chunkEvent(openAIChunk{
		ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
		Choices: []chunkChoice{{Index: 0, Delta: chunkDelta{Content: text}}},
	})
}

// finishFrames emits the finish chunk, the usage chunk, and the [DONE] sentinel.
// It is idempotent: after the first call, finalized is set and it returns nil.
func (s *dashscopeSession) finishFrames() []StreamEvent {
	if s.finalized {
		return nil
	}
	s.finalized = true
	reason := s.stopReason
	if reason == "" {
		reason = "stop"
	}
	r := reason
	finish := openAIChunk{
		ID: s.id, Object: "chat.completion.chunk", Created: s.created, Model: s.model,
		Choices: []chunkChoice{{Index: 0, Delta: chunkDelta{}, FinishReason: &r}},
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

func (s *dashscopeSession) errorEvent(msg string) StreamEvent {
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

func (s *dashscopeSession) chunkEvent(c openAIChunk) StreamEvent {
	payload, _ := json.Marshal(c)
	raw := append([]byte("data: "), payload...)
	raw = append(raw, []byte("\n\n")...)
	return StreamEvent{Raw: raw, Data: payload}
}

func (s *dashscopeSession) readEvent() ([]byte, error) {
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

func (s *dashscopeSession) Usage() Usage {
	if s.gotUsage {
		return Usage{PromptTokens: s.promptTokens, CompletionTokens: s.outputTokens}
	}
	return Usage{Estimated: true}
}

func (s *dashscopeSession) CompletionText() string { return s.completionText.String() }

func (s *dashscopeSession) Close() error {
	s.cancel()
	if s.resp != nil && s.resp.Body != nil {
		return s.resp.Body.Close()
	}
	return nil
}
