package provider

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

// Stream opens an SSE completion against an OpenAI-compatible upstream.
func (o *OpenAICompat) Stream(ctx context.Context, req ChatRequest) (StreamSession, error) {
	ctx, cancel := context.WithCancel(ctx)

	body, err := rewriteModel(req.Raw, req.UpstreamMod)
	if err != nil {
		cancel()
		return nil, err
	}
	body, err = ensureIncludeUsage(body)
	if err != nil {
		cancel()
		return nil, err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, o.endpoint(), bytes.NewReader(body))
	if err != nil {
		cancel()
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	httpReq.Header.Set("Authorization", "Bearer "+o.APIKey)

	resp, err := o.HTTP.Do(httpReq)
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

	return &sseSession{
		ctx:    ctx,
		cancel: cancel,
		resp:   resp,
		reader: bufio.NewReaderSize(resp.Body, 32<<10),
	}, nil
}

// sseSession reads SSE frames line by line, preserving raw bytes and parsing
// the payload for usage and content deltas as it goes.
type sseSession struct {
	ctx    context.Context
	cancel context.CancelFunc
	resp   *http.Response
	reader *bufio.Reader

	promptTokens     int
	completionTokens int
	gotUsage         bool

	completionText strings.Builder

	doneSent bool
}

func (s *sseSession) Next() (StreamEvent, error) {
	if err := s.ctx.Err(); err != nil {
		return StreamEvent{}, err
	}

	var raw bytes.Buffer
	var dataLines []string
	for {
		line, err := s.reader.ReadString('\n')
		if len(line) > 0 {
			raw.WriteString(line)
			trimmed := strings.TrimRight(line, "\r\n")
			if strings.HasPrefix(trimmed, "data:") {
				payload := strings.TrimPrefix(trimmed, "data:")
				payload = strings.TrimPrefix(payload, " ")
				dataLines = append(dataLines, payload)
			}
			// A blank line terminates one event.
			if strings.TrimRight(line, "\r\n") == "" && raw.Len() > 0 {
				break
			}
		}
		if err != nil {
			// Flush any partial frame before reporting the terminal error.
			if raw.Len() > 0 && len(dataLines) > 0 {
				return s.finish(raw.Bytes(), dataLines), nil
			}
			return StreamEvent{}, err
		}
	}

	return s.finish(raw.Bytes(), dataLines), nil
}

// finish parses a completed frame, updating usage/content accumulators.
func (s *sseSession) finish(raw []byte, dataLines []string) StreamEvent {
	ev := StreamEvent{Raw: raw}
	joined := strings.Join(dataLines, "\n")
	ev.Data = []byte(joined)

	trimmed := strings.TrimSpace(joined)
	if trimmed == "" {
		return ev // comment / keep-alive frame, forward verbatim
	}
	if trimmed == "[DONE]" {
		ev.Done = true
		s.doneSent = true
		return ev
	}

	var frame streamFrame
	if err := json.Unmarshal([]byte(trimmed), &frame); err == nil {
		if frame.Error != nil {
			ev.HasError = true
		}
		if frame.Usage != nil {
			s.promptTokens = frame.Usage.PromptTokens
			s.completionTokens = frame.Usage.CompletionTokens
			s.gotUsage = true
		}
		for _, ch := range frame.Choices {
			if ch.Delta.Content != "" {
				s.completionText.WriteString(ch.Delta.Content)
			}
		}
	}
	return ev
}

type streamFrame struct {
	Error json.RawMessage `json:"error"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
	Choices []struct {
		Delta struct {
			Content string `json:"content"`
		} `json:"delta"`
	} `json:"choices"`
}

func (s *sseSession) Usage() Usage {
	if s.gotUsage {
		return Usage{PromptTokens: s.promptTokens, CompletionTokens: s.completionTokens}
	}
	return Usage{Estimated: true}
}

func (s *sseSession) CompletionText() string { return s.completionText.String() }

func (s *sseSession) Close() error {
	s.cancel()
	if s.resp != nil && s.resp.Body != nil {
		return s.resp.Body.Close()
	}
	return nil
}

func readAll(r interface{ Read([]byte) (int, error) }) ([]byte, error) {
	var buf bytes.Buffer
	_, err := buf.ReadFrom(r)
	return buf.Bytes(), err
}
