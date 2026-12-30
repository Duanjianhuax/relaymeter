package provider

import "strings"

// NewClient builds the adapter for a stored provider type. Unknown or empty
// types fall back to the OpenAI-compatible adapter, which also covers any
// upstream that exposes an OpenAI-compatible endpoint (e.g. DashScope's
// compatible-mode until a native adapter lands).
func NewClient(kind, baseURL, apiKey string) Client {
	switch strings.ToLower(kind) {
	case "anthropic":
		return NewAnthropic(baseURL, apiKey)
	case "dashscope":
		return NewDashScope(baseURL, apiKey)
	default:
		return NewOpenAICompat(baseURL, apiKey)
	}
}
