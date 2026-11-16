// Package chat is the shared reading of an OpenAI-style chat request.
// The gateway and the backend both hash Text, so their block keys match.
package chat

import (
	"encoding/json"
	"strings"
)

// Headers the backend sets and the gateway copies to the client.
const (
	HeaderMemory     = "X-Prefill-Memory"
	HeaderStore      = "X-Prefill-Store"
	HeaderRecomputed = "X-Prefill-Recomputed"
)

// Message is one chat turn.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// Request is the subset of a chat completion body both sides need.
type Request struct {
	Messages []Message `json:"messages"`
}

// Parse decodes a chat completion body.
func Parse(body []byte) (Request, error) {
	var req Request
	err := json.Unmarshal(body, &req)
	return req, err
}

// Text concatenates message contents in order. That string is what Split hashes.
func Text(messages []Message) string {
	var b strings.Builder
	for _, m := range messages {
		b.WriteString(m.Content)
	}
	return b.String()
}

// UserText is the last user message, used only to echo the prompt in the mock reply.
func UserText(messages []Message) string {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role == "user" && messages[i].Content != "" {
			return messages[i].Content
		}
	}
	if n := len(messages); n > 0 {
		return messages[n-1].Content
	}
	return ""
}
