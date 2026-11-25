// Package backend is a mock LLM server that speaks the vLLM streaming API.
package backend

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"p3/internal/blocks"
	"p3/internal/chat"
	"p3/internal/lru"
)

// fakeBlockBytes is the opaque KV blob size. Sleep, not this size, is the prefill cost.
const fakeBlockBytes = 4096

// Server streams a mock completion for the posted chat prompt.
type Server struct {
	ID            string
	TokenInterval time.Duration
	Cache         *Backend
	Gateway       string // base URL for eviction notices; empty skips them

	mu sync.Mutex
}

// NewServer builds a backend with a local LRU. store may be nil.
func NewServer(id string, tokenInterval, recompute time.Duration, memoryBytes int64, store Store) *Server {
	s := &Server{
		ID:            id,
		TokenInterval: tokenInterval,
		Cache: &Backend{
			Memory:        lru.New(memoryBytes),
			Store:         store,
			BlockSize:     fakeBlockBytes,
			RecomputeCost: recompute,
		},
	}
	s.Cache.Memory.OnEvict = s.reportEvict
	return s
}

// reportEvict tells the gateway that key left this backend's cache.
// It runs while the cache lock is held, so it must not touch the cache again.
func (s *Server) reportEvict(key blocks.Key) {
	if s.Gateway == "" {
		return
	}
	body, err := json.Marshal(struct {
		Backend string `json:"backend"`
		Key     string `json:"key"`
	}{
		Backend: s.ID,
		Key:     hex.EncodeToString(key[:]),
	})
	if err != nil {
		return
	}
	resp, err := http.Post(strings.TrimRight(s.Gateway, "/")+"/internal/evict", "application/json", bytes.NewReader(body))
	if err != nil {
		log.Printf("backend %s evict notify: %v", s.ID, err)
		return
	}
	resp.Body.Close()
}

// Handler is the HTTP surface the gateway proxies to. Health is for startup checks; chat completions is the request the client sent.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", s.health)
	mux.HandleFunc("/v1/chat/completions", s.completions)
	return mux
}

// health tells the process runner this backend is up, before the gateway starts sending it requests.
func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

type streamChunk struct {
	ID      string   `json:"id"`
	Object  string   `json:"object"`
	Choices []choice `json:"choices"`
}

type choice struct {
	Index        int     `json:"index"`
	Delta        delta   `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

type delta struct {
	Role    string `json:"role,omitempty"`
	Content string `json:"content,omitempty"`
}

// completions handles the forwarded chat request. It prefills block keys, waits out recomputed blocks, then streams the reply.
func (s *Server) completions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	req, err := chat.Parse(body)
	if err != nil {
		http.Error(w, "invalid chat request", http.StatusBadRequest)
		return
	}

	keys := blocks.Split(chat.Text(req.Messages))
	s.mu.Lock()
	result := s.Cache.Prefill(keys)
	s.mu.Unlock()

	log.Printf("backend %s prefill memory=%d store=%d recomputed=%d", s.ID, result.FromMemory, result.FromStore, result.Recomputed)
	w.Header().Set(chat.HeaderMemory, strconv.Itoa(result.FromMemory))
	w.Header().Set(chat.HeaderStore, strconv.Itoa(result.FromStore))
	w.Header().Set(chat.HeaderRecomputed, strconv.Itoa(result.Recomputed))
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	// Headers stay buffered until the first write, so this wait is part of TTFT.
	time.Sleep(time.Duration(result.Recomputed) * s.Cache.RecomputeCost)

	flusher, _ := w.(http.Flusher)
	parts := streamParts(fmt.Sprintf("mock completion from %s: %s", s.ID, chat.UserText(req.Messages)))
	for i, part := range parts {
		if i > 0 {
			time.Sleep(s.TokenInterval)
		}
		d := delta{Content: part}
		if i == 0 {
			d.Role = "assistant"
		}
		if err := writeChunk(w, flusher, d, nil); err != nil {
			return
		}
	}

	time.Sleep(s.TokenInterval)
	stop := "stop"
	if err := writeChunk(w, flusher, delta{}, &stop); err != nil {
		return
	}

	time.Sleep(s.TokenInterval)
	if _, err := fmt.Fprintf(w, "data: [DONE]\n\n"); err != nil {
		return
	}
	if flusher != nil {
		flusher.Flush()
	}
}

// streamParts splits the reply into word-sized pieces so the gateway can flush tokens to the client one at a time.
func streamParts(text string) []string {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return []string{""}
	}
	parts := make([]string, len(fields))
	for i, field := range fields {
		if i == 0 {
			parts[i] = field
		} else {
			parts[i] = " " + field
		}
	}
	return parts
}

// writeChunk sends one OpenAI-style server-sent event and flushes it, which is how each token reaches the client.
func writeChunk(w http.ResponseWriter, flusher http.Flusher, d delta, finish *string) error {
	payload, err := json.Marshal(streamChunk{
		ID:     "chatcmpl-mock",
		Object: "chat.completion.chunk",
		Choices: []choice{{
			Index:        0,
			Delta:        d,
			FinishReason: finish,
		}},
	})
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}
