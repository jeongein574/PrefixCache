package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"p3/internal/blocks"
)

// TestRetryBeforeFirstToken checks that a 503 before any body byte is skipped for the next backend.
func TestRetryBeforeFirstToken(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer dead.Close()

	var calls atomic.Int32
	good := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: ok\n\n"))
	}))
	defer good.Close()

	tree := NewTree()
	gw := New(&RoundRobinPolicy{}, []Backend{
		{ID: "b1", Addr: dead.URL},
		{ID: "b2", Addr: good.URL},
	}, tree, NewLoads())
	front := httptest.NewServer(gw)
	defer front.Close()

	prompt := strings.Repeat("a", 64)
	body, header := postChat(t, front.URL, prompt)
	if header != http.StatusOK {
		t.Fatalf("status %d", header)
	}
	if string(body) != "data: ok\n\n" {
		t.Fatalf("body %q", body)
	}
	if calls.Load() != 1 {
		t.Fatalf("good backend calls = %d", calls.Load())
	}
	keys := blocks.Split(prompt)
	if tree.Match("b1", keys) != 0 {
		t.Fatal("dead backend was recorded in the tree")
	}
	if tree.Match("b2", keys) != 1 {
		t.Fatalf("good backend match = %d, want 1", tree.Match("b2", keys))
	}
}

// TestNoRetryAfterFirstByte checks that a stream is not moved after the client has received a byte.
func TestNoRetryAfterFirstByte(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("x"))
	}))
	defer first.Close()

	var calls atomic.Int32
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte("nope"))
	}))
	defer second.Close()

	tree := NewTree()
	gw := New(&RoundRobinPolicy{}, []Backend{
		{ID: "b1", Addr: first.URL},
		{ID: "b2", Addr: second.URL},
	}, tree, NewLoads())
	front := httptest.NewServer(gw)
	defer front.Close()

	prompt := strings.Repeat("b", 64)
	body, header := postChat(t, front.URL, prompt)
	if header != http.StatusOK {
		t.Fatalf("status %d", header)
	}
	if string(body) != "x" {
		t.Fatalf("body %q", body)
	}
	if calls.Load() != 0 {
		t.Fatal("second backend was called after the first byte")
	}
	if tree.Match("b1", blocks.Split(prompt)) != 1 {
		t.Fatal("first backend was not recorded")
	}
}

// postChat sends one completion whose user text is one full block.
func postChat(t *testing.T, url, prompt string) ([]byte, int) {
	t.Helper()
	resp, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(
		`{"messages":[{"role":"user","content":"`+prompt+`"}]}`,
	))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return body, resp.StatusCode
}
