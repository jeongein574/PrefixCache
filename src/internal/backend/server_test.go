package backend

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestSecondRequestHitsMemory checks that a repeated prompt is served from local memory and finishes faster.
func TestSecondRequestHitsMemory(t *testing.T) {
	srv := NewServer("b1", time.Millisecond, 40*time.Millisecond, 1<<20, nil)
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	prompt := strings.Repeat("a", 128) // two full blocks
	body := `{"messages":[{"role":"system","content":"` + prompt[:64] + `"},{"role":"user","content":"` + prompt[64:] + `"}]}`

	firstHeader, firstDur := postCompletion(t, ts.URL, body)
	secondHeader, secondDur := postCompletion(t, ts.URL, body)

	if firstHeader.Get("X-Prefill-Recomputed") != "2" || firstHeader.Get("X-Prefill-Memory") != "0" {
		t.Fatalf("first headers: memory=%s recomputed=%s", firstHeader.Get("X-Prefill-Memory"), firstHeader.Get("X-Prefill-Recomputed"))
	}
	if secondHeader.Get("X-Prefill-Memory") != "2" || secondHeader.Get("X-Prefill-Recomputed") != "0" {
		t.Fatalf("second headers: memory=%s recomputed=%s", secondHeader.Get("X-Prefill-Memory"), secondHeader.Get("X-Prefill-Recomputed"))
	}
	if secondDur >= firstDur {
		t.Fatalf("second request was not faster: first %s second %s", firstDur, secondDur)
	}
}

// postCompletion sends one completion and returns its headers plus the time until the body is fully read.
func postCompletion(t *testing.T, url, body string) (http.Header, time.Duration) {
	t.Helper()
	start := time.Now()
	resp, err := http.Post(url+"/v1/chat/completions", "application/json", strings.NewReader(body))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	return resp.Header, elapsed
}
