package gateway

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"p3/internal/blocks"
	"p3/internal/membership"
	"p3/internal/transport"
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

// firstPolicy always tries the first live backend, so a stopped one is hit before the survivor.
type firstPolicy struct{}

func (firstPolicy) Route(_ []blocks.Key, live []BackendID) (Decision, error) {
	if len(live) == 0 {
		return Decision{}, errors.New("no live backend")
	}
	return Decision{Backend: live[0]}, nil
}

func swimConfig(role string, faults *transport.Faults) membership.Config {
	return membership.Config{
		Period:         30 * time.Millisecond,
		PingTimeout:    10 * time.Millisecond,
		SuspectTimeout: 300 * time.Millisecond,
		IndirectK:      2,
		Role:           role,
		Faults:         faults,
	}
}

func waitGate(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal(what)
}

func hasID(ids []BackendID, id BackendID) bool {
	for _, cur := range ids {
		if cur == id {
			return true
		}
	}
	return false
}

// TestDeadBackendIsNotRouted stops one backend before its body and expects the other one.
func TestDeadBackendIsNotRouted(t *testing.T) {
	b1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "from-b1")
	}))
	b2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "from-b2")
	}))
	defer b1.Close()
	defer b2.Close()

	gw := New(firstPolicy{}, []Backend{
		{ID: "b1", Addr: b1.URL},
		{ID: "b2", Addr: b2.URL},
	}, NewTree(), NewLoads())
	if err := gw.Join("127.0.0.1:0", []string{
		b1.Listener.Addr().String(),
		b2.Listener.Addr().String(),
	}, swimConfig("gateway", nil)); err != nil {
		t.Fatal(err)
	}
	defer gw.member.Stop()

	n1, err := membership.Start(b1.Listener.Addr().String(), []string{gw.member.Addr()}, swimConfig("backend", nil))
	if err != nil {
		t.Fatal(err)
	}
	n2, err := membership.Start(b2.Listener.Addr().String(), []string{gw.member.Addr()}, swimConfig("backend", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer n2.Stop()

	waitGate(t, "both backends live", func() bool {
		ids := gw.live()
		return hasID(ids, "b1") && hasID(ids, "b2")
	})

	n1.Stop()
	b1.Close()

	front := httptest.NewServer(gw)
	defer front.Close()
	body, status := postChat(t, front.URL, strings.Repeat("a", 64))
	if status != http.StatusOK {
		t.Fatalf("status %d body %q", status, body)
	}
	if string(body) != "from-b2" {
		t.Fatalf("body %q", body)
	}
	waitGate(t, "dead backend left the candidates", func() bool {
		return !hasID(gw.live(), "b1") && hasID(gw.live(), "b2")
	})
}

// TestPartitionHealReturnsBackend drops one backend from the candidates and puts it back after heal.
func TestPartitionHealReturnsBackend(t *testing.T) {
	faults := transport.New(1)
	b1 := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	b2 := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer b1.Close()
	defer b2.Close()

	gw := New(firstPolicy{}, []Backend{
		{ID: "b1", Addr: b1.URL},
		{ID: "b2", Addr: b2.URL},
	}, NewTree(), NewLoads())
	if err := gw.Join("127.0.0.1:0", []string{
		b1.Listener.Addr().String(),
		b2.Listener.Addr().String(),
	}, swimConfig("gateway", faults)); err != nil {
		t.Fatal(err)
	}
	defer gw.member.Stop()

	n1, err := membership.Start(b1.Listener.Addr().String(), []string{gw.member.Addr()}, swimConfig("backend", faults))
	if err != nil {
		t.Fatal(err)
	}
	defer n1.Stop()
	n2, err := membership.Start(b2.Listener.Addr().String(), []string{gw.member.Addr()}, swimConfig("backend", faults))
	if err != nil {
		t.Fatal(err)
	}
	defer n2.Stop()

	waitGate(t, "both backends live", func() bool {
		ids := gw.live()
		return hasID(ids, "b1") && hasID(ids, "b2")
	})

	faults.Partition(b1.Listener.Addr().String())
	waitGate(t, "partitioned backend left the candidates", func() bool {
		return !hasID(gw.live(), "b1") && hasID(gw.live(), "b2")
	})

	faults.Heal(b1.Listener.Addr().String())
	waitGate(t, "healed backend returned", func() bool {
		return hasID(gw.live(), "b1") && hasID(gw.live(), "b2")
	})
}
