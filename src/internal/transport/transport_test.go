package transport

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// test http server + client going through faults
func setupHTTP(t *testing.T) (*Faults, *http.Client, *httptest.Server) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)
	f := New(1)
	return f, &http.Client{Transport: &RoundTripper{Faults: f}}, srv
}

// partition -> requests fail, heal -> work again
func TestHTTPPartition(t *testing.T) {
	f, client, srv := setupHTTP(t)
	host := strings.TrimPrefix(srv.URL, "http://")

	f.Partition(host)
	if _, err := client.Get(srv.URL); err == nil {
		t.Fatal("request went through partition")
	}
	f.Heal(host)
	if _, err := client.Get(srv.URL); err != nil {
		t.Fatalf("still failing after heal: %v", err)
	}
}

// 50ms delay -> request takes at least 50ms
func TestHTTPDelay(t *testing.T) {
	f, client, srv := setupHTTP(t)
	f.SetDelay(50*time.Millisecond, 0)

	start := time.Now()
	if _, err := client.Get(srv.URL); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took < 50*time.Millisecond {
		t.Fatalf("took %v, want >= 50ms", took)
	}
}

// drop 30% -> roughly 30% of requests fail
func TestHTTPDropRate(t *testing.T) {
	f, client, srv := setupHTTP(t)
	f.SetDrop(0.3)

	failed := 0
	for i := 0; i < 300; i++ {
		resp, err := client.Get(srv.URL)
		if err != nil {
			failed++
			continue
		}
		resp.Body.Close()
	}
	if failed < 60 || failed > 120 {
		t.Fatalf("%d/300 failed, want ~90", failed)
	}
}

// tcp listener that echoes everything back
func echoServer(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go io.Copy(c, c)
		}
	}()
	return l.Addr().String()
}

// 10KB at 100KB/s -> at least ~100ms
func TestConnBandwidth(t *testing.T) {
	addr := echoServer(t)
	f := New(2)
	f.SetBandwidth(100_000)

	c, err := f.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	start := time.Now()
	c.Write(make([]byte, 10_000))
	if took := time.Since(start); took < 90*time.Millisecond {
		t.Fatalf("10KB took %v, cap not applied", took)
	}
}

// partition -> dial fails, open conn breaks
func TestConnPartition(t *testing.T) {
	addr := echoServer(t)
	f := New(3)

	c, err := f.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	f.Partition(addr)
	if _, err := c.Write([]byte("hi")); err == nil {
		t.Fatal("write went through partition")
	}
	if _, err := f.Dial(addr); err == nil {
		t.Fatal("dial went through partition")
	}
}