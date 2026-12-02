package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"p3/internal/index"
)

// Sync pulls an index offer from each peer on a timer.
// An empty peer list leaves gossip off. self is this gateway's replica name.
func (g *Gateway) Sync(self string, peers []string, every time.Duration) {
	if self != "" {
		g.tree.SetReplica(self)
	}
	var list []string
	for _, peer := range peers {
		peer = strings.TrimRight(strings.TrimSpace(peer), "/")
		if peer != "" {
			list = append(list, peer)
		}
	}
	if len(list) == 0 || every <= 0 {
		return
	}
	g.cuts() 
	g.mu.Lock()
	if g.gossipStop != nil {
		g.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	g.gossipStop = stop
	g.mu.Unlock()
	go g.gossipLoop(list, every, stop)
}

// StopSync ends the gossip loop. It is safe to call more than once.
func (g *Gateway) StopSync() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.gossipStop == nil {
		return
	}
	close(g.gossipStop)
	g.gossipStop = nil
}

func (g *Gateway) gossipLoop(peers []string, every time.Duration, stop chan struct{}) {
	g.pullAll(peers)
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			g.pullAll(peers)
		}
	}
}

func (g *Gateway) pullAll(peers []string) {
	for _, peer := range peers {
		g.pull(peer)
	}
}

// Partition drops gossip to peer until Heal. A failed pull is skipped and retried next tick.
func (g *Gateway) Partition(peer string) {
	g.cuts().set(peerHost(peer), true)
}

// Heal lets gossip to peer through again. The next pull resyncs the index.
func (g *Gateway) Heal(peer string) {
	g.cuts().set(peerHost(peer), false)
}

func (g *Gateway) cuts() *cutTransport {
	g.mu.Lock()
	defer g.mu.Unlock()
	if c, ok := g.client.Transport.(*cutTransport); ok {
		return c
	}
	base := g.client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	c := &cutTransport{base: base, cut: map[string]bool{}}
	g.client.Transport = c
	return c
}

func peerHost(peer string) string {
	u, err := url.Parse(peer)
	if err != nil || u.Host == "" {
		return peer
	}
	return u.Host
}

// cutTransport fails requests to hosts this gateway is partitioned from.
type cutTransport struct {
	base http.RoundTripper
	mu   sync.Mutex
	cut  map[string]bool
}

func (c *cutTransport) set(host string, down bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if down {
		c.cut[host] = true
		return
	}
	delete(c.cut, host)
}

func (c *cutTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	c.mu.Lock()
	down := c.cut[req.URL.Host]
	c.mu.Unlock()
	if down {
		return nil, errors.New("partitioned")
	}
	return c.base.RoundTrip(req)
}

// pull asks peer for the dots this gateway has not seen, then merges them.
// A dial error leaves the local index unchanged so a later pull can catch up.
func (g *Gateway) pull(peer string) {
	body, err := json.Marshal(struct {
		Clock map[string]uint64 `json:"clock"`
	}{Clock: g.tree.Clock()})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, peer+"/internal/gossip", bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := g.client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return
	}
	var view index.GossipView
	if json.NewDecoder(resp.Body).Decode(&view) != nil {
		return
	}
	g.tree.Absorb(view)
}

// serveGossip answers with the offer for the caller's clock.
func (g *Gateway) serveGossip(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		Clock map[string]uint64 `json:"clock"`
	}
	if json.NewDecoder(r.Body).Decode(&req) != nil {
		http.Error(w, "invalid gossip", http.StatusBadRequest)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(g.tree.Offer(req.Clock))
}
