package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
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

// pull asks peer for the dots this gateway has not seen, then merges them.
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
