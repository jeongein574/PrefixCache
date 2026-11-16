package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"p3/internal/blocks"
	"p3/internal/chat"
)

// Backend is one configured inference server.
type Backend struct {
	ID   BackendID
	Addr string // absolute base URL, no trailing slash
}

// Gateway is the public reverse proxy. Clients only talk to it.
type Gateway struct {
	policy   Policy
	backends []Backend
	tree     *Tree
	load     *Loads
	client   *http.Client
}

// New builds a gateway that reuses one HTTP client for every backend call.
// tree and load may be nil; they are created empty so every policy can record routes.
func New(policy Policy, backends []Backend, tree *Tree, load *Loads) *Gateway {
	if tree == nil {
		tree = NewTree()
	}
	if load == nil {
		load = NewLoads()
	}
	return &Gateway{
		policy:   policy,
		backends: backends,
		tree:     tree,
		load:     load,
		client: &http.Client{
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 32,
			},
		},
	}
}

// Dispatched records that id will hold keys. A stale entry only costs a recompute.
func (g *Gateway) Dispatched(id BackendID, keys []blocks.Key) {
	g.tree.Add(id, keys)
}

// ParseBackends parses "b1=127.0.0.1:9001,b2=127.0.0.1:9002".
// A missing scheme is treated as http.
func ParseBackends(spec string) ([]Backend, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, errors.New("no backends configured")
	}
	parts := strings.Split(spec, ",")
	out := make([]Backend, 0, len(parts))
	seen := make(map[BackendID]struct{}, len(parts))
	for _, part := range parts {
		id, rawAddr, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok || id == "" || rawAddr == "" {
			return nil, fmt.Errorf("backend %q must be id=host:port", part)
		}
		bid := BackendID(id)
		if _, dup := seen[bid]; dup {
			return nil, fmt.Errorf("duplicate backend id %s", id)
		}
		seen[bid] = struct{}{}
		addr := rawAddr
		if !strings.Contains(addr, "://") {
			addr = "http://" + addr
		}
		addr = strings.TrimRight(addr, "/")
		out = append(out, Backend{ID: bid, Addr: addr})
	}
	return out, nil
}

// live lists every configured backend. Failure detection is not wired yet, so all of them count as up.
func (g *Gateway) live() []BackendID {
	ids := make([]BackendID, len(g.backends))
	for i, b := range g.backends {
		ids[i] = b.ID
	}
	return ids
}

// addr looks up the base URL for the backend the policy just chose.
func (g *Gateway) addr(id BackendID) (string, bool) {
	for _, b := range g.backends {
		if b.ID == id {
			return b.Addr, true
		}
	}
	return "", false
}

// ServeHTTP accepts POST /v1/chat/completions and streams the chosen backend's body back.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/chat/completions" || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// A body that does not parse still needs a route. It hashes to no blocks, so any live backend is fine.
	req, err := chat.Parse(body)
	if err != nil {
		req = chat.Request{}
	}
	keys := blocks.Split(chat.Text(req.Messages))

	decision, err := g.policy.Route(keys, g.live())
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	// Record the prefix before the call. The tree is only a hint: a stale entry costs a recompute, not a wrong reply.
	g.Dispatched(decision.Backend, keys)
	base, ok := g.addr(decision.Backend)
	if !ok {
		http.Error(w, "routed backend is not configured", http.StatusBadGateway)
		return
	}
	// Count this request as in flight until the handler returns, including when the upstream call fails.
	g.load.Inc(decision.Backend)
	defer g.load.Dec(decision.Backend)

	upstream, err := http.NewRequestWithContext(r.Context(), http.MethodPost, base+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	upstream.Header.Set("Content-Type", "application/json")

	resp, err := g.client.Do(upstream)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	for _, header := range []string{chat.HeaderMemory, chat.HeaderStore, chat.HeaderRecomputed} {
		if v := resp.Header.Get(header); v != "" {
			w.Header().Set(header, v)
		}
	}
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(resp.StatusCode)

	// Copy the upstream body in small pieces and flush each one so tokens are not held until the stream ends.
	flusher, _ := w.(http.Flusher)
	buf := make([]byte, 1024)
	for {
		n, readErr := resp.Body.Read(buf)
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		if readErr != nil {
			return
		}
	}
}
