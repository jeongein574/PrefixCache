package gateway

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"p3/internal/blocks"
	"p3/internal/chat"
	"p3/internal/membership"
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

	mu         sync.Mutex
	member     *membership.Node
	seen       map[BackendID]uint64
	gossipStop chan struct{}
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
		seen:     map[BackendID]uint64{},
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

// Evicted drops one block from id after the backend throws it out of its local cache.
func (g *Gateway) Evicted(id BackendID, key blocks.Key) {
	g.tree.Remove(id, key)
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

// Join starts SWIM as a gateway. seeds are backend host:port values.
// An empty membership leaves every configured backend in the candidate list.
func (g *Gateway) Join(addr string, seeds []string, cfg membership.Config) error {
	cfg.Role = "gateway"
	cfg.OnChange = g.onMember
	node, err := membership.Start(addr, seeds, cfg)
	if err != nil {
		return err
	}
	g.mu.Lock()
	g.member = node
	g.mu.Unlock()
	return nil
}

// live lists configured backends. With SWIM, only addresses LiveWith reports as backend are included.
// Suspect still counts. Dead does not.
func (g *Gateway) live() []BackendID {
	g.mu.Lock()
	member := g.member
	g.mu.Unlock()
	if member == nil {
		ids := make([]BackendID, len(g.backends))
		for i, b := range g.backends {
			ids[i] = b.ID
		}
		return ids
	}
	up := map[string]struct{}{}
	for _, addr := range member.LiveWith("backend") {
		up[addr] = struct{}{}
	}
	var ids []BackendID
	for _, b := range g.backends {
		if _, ok := up[hostport(b.Addr)]; ok {
			ids = append(ids, b.ID)
		}
	}
	return ids
}

// onMember drops cache entries only when a backend's incarnation moves forward.
// Death at the same incarnation only removes it from live until it returns.
func (g *Gateway) onMember(m membership.Member) {
	if m.Role != "backend" {
		return
	}
	id, ok := g.idFor(m.Addr)
	if !ok {
		return
	}
	g.mu.Lock()
	prev := g.seen[id]
	if m.Incarnation <= prev {
		g.mu.Unlock()
		return
	}
	g.seen[id] = m.Incarnation
	g.mu.Unlock()
	g.tree.Learn(id, m.Incarnation)
}

func (g *Gateway) idFor(swimAddr string) (BackendID, bool) {
	for _, b := range g.backends {
		if hostport(b.Addr) == swimAddr {
			return b.ID, true
		}
	}
	return "", false
}

func hostport(addr string) string {
	addr = strings.TrimPrefix(addr, "https://")
	addr = strings.TrimPrefix(addr, "http://")
	return strings.TrimRight(addr, "/")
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

// serveEvict accepts {"backend","key"} and drops that block from the prefix index.
// key is the hex encoding of the 32-byte block key.
func (g *Gateway) serveEvict(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var notice struct {
		Backend string `json:"backend"`
		Key     string `json:"key"`
	}
	if err := json.NewDecoder(r.Body).Decode(&notice); err != nil {
		http.Error(w, "invalid evict notice", http.StatusBadRequest)
		return
	}
	raw, err := hex.DecodeString(notice.Key)
	if err != nil || notice.Backend == "" || len(raw) != len(blocks.Key{}) {
		http.Error(w, "invalid evict notice", http.StatusBadRequest)
		return
	}
	var key blocks.Key
	copy(key[:], raw)
	g.Evicted(BackendID(notice.Backend), key)
	w.WriteHeader(http.StatusNoContent)
}

// ServeHTTP accepts POST /v1/chat/completions and streams the chosen backend's body back.
// A backend that dies before the first body byte is skipped, and the same policy picks the next one.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/internal/evict" {
		g.serveEvict(w, r)
		return
	}
	if r.URL.Path == "/internal/gossip" {
		g.serveGossip(w, r)
		return
	}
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

	// Candidates are this request only. A failure does not remove a backend from the configured set.
	candidates := append([]BackendID(nil), g.live()...)
	for len(candidates) > 0 {
		decision, err := g.policy.Route(keys, candidates)
		if err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		base, ok := g.addr(decision.Backend)
		if !ok {
			candidates = dropBackend(candidates, decision.Backend)
			continue
		}
		if !g.proxyOnce(w, r, base, body, decision.Backend, keys) {
			return
		}
		candidates = dropBackend(candidates, decision.Backend)
	}
	http.Error(w, "no live backend", http.StatusServiceUnavailable)
}

// proxyOnce forwards one attempt. It returns true when that backend failed before any body byte.
func (g *Gateway) proxyOnce(w http.ResponseWriter, r *http.Request, base string, body []byte, id BackendID, keys []blocks.Key) bool {
	// Count this attempt until it returns, so the next Route sees the failure as finished.
	g.load.Inc(id)
	defer g.load.Dec(id)

	upstream, err := http.NewRequestWithContext(r.Context(), http.MethodPost, base+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return r.Context().Err() == nil
	}
	upstream.Header.Set("Content-Type", "application/json")

	resp, err := g.client.Do(upstream)
	if err != nil {
		return r.Context().Err() == nil
	}
	defer resp.Body.Close()

	// A 4xx is the client's request, so another backend would reject it too.
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		writeUpstream(w, resp)
		_, _ = io.Copy(w, resp.Body)
		return false
	}
	if resp.StatusCode >= 500 {
		_, _ = io.Copy(io.Discard, resp.Body)
		return true
	}

	// Hold the response until the first body byte. Headers sent earlier cannot be retried.
	buf := make([]byte, 1024)
	n, readErr := resp.Body.Read(buf)
	if n == 0 {
		return r.Context().Err() == nil
	}
	writeUpstream(w, resp)
	if _, err := w.Write(buf[:n]); err != nil {
		return false
	}
	flush(w)
	// Record only the backend that actually started streaming. A dead one holds nothing.
	g.Dispatched(id, keys)
	if readErr != nil {
		return false
	}

	for {
		n, readErr = resp.Body.Read(buf)
		if n > 0 {
			if _, err := w.Write(buf[:n]); err != nil {
				return false
			}
			flush(w)
		}
		if readErr != nil {
			return false
		}
	}
}

// writeUpstream copies the status and the headers the client is meant to see.
func writeUpstream(w http.ResponseWriter, resp *http.Response) {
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
}

// flush pushes any buffered bytes so the client sees each token as it arrives.
func flush(w http.ResponseWriter) {
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

// dropBackend removes id from this request's candidates. The configured backend list stays as it is.
func dropBackend(ids []BackendID, id BackendID) []BackendID {
	out := make([]BackendID, 0, len(ids))
	for _, candidate := range ids {
		if candidate != id {
			out = append(out, candidate)
		}
	}
	return out
}
