package gateway

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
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
	client   *http.Client
}

// New builds a gateway that reuses one HTTP client for every backend call.
func New(policy Policy, backends []Backend) *Gateway {
	return &Gateway{
		policy:   policy,
		backends: backends,
		client: &http.Client{
			Transport: &http.Transport{
				MaxIdleConnsPerHost: 32,
			},
		},
	}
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

func (g *Gateway) live() []BackendID {
	ids := make([]BackendID, len(g.backends))
	for i, b := range g.backends {
		ids[i] = b.ID
	}
	return ids
}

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

	decision, err := g.policy.Route(nil, g.live())
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	base, ok := g.addr(decision.Backend)
	if !ok {
		http.Error(w, "routed backend is not configured", http.StatusBadGateway)
		return
	}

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
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(resp.StatusCode)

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
