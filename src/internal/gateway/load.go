package gateway

import "sync"

// Loads counts requests currently being proxied to each backend.
type Loads struct {
	mu sync.Mutex
	n  map[BackendID]int
}

// NewLoads returns an empty counter.
func NewLoads() *Loads {
	return &Loads{n: map[BackendID]int{}}
}

// Inc records that a request started on id.
func (l *Loads) Inc(id BackendID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.n[id]++
}

// Dec records that a request finished on id.
func (l *Loads) Dec(id BackendID) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.n[id] > 0 {
		l.n[id]--
	}
}

// Get returns the current in-flight count.
func (l *Loads) Get(id BackendID) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.n[id]
}

// Least returns the live backend with the smallest in-flight count.
// The caller must pass a non-empty list. Ties keep the earlier entry.
func (l *Loads) Least(live []BackendID) (BackendID, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	best := live[0]
	bestN := l.n[best]
	for _, id := range live[1:] {
		if l.n[id] < bestN {
			best = id
			bestN = l.n[id]
		}
	}
	return best, bestN
}
