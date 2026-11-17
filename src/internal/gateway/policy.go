package gateway

import (
	"errors"
	"math/rand"
	"sync"

	"p3/internal/blocks"
)

// BackendID identifies one mock (or later, real) inference server.
type BackendID string

// Decision is the result of one routing choice.
type Decision struct {
	Backend         BackendID
	PredictedBlocks int // cache-aware policies set this; random leaves it 0
}

// Policy picks a live backend. keys may be nil until block hashing exists.
// Swapping the implementation is how random becomes least-loaded or cache-aware.
type Policy interface {
	Route(keys []blocks.Key, live []BackendID) (Decision, error)
}

// RandomPolicy chooses uniformly among live backends and ignores keys.
type RandomPolicy struct{}

// Route returns an error when nothing is alive, so the gateway can refuse the request.
func (RandomPolicy) Route(_ []blocks.Key, live []BackendID) (Decision, error) {
	if len(live) == 0 {
		return Decision{}, errors.New("no live backend")
	}
	return Decision{Backend: live[rand.Intn(len(live))]}, nil
}

// RoundRobinPolicy cycles through live backends in the order they are passed.
// The counter is shared across requests, so the value must be a pointer.
type RoundRobinPolicy struct {
	mu   sync.Mutex
	next int
}

// Route ignores keys and returns the next live backend, then advances the counter.
func (p *RoundRobinPolicy) Route(_ []blocks.Key, live []BackendID) (Decision, error) {
	if len(live) == 0 {
		return Decision{}, errors.New("no live backend")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	id := live[p.next%len(live)]
	p.next++
	return Decision{Backend: id}, nil
}

// LeastLoadedPolicy sends the request to the live backend with the fewest in-flight requests.
type LeastLoadedPolicy struct {
	Loads *Loads
}

// Route ignores keys and picks the least loaded live backend.
func (p LeastLoadedPolicy) Route(_ []blocks.Key, live []BackendID) (Decision, error) {
	if len(live) == 0 {
		return Decision{}, errors.New("no live backend")
	}
	id, _ := p.Loads.Least(live)
	return Decision{Backend: id}, nil
}

// CacheAwarePolicy picks the backend with the longest cached prefix.
// If that backend is busier than the least loaded one by at least Margin, it picks the least loaded one instead.
type CacheAwarePolicy struct {
	Tree   *Tree
	Loads  *Loads
	Margin int
}

// Route walks the radix tree. A prefix of length zero falls through to least-loaded.
func (p CacheAwarePolicy) Route(keys []blocks.Key, live []BackendID) (Decision, error) {
	if len(live) == 0 {
		return Decision{}, errors.New("no live backend")
	}
	leastID, leastLoad := p.Loads.Least(live)
	bestID := leastID
	bestMatch := -1
	for _, id := range live {
		n := p.Tree.Match(id, keys)
		// Longer cached prefix wins. On a tie, the less busy backend wins.
		if n > bestMatch || (n == bestMatch && p.Loads.Get(id) < p.Loads.Get(bestID)) {
			bestMatch = n
			bestID = id
		}
	}
	// No reusable prefix: the cache hint is useless, so send the request to the least loaded backend.
	if bestMatch <= 0 {
		return Decision{Backend: leastID, PredictedBlocks: p.Tree.Match(leastID, keys)}, nil
	}
	// A long prefix is not worth queueing behind a backend that is already Margin requests busier.
	if p.Loads.Get(bestID) >= leastLoad+p.Margin {
		return Decision{Backend: leastID, PredictedBlocks: p.Tree.Match(leastID, keys)}, nil
	}
	return Decision{Backend: bestID, PredictedBlocks: bestMatch}, nil
}
