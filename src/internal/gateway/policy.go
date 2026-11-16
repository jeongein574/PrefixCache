package gateway

import (
	"errors"
	"math/rand"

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
