// backend prefill gets KV data for every block, cheapest source first
// 1. local memory (free)
// 2. shared store, only if fetch is cheaper than recompute
// 3. recompute the rest, put it in the store for next time
// once a block is missing, everything after must be recomputed

package backend

import (
	"encoding/binary"
	"math/rand"
	"time"

	"crypto/sha256"
	"p3/internal/blocks"
	"p3/internal/history"
	"p3/internal/lru"
)

// Store is the shared KV cache. A nil store means the backend only uses local memory and recompute.
type Store interface {
	Get(key blocks.Key) ([]byte, bool)
	Put(key blocks.Key, data []byte) error
	LongestPrefix(keys []blocks.Key) int
}

type Backend struct {
	Memory    *lru.Cache
	Store     Store
	BlockSize int

	// per block cost, set by mock backend. both 0 = always fetch
	FetchCost     time.Duration // rtt + transfer
	RecomputeCost time.Duration // prefill time for 16 tokens
	History       *history.Recorder
}

// fetchIsCheaper reports whether reading the store beats recomputing the block.
// Both costs left at zero means always fetch; that is the mock's default.
func (b *Backend) fetchIsCheaper() bool {
	if b.FetchCost == 0 && b.RecomputeCost == 0 {
		return true
	}
	return b.FetchCost < b.RecomputeCost
}

type Result struct {
	Blocks     [][]byte
	FromMemory int
	FromStore  int
	Recomputed int
}

// Prefill fills one KV blob per key, trying local memory, then the store, then recompute.
// A miss ends the walk: later keys are chained to this prefix, so they cannot be reused either.
func (b *Backend) Prefill(keys []blocks.Key) Result {
	result := Result{Blocks: make([][]byte, len(keys))}
	i := 0

	// 1. local memory
	for i < len(keys) {
		data, _, found := b.Memory.Get(keys[i])
		if !found {
			break
		}
		result.Blocks[i] = data
		result.FromMemory++
		i++
	}

	// 2. store: LongestPrefix of remaining keys, then fetch
	if b.Store != nil && b.fetchIsCheaper() {
		inStore := i + b.Store.LongestPrefix(keys[i:])
		for i < inStore {
			data, found := b.Store.Get(keys[i])
			if !found {
				// LongestPrefix can be stale if the block was evicted between the check and this read.
				break
			}
			result.Blocks[i] = data
			result.FromStore++
			b.Memory.Add(keys[i], data)
			i++
		}
	}

	// 3. recompute rest + put to store
	for i < len(keys) {
		data := FakeKV(keys[i], b.BlockSize)
		result.Blocks[i] = data
		result.Recomputed++
		b.Memory.Add(keys[i], data)
		if b.Store != nil {
			b.Store.Put(keys[i], data) // failure = future miss, ignore
		}
		i++
	}

	// 4. hash output for the K5 check
	h := sha256.New()
	for _, blk := range result.Blocks {
		h.Write(blk)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	b.History.Add(history.Event{Op: "prefill", Keys: keys, Sum: sum})
	return result
}

// deterministic fake KV, same key -> same bytes on every backend
func FakeKV(key blocks.Key, size int) []byte {
	seed := int64(binary.BigEndian.Uint64(key[:8]))
	random := rand.New(rand.NewSource(seed))
	data := make([]byte, size)
	random.Read(data)
	return data
}
