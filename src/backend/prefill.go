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

	"prefixcache/blockkey"
	"prefixcache/lru"
)

type Store interface {
	Get(key blockkey.Key) ([]byte, bool)
	Put(key blockkey.Key, data []byte) error
	LongestPrefix(keys []blockkey.Key) int
}

type Backend struct {
	Memory    *lru.Cache 
	Store     Store  
	BlockSize int     

	// per block cost, set by mock backend. both 0 = always fetch
	FetchCost     time.Duration // rtt + transfer
	RecomputeCost time.Duration // prefill time for 16 tokens
}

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

func (b *Backend) Prefill(keys []blockkey.Key) Result {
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
	return result
}

// deterministic fake KV, same key -> same bytes on every backend
func FakeKV(key blockkey.Key, size int) []byte {
	seed := int64(binary.BigEndian.Uint64(key[:8]))
	random := rand.New(rand.NewSource(seed))
	data := make([]byte, size)
	random.Read(data)
	return data
}