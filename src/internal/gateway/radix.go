package gateway

import (
	"sync"

	"p3/internal/blocks"
	"p3/internal/index"
)

// Tree records which backend has which block keys. It is advisory.
// A request is always the key sequence from the start of the prompt, so a hit is membership along that sequence.
type Tree struct {
	mu  sync.Mutex
	idx *index.Index
}

// NewTree returns an empty index. Incarnation stays 0 until membership supplies one.
func NewTree() *Tree {
	return &Tree{idx: index.New("local")}
}

// Add records that id now holds each key. A repeated add is another dot, not a second copy.
func (t *Tree) Add(id BackendID, keys []blocks.Key) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, key := range keys {
		t.idx.Add(index.Entry{Backend: string(id), Incarnation: 0, Key: key})
	}
}

// Match counts how many leading keys id is known to hold.
func (t *Tree) Match(id BackendID, keys []blocks.Key) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	count := 0
	for _, key := range keys {
		if !t.idx.Contains(index.Entry{Backend: string(id), Incarnation: 0, Key: key}) {
			break
		}
		count++
	}
	return count
}
