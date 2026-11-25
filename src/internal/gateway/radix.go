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

// NewTree returns an empty index. A backend's incarnation stays 0 until Learn raises it.
func NewTree() *Tree {
	return &Tree{idx: index.New("local")}
}

// Learn drops id's entries from older incarnations.
func (t *Tree) Learn(id BackendID, incarnation uint64) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.idx.Learn(string(id), incarnation)
}

// Add records that id now holds each key at its current incarnation.
// A repeated add is another dot, not a second copy.
func (t *Tree) Add(id BackendID, keys []blocks.Key) {
	t.mu.Lock()
	defer t.mu.Unlock()
	inc := t.idx.Floor(string(id))
	for _, key := range keys {
		t.idx.Add(index.Entry{Backend: string(id), Incarnation: inc, Key: key})
	}
}

// Remove forgets that id holds key. A later match stops at the first missing key.
func (t *Tree) Remove(id BackendID, key blocks.Key) {
	t.mu.Lock()
	defer t.mu.Unlock()
	inc := t.idx.Floor(string(id))
	t.idx.Remove(index.Entry{Backend: string(id), Incarnation: inc, Key: key})
}

// Match counts how many leading keys id is known to hold at its current incarnation.
func (t *Tree) Match(id BackendID, keys []blocks.Key) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	inc := t.idx.Floor(string(id))
	count := 0
	for _, key := range keys {
		if !t.idx.Contains(index.Entry{Backend: string(id), Incarnation: inc, Key: key}) {
			break
		}
		count++
	}
	return count
}
