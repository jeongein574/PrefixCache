package gateway

import (
	"sync"

	"p3/internal/blocks"
)

type node struct {
	children map[blocks.Key]*node
	backends map[BackendID]struct{}
}

// Tree records which backend has which block-key prefix. It is advisory.
type Tree struct {
	mu   sync.Mutex
	root *node
}

// NewTree returns an empty radix tree.
func NewTree() *Tree {
	return &Tree{root: newNode()}
}

// newNode is an empty radix node. Children are the next block key; backends are who cached this prefix.
func newNode() *node {
	return &node{
		children: map[blocks.Key]*node{},
		backends: map[BackendID]struct{}{},
	}
}

// Add records that id now holds this key sequence. Every proper prefix is recorded too.
func (t *Tree) Add(id BackendID, keys []blocks.Key) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := t.root
	for _, key := range keys {
		child, ok := n.children[key]
		if !ok {
			child = newNode()
			n.children[key] = child
		}
		// Mark id on every node along the path, so a shorter request still matches this prefix.
		child.backends[id] = struct{}{}
		n = child
	}
}

// Match counts how many leading keys id is known to hold.
func (t *Tree) Match(id BackendID, keys []blocks.Key) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := t.root
	count := 0
	for _, key := range keys {
		child, ok := n.children[key]
		if !ok {
			break
		}
		// Stop at the first key this backend is not known to hold. Later keys are a different prefix.
		if _, has := child.backends[id]; !has {
			break
		}
		count++
		n = child
	}
	return count
}
