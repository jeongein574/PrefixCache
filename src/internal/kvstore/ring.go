// consistent hash ring decides which 2 store nodes hold each block
// - each node gets 64 virtual spots so load spreads evenly
// - walk clockwise from the block's spot, first 2 distinct nodes own it
// - adding a node only moves the blocks next to its spots

package kvstore

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"sort"

	"p3/internal/blocks"
)

type spot struct { // one virtual node on the ring
	position uint64
	computer string
}

type Ring struct {
	spots     []spot
	computers int
}

// NewRing places spotsEach virtual nodes per computer, then sorts them around the ring.
func NewRing(computers []string, spotsEach int) *Ring {
	r := &Ring{computers: len(computers)}
	for _, c := range computers {
		for i := 0; i < spotsEach; i++ {
			name := fmt.Sprintf("%s#%d", c, i)
			r.spots = append(r.spots, spot{position: toPosition(name), computer: c})
		}
	}
	sort.Slice(r.spots, func(i, j int) bool {
		return r.spots[i].position < r.spots[j].position
	})
	return r
}

// first howMany distinct nodes clockwise from key. [0] = primary
func (r *Ring) Owners(key blocks.Key, howMany int) []string {
	if howMany > r.computers {
		howMany = r.computers
	}
	blockPos := binary.BigEndian.Uint64(key[:8])

	// binary search for first spot >= blockPos
	i := sort.Search(len(r.spots), func(i int) bool {
		return r.spots[i].position >= blockPos
	})

	var owners []string
	// Past the last spot the ring wraps, so i%len keeps the walk going clockwise.
	for len(owners) < howMany {
		c := r.spots[i%len(r.spots)].computer
		if !contains(owners, c) {
			owners = append(owners, c)
		}
		i++
	}
	return owners
}

// toPosition maps a virtual-node name onto the ring using the first 8 bytes of its SHA-256.
func toPosition(text string) uint64 {
	h := sha256.Sum256([]byte(text))
	return binary.BigEndian.Uint64(h[:8])
}

// contains reports whether s is already chosen, so one computer is not picked twice for the same key.
func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
