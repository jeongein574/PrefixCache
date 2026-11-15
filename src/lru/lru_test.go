package lru

import (
	"math/rand"
	"testing"

	"prefixcache/blockkey"
)

// fake key from an int
func testKey(n int) blockkey.Key {
	var k blockkey.Key
	k[0], k[1] = byte(n), byte(n>>8)
	return k
}

// random adds, used bytes should never pass the limit
func TestByteLimit(t *testing.T) {
	c := New(10_000)
	for i := 0; i < 3000; i++ {
		c.Add(testKey(rand.Intn(1000)), make([]byte, 1+rand.Intn(900)))
		if c.UsedBytes() > 10_000 {
			t.Fatalf("over limit: %d > 10000", c.UsedBytes())
		}
	}
}

// fill 3 slots, touch 1, add 4 -> 2 should be evicted
func TestEvictLRU(t *testing.T) {
	c := New(300)
	var evicted []blockkey.Key
	c.OnEvict = func(k blockkey.Key) { evicted = append(evicted, k) }

	c.Add(testKey(1), make([]byte, 100))
	c.Add(testKey(2), make([]byte, 100))
	c.Add(testKey(3), make([]byte, 100))
	c.Get(testKey(1)) 
	c.Add(testKey(4), make([]byte, 100))

	if c.Has(testKey(2)) {
		t.Errorf("2 not evicted")
	}
	if !c.Has(testKey(1)) || !c.Has(testKey(3)) || !c.Has(testKey(4)) {
		t.Errorf("1, 3 or 4 missing")
	}
	if len(evicted) != 1 || evicted[0] != testKey(2) {
		t.Errorf("OnEvict got %v, want only key 2", evicted)
	}
}

// block bigger than cache -> rejected
func TestBlockTooBig(t *testing.T) {
	c := New(100)
	if c.Add(testKey(1), make([]byte, 101)) {
		t.Errorf("101 byte block accepted into 100 byte cache")
	}
}