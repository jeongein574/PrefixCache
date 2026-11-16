package gateway

import (
	"testing"

	"p3/internal/blocks"
)

// TestCacheAwarePicksLongestPrefix checks that the backend with the longer cached prefix is chosen.
func TestCacheAwarePicksLongestPrefix(t *testing.T) {
	blockKeys := makeKeys(4)
	tree := NewTree()
	loads := NewLoads()
	tree.Add("b1", blockKeys[:2])
	tree.Add("b2", blockKeys[:4])

	policy := CacheAwarePolicy{Tree: tree, Loads: loads, Margin: 2}
	got, err := policy.Route(blockKeys, []BackendID{"b1", "b2"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Backend != "b2" || got.PredictedBlocks != 4 {
		t.Fatalf("got %+v, want b2 with 4 blocks", got)
	}
}

// TestCacheAwareFallsBackWhenBusy checks that a busy cache hit loses to the least-loaded backend.
func TestCacheAwareFallsBackWhenBusy(t *testing.T) {
	blockKeys := makeKeys(4)
	tree := NewTree()
	loads := NewLoads()
	tree.Add("b1", blockKeys[:2])
	tree.Add("b2", blockKeys[:4])
	loads.Inc("b2")
	loads.Inc("b2")

	policy := CacheAwarePolicy{Tree: tree, Loads: loads, Margin: 2}
	got, err := policy.Route(blockKeys, []BackendID{"b1", "b2"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Backend != "b1" {
		t.Fatalf("got %+v, want least-loaded b1", got)
	}
}

// TestLeastLoaded checks that routing ignores keys and picks the backend with fewer in-flight requests.
func TestLeastLoaded(t *testing.T) {
	loads := NewLoads()
	loads.Inc("b1")
	loads.Inc("b1")
	loads.Inc("b1")
	loads.Inc("b2")
	got, err := (LeastLoadedPolicy{Loads: loads}).Route(nil, []BackendID{"b1", "b2"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Backend != "b2" {
		t.Fatalf("got %s, want b2", got.Backend)
	}
}

// makeKeys builds n distinct block keys so these tests do not depend on hashing prompt text.
func makeKeys(n int) []blocks.Key {
	keys := make([]blocks.Key, n)
	for i := range keys {
		keys[i][0] = byte(i + 1)
	}
	return keys
}
