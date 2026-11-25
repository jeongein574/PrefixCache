package backend

import (
	"bytes"
	"net/http/httptest"
	"testing"

	"p3/internal/blocks"
	"p3/internal/gateway"
)

// TestEvictDropsLongestPrefix checks that a block thrown out of the local cache
// is no longer part of that backend's longest prefix.
func TestEvictDropsLongestPrefix(t *testing.T) {
	var keys [2]blocks.Key
	keys[0][0] = 1
	keys[1][0] = 2

	tree := gateway.NewTree()
	loads := gateway.NewLoads()
	tree.Add("b1", keys[:])
	tree.Add("b2", keys[:1])
	policy := gateway.CacheAwarePolicy{Tree: tree, Loads: loads, Margin: 2}
	front := httptest.NewServer(gateway.New(policy, nil, tree, loads))
	defer front.Close()

	before, err := policy.Route(keys[:], []gateway.BackendID{"b1", "b2"})
	if err != nil {
		t.Fatal(err)
	}
	if before.Backend != "b1" || before.PredictedBlocks != 2 {
		t.Fatalf("before %+v, want b1 with 2 blocks", before)
	}

	srv := NewServer("b1", 0, 0, fakeBlockBytes, nil)
	srv.Gateway = front.URL
	data := bytes.Repeat([]byte{1}, fakeBlockBytes)
	if !srv.Cache.Memory.Add(keys[0], data) || !srv.Cache.Memory.Add(keys[1], data) {
		t.Fatal("cache add failed")
	}

	after, err := policy.Route(keys[:], []gateway.BackendID{"b1", "b2"})
	if err != nil {
		t.Fatal(err)
	}
	if after.Backend != "b2" || after.PredictedBlocks != 1 {
		t.Fatalf("after %+v, want b2 with 1 block", after)
	}
}
