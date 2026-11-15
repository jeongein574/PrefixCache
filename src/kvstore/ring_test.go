package kvstore

import (
	"fmt"
	"math/rand"
	"testing"

	"prefixcache/blockkey"
)

// n random keys, fixed seed so runs are repeatable
func randKeys(n int, seed int64) []blockkey.Key {
	r := rand.New(rand.NewSource(seed))
	keys := make([]blockkey.Key, n)
	for i := range keys {
		r.Read(keys[i][:])
	}
	return keys
}

// n fake node addrs
func nodeAddrs(n int) []string {
	var addrs []string
	for i := 1; i <= n; i++ {
		addrs = append(addrs, fmt.Sprintf("10.0.0.%d:7000", i))
	}
	return addrs
}

// every block gets 2 distinct owners
func TestTwoOwners(t *testing.T) {
	ring := NewRing(nodeAddrs(5), 64)
	for _, k := range randKeys(1000, 1) {
		owners := ring.Owners(k, 2)
		if len(owners) != 2 || owners[0] == owners[1] {
			t.Fatalf("bad owners %v", owners)
		}
	}
}

// no node gets more than 1.5x fair share
func TestLoadBalance(t *testing.T) {
	ring := NewRing(nodeAddrs(5), 64)
	count := map[string]int{}
	for _, k := range randKeys(50_000, 2) {
		count[ring.Owners(k, 1)[0]]++
	}
	fair := 50_000 / 5
	for n, c := range count {
		if c > fair*3/2 {
			t.Errorf("%s has %d blocks, fair is %d", n, c, fair)
		}
	}
}

// 5 -> 6 nodes should move < 2/N = 40% of copies
func TestAddNodeMovement(t *testing.T) {
	before := NewRing(nodeAddrs(5), 64)
	after := NewRing(nodeAddrs(6), 64)
	keys := randKeys(20_000, 3)

	moved := 0
	for _, k := range keys {
		old := before.Owners(k, 2)
		for _, o := range after.Owners(k, 2) {
			if !contains(old, o) {
				moved++
			}
		}
	}
	frac := float64(moved) / float64(len(keys)*2)
	t.Logf("moved %.1f%% of copies", frac*100)
	if frac > 0.4 {
		t.Errorf("moved %.1f%%, want < 40%%", frac*100)
	}
}