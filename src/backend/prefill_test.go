package backend

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"prefixcache/blockkey"
	"prefixcache/kvstore"
	"prefixcache/lru"
)

const kvSize = 4096 // small for speed

// 3 nodes + client
func setupStore(t *testing.T) ([]*kvstore.Node, *kvstore.Client) {
	var nodes []*kvstore.Node
	var addrs []string
	for i := 0; i < 3; i++ {
		n, err := kvstore.StartNode("127.0.0.1:0", 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(n.Stop)
		nodes = append(nodes, n)
		addrs = append(addrs, n.Addr)
	}
	return nodes, kvstore.NewClient(addrs)
}

func newBackend(s Store) *Backend {
	return &Backend{Memory: lru.New(1 << 30), Store: s, BlockSize: kvSize}
}

// shared system prompt + user part
func makePrompt(user string) []blockkey.Key {
	sys := strings.Repeat("You are a helpful assistant. ", 25)
	return blockkey.MakeKeys(sys + strings.Repeat(user, 200))
}

// blocks == FakeKV
func checkBlocks(t *testing.T, keys []blockkey.Key, blocks [][]byte) {
	t.Helper()
	if len(blocks) != len(keys) {
		t.Fatalf("got %d blocks, want %d", len(blocks), len(keys))
	}
	for i, k := range keys {
		if !bytes.Equal(blocks[i], FakeKV(k, kvSize)) {
			t.Fatalf("block %d wrong", i)
		}
	}
}

func commonPrefix(a, b []blockkey.Key) int {
	n := 0
	for n < len(a) && n < len(b) && a[n] == b[n] {
		n++
	}
	return n
}

// cold -> recompute, warm -> memory, other backend -> store
func TestColdWarmRemote(t *testing.T) {
	_, s := setupStore(t)
	keys := makePrompt("alice ")
	b1, b2 := newBackend(s), newBackend(s)

	res := b1.Prefill(keys)
	if res.Recomputed != len(keys) {
		t.Fatalf("cold: %+v", res)
	}
	res = b1.Prefill(keys)
	if res.FromMemory != len(keys) {
		t.Fatalf("warm: %+v", res)
	}
	res = b2.Prefill(keys)
	if res.FromStore != len(keys) {
		t.Fatalf("remote: %+v", res)
	}
}

// bob reuses alice's system prompt
func TestSharedPrefix(t *testing.T) {
	_, s := setupStore(t)
	alice, bob := makePrompt("alice "), makePrompt("bobby ")
	n := commonPrefix(alice, bob)

	newBackend(s).Prefill(alice)
	res := newBackend(s).Prefill(bob)
	if res.FromStore != n || res.Recomputed != len(bob)-n {
		t.Fatalf("got %+v, expected %d from store", res, n)
	}
}

// K5: same output from every source
func TestSameOutput(t *testing.T) {
	_, s := setupStore(t)
	keys := makePrompt("carol ")
	b := newBackend(s)

	checkBlocks(t, keys, b.Prefill(keys).Blocks)               // recomputed
	checkBlocks(t, keys, b.Prefill(keys).Blocks)               // memory
	checkBlocks(t, keys, newBackend(s).Prefill(keys).Blocks)   // store
	checkBlocks(t, keys, newBackend(nil).Prefill(keys).Blocks) // no store
}

// K4: 2/3 nodes down -> still correct
func TestPartialStoreCrash(t *testing.T) {
	nodes, s := setupStore(t)
	keys := makePrompt("dave ")
	newBackend(s).Prefill(keys)
	nodes[0].Stop()
	nodes[1].Stop()

	res := newBackend(s).Prefill(keys)
	checkBlocks(t, keys, res.Blocks)
	t.Logf("store=%d recomputed=%d", res.FromStore, res.Recomputed)
}

// K4, K5: store down -> recompute all
func TestStoreDown(t *testing.T) {
	nodes, s := setupStore(t)
	keys := makePrompt("gina ")
	newBackend(s).Prefill(keys)
	for _, n := range nodes {
		n.Stop()
	}

	res := newBackend(s).Prefill(keys)
	if res.Recomputed != len(keys) {
		t.Fatalf("should recompute all: %+v", res)
	}
	checkBlocks(t, keys, res.Blocks)
}

// LongestPrefix says yes, Get misses
type badStore struct{}

func (badStore) LongestPrefix(keys []blockkey.Key) int { return len(keys) }
func (badStore) Get(blockkey.Key) ([]byte, bool)       { return nil, false }
func (badStore) Put(blockkey.Key, []byte) error        { return nil }

// K2: evicted after check -> recompute
func TestEvictedAfterCheck(t *testing.T) {
	keys := makePrompt("erin ")
	res := newBackend(badStore{}).Prefill(keys)
	if res.Recomputed != len(keys) {
		t.Fatalf("should recompute all: %+v", res)
	}
	checkBlocks(t, keys, res.Blocks)
}

func TestFetchCost(t *testing.T) {
	_, s := setupStore(t)
	keys := makePrompt("frank ")
	newBackend(s).Prefill(keys)

	// slow fetch -> recompute
	b := newBackend(s)
	b.FetchCost, b.RecomputeCost = 50*time.Millisecond, 10*time.Millisecond
	if res := b.Prefill(keys); res.FromStore != 0 {
		t.Fatalf("slow fetch: %+v", res)
	}

	// fast fetch -> fetch
	b = newBackend(s)
	b.FetchCost, b.RecomputeCost = 2*time.Millisecond, 10*time.Millisecond
	if res := b.Prefill(keys); res.FromStore != len(keys) {
		t.Fatalf("fast fetch: %+v", res)
	}
}

// counts keys passed to LongestPrefix
type spyStore struct {
	Store
	n int
}

func (s *spyStore) LongestPrefix(keys []blockkey.Key) int {
	s.n = len(keys)
	return s.Store.LongestPrefix(keys)
}

// only asks store about keys not in memory
func TestOnlyAskRemaining(t *testing.T) {
	_, s := setupStore(t)
	alice, bob := makePrompt("alice "), makePrompt("bobby ")
	shared := commonPrefix(alice, bob)

	spy := &spyStore{Store: s}
	b := newBackend(spy)
	b.Prefill(alice)
	b.Prefill(bob)
	if spy.n != len(bob)-shared {
		t.Fatalf("asked about %d keys, want %d", spy.n, len(bob)-shared)
	}
}