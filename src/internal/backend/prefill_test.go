package backend

import (
	"bytes"
	"math/rand"
	"strings"
	"testing"
	"time"

	"p3/internal/blocks"
	"p3/internal/history"
	"p3/internal/kvstore"
	"p3/internal/lru"
	"p3/internal/transport"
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

// newBackend is a backend with a large local cache and the given store.
func newBackend(s Store) *Backend {
	return &Backend{Memory: lru.New(1 << 30), Store: s, BlockSize: kvSize}
}

// shared system prompt + user part
func makePrompt(user string) []blocks.Key {
	sys := strings.Repeat("You are a helpful assistant. ", 25)
	return blocks.Split(sys + strings.Repeat(user, 200))
}

// blocks == FakeKV
func checkBlocks(t *testing.T, keys []blocks.Key, blocks [][]byte) {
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

// commonPrefix counts how many leading keys two prompts share.
func commonPrefix(a, b []blocks.Key) int {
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

// LongestPrefix pretends every key is present.
func (badStore) LongestPrefix(keys []blocks.Key) int { return len(keys) }

// Get always misses, as if the block was evicted after the prefix check.
func (badStore) Get(blocks.Key) ([]byte, bool) { return nil, false }

// Put drops the write.
func (badStore) Put(blocks.Key, []byte) error { return nil }

// K2: evicted after check -> recompute
func TestEvictedAfterCheck(t *testing.T) {
	keys := makePrompt("erin ")
	res := newBackend(badStore{}).Prefill(keys)
	if res.Recomputed != len(keys) {
		t.Fatalf("should recompute all: %+v", res)
	}
	checkBlocks(t, keys, res.Blocks)
}

// TestFetchCost checks that a slow store is skipped and a fast store is used.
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

// LongestPrefix records how many keys the backend asked about, then forwards the call.
func (s *spyStore) LongestPrefix(keys []blocks.Key) int {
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

// K4, K5: store partitioned -> recompute all, same output
func TestStorePartitioned(t *testing.T) {
	nodes, s := setupStore(t)
	f := transport.New(9)
	s.Dial = f.Dial
	keys := makePrompt("hank ")
	newBackend(s).Prefill(keys)
	for _, n := range nodes {
		f.Partition(n.Addr)
	}

	res := newBackend(s).Prefill(keys)
	if res.Recomputed != len(keys) {
		t.Fatalf("should recompute all: %+v", res)
	}
	checkBlocks(t, keys, res.Blocks)
}

// random prompts through a crash, then drops and delays, then check K1 K2 K3 K5 on the history
func TestHistoryUnderFaults(t *testing.T) {
	rec := &history.Recorder{}
	nodes, s := setupStore(t)
	f := transport.New(21)
	s.Dial = f.Dial
	s.History = rec

	rng := rand.New(rand.NewSource(21))
	users := []string{"alice ", "bobby ", "carol ", "dave "}
	run := func(n int) {
		for i := 0; i < n; i++ {
			b := newBackend(s)
			b.History = rec
			b.Prefill(makePrompt(users[rng.Intn(len(users))]))
		}
	}

	run(20)
	nodes[0].Stop()
	rec.Add(history.Event{Op: "crash", Node: nodes[0].Addr})
	run(20)

	f.SetDrop(0.2)
	f.SetDelay(time.Millisecond, 2*time.Millisecond)
	rec.Add(history.Event{Op: "fault"})
	run(20)

	evs := rec.Events()
	if bad := history.CheckAll(evs); len(bad) > 0 {
		t.Fatalf("%d violations, first %s", len(bad), bad[0])
	}
	t.Logf("checked %d events, no violations", len(evs))
}

// 4 backends while random faults hit the store, checks K1 K2 K5
func TestHistoryRandomFaults(t *testing.T) {
	rec := &history.Recorder{}
	nodes, s := setupStore(t)
	f := transport.New(7)
	s.Dial = f.Dial
	s.History = rec

	users := []string{"alice ", "bobby ", "carol ", "dave ", "erin "}
	stop := make(chan struct{})
	done := make(chan struct{})
	for w := 0; w < 4; w++ {
		go func(w int) {
			rng := rand.New(rand.NewSource(int64(w)))
			for {
				select {
				case <-stop:
					done <- struct{}{}
					return
				default:
				}
				b := newBackend(s)
				b.History = rec
				b.Prefill(makePrompt(users[rng.Intn(len(users))]))
			}
		}(w)
	}

	rng := rand.New(rand.NewSource(7))
	alive := append([]*kvstore.Node{}, nodes...)
	addrs := func() []string {
		var out []string
		for _, n := range alive {
			out = append(out, n.Addr)
		}
		return out
	}
	for step := 0; step < 30; step++ {
		rec.Add(history.Event{Op: "fault"})
		switch rng.Intn(6) {
		case 0:
			f.SetDrop([]float64{0, 0.1, 0.3}[rng.Intn(3)])
		case 1:
			f.SetDelay(time.Duration(rng.Intn(3))*time.Millisecond, time.Millisecond)
		case 2:
			f.SetBandwidth([]int64{0, 1 << 20, 10 << 20}[rng.Intn(3)])
		case 3:
			f.Partition(alive[rng.Intn(len(alive))].Addr)
		case 4:
			f.HealAll()
		case 5:
			// crash one node and add a fresh one, at most 3 alive
			if len(alive) > 1 && rng.Intn(2) == 0 {
				i := rng.Intn(len(alive))
				alive[i].Stop()
				rec.Add(history.Event{Op: "crash", Node: alive[i].Addr})
				alive = append(alive[:i], alive[i+1:]...)
			} else if len(alive) < 3 {
				n, err := kvstore.StartNode("127.0.0.1:0", 1<<30)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(n.Stop)
				alive = append(alive, n)
			}
			s.SetNodes(addrs())
			for _, n := range alive {
				go n.Rebalance(addrs())
			}
		}
		time.Sleep(30 * time.Millisecond)
	}
	close(stop)
	for w := 0; w < 4; w++ {
		<-done
	}

	evs := rec.Events()
	if bad := history.CheckAll(evs); len(bad) > 0 {
		t.Fatalf("%d violations, first %s", len(bad), bad[0])
	}
	t.Logf("checked %d events, no violations", len(evs))
}