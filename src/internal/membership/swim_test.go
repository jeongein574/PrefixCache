package membership

import (
	"sync"
	"testing"
	"time"

	"p3/internal/transport"
)

// short timings so tests are fast
func testConfig(f *transport.Faults) Config {
	return Config{
		Period:         30 * time.Millisecond,
		PingTimeout:    10 * time.Millisecond,
		SuspectTimeout: 300 * time.Millisecond,
		IndirectK:      2,
		Faults:         f,
	}
}

// n nodes that only know node 0 at start
func startNodes(t *testing.T, n int, cfg Config) []*Node {
	first, err := Start("127.0.0.1:0", nil, cfg)
	if err != nil {
		t.Fatal(err)
	}
	nodes := []*Node{first}
	for i := 1; i < n; i++ {
		node, err := Start("127.0.0.1:0", []string{first.Addr()}, cfg)
		if err != nil {
			t.Fatal(err)
		}
		nodes = append(nodes, node)
	}
	t.Cleanup(func() {
		for _, node := range nodes {
			node.stopOnce()
		}
	})
	return nodes
}

func (n *Node) stopOnce() {
	select {
	case <-n.stop:
	default:
		n.Stop()
	}
}

// what node thinks addr is
func stateOf(node *Node, addr string) (Member, bool) {
	for _, m := range node.Members() {
		if m.Addr == addr {
			return m, true
		}
	}
	return Member{}, false
}

// poll until cond is true or time runs out
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) time.Duration {
	start := time.Now()
	for time.Since(start) < timeout {
		if cond() {
			return time.Since(start)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
	return 0
}

// everyone finds everyone through gossip
func TestJoin(t *testing.T) {
	nodes := startNodes(t, 5, testConfig(nil))
	waitFor(t, 3*time.Second, "all 5 nodes", func() bool {
		for _, n := range nodes {
			if len(n.Live()) != 5 {
				return false
			}
		}
		return true
	})
}

// S6 crashed node gets marked dead everywhere
func TestCrashDetected(t *testing.T) {
	nodes := startNodes(t, 4, testConfig(nil))
	waitFor(t, 3*time.Second, "join", func() bool { return len(nodes[0].Live()) == 4 })

	victim := nodes[3]
	victim.Stop()
	took := waitFor(t, 3*time.Second, "victim dead everywhere", func() bool {
		for _, n := range nodes[:3] {
			if m, _ := stateOf(n, victim.Addr()); m.State != Dead {
				return false
			}
		}
		return true
	})
	t.Logf("detected in %v", took)
}

// 10% drops, suspicion and refute keep live nodes from being marked dead
func TestNoFalseDeaths(t *testing.T) {
	f := transport.New(11)
	nodes := startNodes(t, 4, testConfig(f))
	waitFor(t, 3*time.Second, "join", func() bool { return len(nodes[0].Live()) == 4 })

	f.SetDrop(0.1)
	end := time.Now().Add(2 * time.Second)
	for time.Now().Before(end) {
		for _, n := range nodes {
			for _, m := range n.Members() {
				if m.State == Dead {
					t.Fatalf("%s thinks live node %s is dead", n.Addr(), m.Addr)
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// partitioned node is marked dead, then rejoins with a new incarnation after heal
func TestPartitionHeal(t *testing.T) {
	f := transport.New(12)
	nodes := startNodes(t, 4, testConfig(f))
	waitFor(t, 3*time.Second, "join", func() bool { return len(nodes[0].Live()) == 4 })

	cut := nodes[3].Addr()
	before, _ := stateOf(nodes[0], cut)
	f.Partition(cut)
	waitFor(t, 3*time.Second, "cut node dead", func() bool {
		m, _ := stateOf(nodes[0], cut)
		return m.State == Dead
	})

	f.Heal(cut)
	waitFor(t, 3*time.Second, "cut node back", func() bool {
		m, _ := stateOf(nodes[0], cut)
		return m.State == Alive && m.Incarnation > before.Incarnation
	})
}

// restart on same addr gets a new incarnation, used by the gateway for fencing
func TestRestartNewIncarnation(t *testing.T) {
	var mu sync.Mutex
	var seen []Member
	cfg := testConfig(nil)
	watch := cfg
	watch.OnChange = func(m Member) {
		mu.Lock()
		seen = append(seen, m)
		mu.Unlock()
	}

	watcher, err := Start("127.0.0.1:0", nil, watch)
	if err != nil {
		t.Fatal(err)
	}
	defer watcher.Stop()
	old, err := Start("127.0.0.1:0", []string{watcher.Addr()}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	addr := old.Addr()
	waitFor(t, 3*time.Second, "join", func() bool { return len(watcher.Live()) == 2 })
	oldInc, _ := stateOf(watcher, addr)

	old.Stop()
	waitFor(t, 3*time.Second, "old node dead", func() bool {
		m, _ := stateOf(watcher, addr)
		return m.State == Dead
	})

	restarted, err := Start(addr, []string{watcher.Addr()}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Stop()
	waitFor(t, 3*time.Second, "new incarnation", func() bool {
		m, _ := stateOf(watcher, addr)
		return m.State == Alive && m.Incarnation > oldInc.Incarnation
	})

	mu.Lock()
	defer mu.Unlock()
	sawDead := false
	for _, m := range seen {
		if m.Addr == addr && m.State == Dead {
			sawDead = true
		}
	}
	if !sawDead {
		t.Fatal("OnChange never saw dead")
	}
}

// LiveWith only returns members with that role
func TestRoles(t *testing.T) {
	store := testConfig(nil)
	store.Role = "store"
	backend := testConfig(nil)
	backend.Role = "backend"

	a, _ := Start("127.0.0.1:0", nil, store)
	b, _ := Start("127.0.0.1:0", []string{a.Addr()}, store)
	c, _ := Start("127.0.0.1:0", []string{a.Addr()}, backend)
	defer a.Stop()
	defer b.Stop()
	defer c.Stop()

	waitFor(t, 3*time.Second, "2 stores and 1 backend", func() bool {
		return len(c.LiveWith("store")) == 2 && len(a.LiveWith("backend")) == 1
	})
}
