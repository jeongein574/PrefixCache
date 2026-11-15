package kvstore

import (
	"bytes"
	"testing"

	"prefixcache/blockkey"
)

// start n nodes + a client, stopped at end of test
func startCluster(t *testing.T, n int, maxBytes int64) ([]*Node, *Client) {
	var nodes []*Node
	var addrs []string
	for i := 0; i < n; i++ {
		node, err := StartNode("127.0.0.1:0", maxBytes)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(node.Stop)
		nodes = append(nodes, node)
		addrs = append(addrs, node.Addr)
	}
	return nodes, NewClient(addrs)
}

func nodeAt(nodes []*Node, addr string) *Node {
	for _, n := range nodes {
		if n.Addr == addr {
			return n
		}
	}
	return nil
}

// different bytes per key
func blockData(k blockkey.Key) []byte {
	return bytes.Repeat(k[:4], 100)
}

// K1: get returns what was put, unknown key misses
func TestPutGet(t *testing.T) {
	_, client := startCluster(t, 3, 1<<20)
	keys := randKeys(50, 10)
	for _, k := range keys {
		if err := client.Put(k, blockData(k)); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range keys {
		data, found := client.Get(k)
		if !found || !bytes.Equal(data, blockData(k)) {
			t.Fatalf("wrong data for %v", k)
		}
	}
	if _, found := client.Get(randKeys(1, 99)[0]); found {
		t.Fatal("found a key that was never put")
	}
}

// block only lives on its 2 owners
func TestReplicaPlacement(t *testing.T) {
	nodes, client := startCluster(t, 4, 1<<20)
	for _, k := range randKeys(100, 11) {
		client.Put(k, blockData(k))
		owners := client.Owners(k)
		for _, n := range nodes {
			if n.Cache.Has(k) != contains(owners, n.Addr) {
				t.Fatalf("%v on wrong node %s", k, n.Addr)
			}
		}
	}
}

// K2: stops at first gap (0-4 stored, 5 missing, 6 stored -> 5)
func TestLongestPrefixGap(t *testing.T) {
	_, client := startCluster(t, 3, 1<<20)
	keys := randKeys(8, 12)
	for i := 0; i < 5; i++ {
		client.Put(keys[i], blockData(keys[i]))
	}
	client.Put(keys[6], blockData(keys[6]))

	if n := client.LongestPrefix(keys); n != 5 {
		t.Fatalf("LongestPrefix = %d, want 5", n)
	}
}

// K3: one node down, everything still readable
func TestOneNodeCrash(t *testing.T) {
	nodes, client := startCluster(t, 3, 1<<20)
	keys := randKeys(200, 13)
	for _, k := range keys {
		client.Put(k, blockData(k))
	}
	nodes[1].Stop()

	for _, k := range keys {
		if _, found := client.Get(k); !found {
			t.Fatalf("lost %v after 1 crash", k)
		}
	}
}

// K4: both owners down -> miss, put returns error
func TestBothReplicasCrash(t *testing.T) {
	nodes, client := startCluster(t, 3, 1<<20)
	k := randKeys(1, 14)[0]
	client.Put(k, blockData(k))
	for _, owner := range client.Owners(k) {
		nodeAt(nodes, owner).Stop()
	}

	if _, found := client.Get(k); found {
		t.Fatal("expected miss, both owners down")
	}
	if err := client.Put(k, blockData(k)); err == nil {
		t.Fatal("expected put error, both owners down")
	}
}

// K1: corrupt primary -> backup used, corrupt both -> miss
func TestCorruptBlock(t *testing.T) {
	nodes, client := startCluster(t, 3, 1<<20)
	k := randKeys(1, 15)[0]
	client.Put(k, blockData(k))
	owners := client.Owners(k)

	nodeAt(nodes, owners[0]).Cache.Damage(k)
	data, found := client.Get(k)
	if !found || !bytes.Equal(data, blockData(k)) {
		t.Fatal("didn't fall back to good backup")
	}

	nodeAt(nodes, owners[1]).Cache.Damage(k)
	if _, found := client.Get(k); found {
		t.Fatal("returned corrupted data")
	}
}

// put ~3x capacity, no node over limit
func TestNodeMemoryLimit(t *testing.T) {
	nodes, client := startCluster(t, 3, 50_000)
	for _, k := range randKeys(600, 16) {
		client.Put(k, make([]byte, 1000))
	}
	for _, n := range nodes {
		if n.Cache.UsedBytes() > 50_000 {
			t.Fatalf("%s using %d bytes, limit 50000", n.Addr, n.Cache.UsedBytes())
		}
	}
}