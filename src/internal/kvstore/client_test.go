package kvstore

import (
	"bytes"
	"crypto/sha256"
	"io"
	"net"
	"net/rpc"
	"testing"
	"time"

	"p3/internal/blocks"
	"p3/internal/transport"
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

// nodeAt finds the test node listening on addr.
func nodeAt(nodes []*Node, addr string) *Node {
	for _, n := range nodes {
		if n.Addr == addr {
			return n
		}
	}
	return nil
}

// different bytes per key
func blockData(k blocks.Key) []byte {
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

// K1: block corrupted on the way in -> node refuses it
func TestCorruptInTransit(t *testing.T) {
	nodes, _ := startCluster(t, 1, 1<<20)
	k := randKeys(1, 20)[0]
	data := blockData(k)

	conn, err := rpc.Dial("tcp", nodes[0].Addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	bad := append([]byte{}, data...)
	bad[0] ^= 0xff // flip a byte, keep old checksum
	var reply PutReply
	err = conn.Call("Store.Put", PutArgs{Key: k, Data: bad, Checksum: sha256.Sum256(data)}, &reply)
	if err != nil {
		t.Fatal(err)
	}
	if reply.Saved || nodes[0].Cache.Has(k) {
		t.Fatal("node saved a corrupted block")
	}
}

// node that accepts conns but never replies
func hungNode(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go io.Copy(io.Discard, c)
		}
	}()
	return l.Addr().String()
}

// hung primary -> get still works from backup, doesn't block forever
func TestHungNodeTimeout(t *testing.T) {
	nodes, _ := startCluster(t, 2, 1<<20)
	hung := hungNode(t)
	client := NewClient([]string{nodes[0].Addr, nodes[1].Addr, hung})

	// find a key whose primary is the hung node
	k := randKeys(1, 21)[0]
	for _, c := range randKeys(500, 22) {
		if client.Owners(c)[0] == hung {
			k = c
			break
		}
	}
	if client.Owners(k)[0] != hung {
		t.Fatal("no key with hung primary")
	}
	client.Put(k, blockData(k))

	start := time.Now()
	data, found := client.Get(k)
	took := time.Since(start)
	if !found || !bytes.Equal(data, blockData(k)) {
		t.Fatal("didn't get block from backup")
	}
	if took > time.Second {
		t.Fatalf("get took %v, timeout not working", took)
	}
	t.Logf("get with hung primary took %v", took)
}

// cluster where the client goes through fault injection
func faultyCluster(t *testing.T, n int) ([]*Node, *Client, *transport.Faults) {
	nodes, client := startCluster(t, n, 1<<20)
	f := transport.New(7)
	client.Dial = f.Dial
	return nodes, client, f
}

// K3: one replica partitioned -> every block still readable
func TestPartitionOneReplica(t *testing.T) {
	nodes, client, f := faultyCluster(t, 3)
	keys := randKeys(100, 30)
	for _, k := range keys {
		client.Put(k, blockData(k))
	}
	f.Partition(nodes[0].Addr)

	for _, k := range keys {
		data, found := client.Get(k)
		if !found || !bytes.Equal(data, blockData(k)) {
			t.Fatalf("lost %v with 1 node partitioned", k)
		}
	}
}

// K1: 30% drops -> right data or miss, never wrong
func TestDropsNeverWrongData(t *testing.T) {
	_, client, f := faultyCluster(t, 3)
	keys := randKeys(100, 31)
	for _, k := range keys {
		client.Put(k, blockData(k))
	}
	f.SetDrop(0.3)

	misses := 0
	for _, k := range keys {
		data, found := client.Get(k)
		if !found {
			misses++
			continue
		}
		if !bytes.Equal(data, blockData(k)) {
			t.Fatalf("wrong data for %v under drops", k)
		}
	}
	t.Logf("30%% drops: %d/100 misses", misses)
}

// heal -> client redials, block readable again
func TestHealReconnects(t *testing.T) {
	nodes, client, f := faultyCluster(t, 3)
	k := randKeys(1, 32)[0]
	client.Put(k, blockData(k))

	f.Partition(nodes[0].Addr, nodes[1].Addr, nodes[2].Addr)
	if _, found := client.Get(k); found {
		t.Fatal("got data with every node partitioned")
	}
	f.HealAll()
	if _, found := client.Get(k); !found {
		t.Fatal("still missing after heal")
	}
}