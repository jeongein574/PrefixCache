// store benchmarks, runs store nodes in this process over real tcp + rpc
//   go run ./cmd/storebench

package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"p3/internal/blocks"
	"p3/internal/kvstore"
)

func main() {
	sizes := flag.String("sizes", "4096,65536,524288,2097152", "block sizes in bytes for the latency test")
	ops := flag.Int("ops", 200, "puts and gets per block size")
	nodeCounts := flag.String("nodes", "1,2,3,4,6", "store node counts for the throughput test")
	clients := flag.Int("clients", 8, "concurrent clients for the throughput test")
	tpSize := flag.Int("tp-size", 524288, "block size for the throughput test")
	dur := flag.Duration("duration", 3*time.Second, "how long each throughput run lasts")
	flag.Parse()

	fmt.Println("latency, 3 store nodes, 2 copies per block")
	fmt.Printf("%10s %9s %9s %9s %9s\n", "size", "put p50", "put p99", "get p50", "get p99")
	for _, size := range ints(*sizes) {
		latency(size, *ops)
	}

	fmt.Printf("\nget throughput, %d clients, %s blocks, %s per run\n", *clients, human(*tpSize), *dur)
	fmt.Printf("%6s %8s %9s\n", "nodes", "GB/s", "gets/s")
	for _, n := range ints(*nodeCounts) {
		throughput(n, *clients, *tpSize, *dur)
	}
}

// n store nodes on free ports, stopped by the returned func
func startNodes(n int) ([]string, func()) {
	var addrs []string
	var nodes []*kvstore.Node
	for i := 0; i < n; i++ {
		node, err := kvstore.StartNode("127.0.0.1:0", 1<<32)
		if err != nil {
			log.Fatal(err)
		}
		nodes = append(nodes, node)
		addrs = append(addrs, node.Addr)
	}
	return addrs, func() {
		for _, node := range nodes {
			node.Stop()
		}
	}
}

func randKey(rng *rand.Rand) blocks.Key {
	var k blocks.Key
	rng.Read(k[:])
	return k
}

func latency(size, ops int) {
	addrs, stop := startNodes(3)
	defer stop()
	client := kvstore.NewClient(addrs)
	rng := rand.New(rand.NewSource(1))
	data := make([]byte, size)
	rng.Read(data)

	keys := make([]blocks.Key, ops)
	var puts, gets []time.Duration
	for i := range keys {
		keys[i] = randKey(rng)
		start := time.Now()
		if err := client.Put(keys[i], data); err != nil {
			log.Fatal(err)
		}
		puts = append(puts, time.Since(start))
	}
	for _, k := range keys {
		start := time.Now()
		if _, ok := client.Get(k); !ok {
			log.Fatal("get missed")
		}
		gets = append(gets, time.Since(start))
	}
	fmt.Printf("%10s %9s %9s %9s %9s\n", human(size),
		ms(pct(puts, .5)), ms(pct(puts, .99)), ms(pct(gets, .5)), ms(pct(gets, .99)))
}

func throughput(n, clients, size int, dur time.Duration) {
	addrs, stop := startNodes(n)
	defer stop()

	// fill the store first
	rng := rand.New(rand.NewSource(2))
	data := make([]byte, size)
	rng.Read(data)
	keys := make([]blocks.Key, 64)
	loader := kvstore.NewClient(addrs)
	for i := range keys {
		keys[i] = randKey(rng)
		if err := loader.Put(keys[i], data); err != nil {
			log.Fatal(err)
		}
	}

	// each client is like one backend with its own connections
	var bytes, count atomic.Int64
	var wg sync.WaitGroup
	end := time.Now().Add(dur)
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			client := kvstore.NewClient(addrs)
			r := rand.New(rand.NewSource(seed))
			for time.Now().Before(end) {
				if got, ok := client.Get(keys[r.Intn(len(keys))]); ok {
					bytes.Add(int64(len(got)))
					count.Add(1)
				}
			}
		}(int64(c))
	}
	wg.Wait()
	secs := dur.Seconds()
	fmt.Printf("%6d %8.2f %9.0f\n", n, float64(bytes.Load())/secs/1e9, float64(count.Load())/secs)
}

func pct(xs []time.Duration, p float64) time.Duration {
	sort.Slice(xs, func(i, j int) bool { return xs[i] < xs[j] })
	return xs[min(len(xs)-1, int(p*float64(len(xs))))]
}

func ms(d time.Duration) string { return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000) }

func human(n int) string {
	if n >= 1<<20 {
		return fmt.Sprintf("%d MB", n>>20)
	}
	return fmt.Sprintf("%d KB", n>>10)
}

func ints(s string) []int {
	var out []int
	for _, part := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			log.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}