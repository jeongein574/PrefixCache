package main

import (
	"flag"
	"log"
	"net/http"
	"strings"
	"time"

	"p3/internal/backend"
	"p3/internal/kvstore"
	"p3/internal/membership"
)

// main starts one mock inference server. An empty -store flag leaves the shared KV store off.
func main() {
	addr := flag.String("addr", ":9001", "listen address")
	id := flag.String("id", "b1", "backend id included in the mock reply")
	interval := flag.Duration("token-interval", 150*time.Millisecond, "delay between streamed chunks")
	recompute := flag.Duration("recompute-cost", 20*time.Millisecond, "sleep per recomputed block before the first token")
	memoryMB := flag.Int64("memory-mb", 64, "local KV cache limit in MB")
	memoryKB := flag.Int64("memory-kb", 0, "local KV cache limit in KB, overrides memory-mb if set")
	storeSpec := flag.String("store", "", "comma-separated store host:port; empty keeps the store off")
	gatewayURL := flag.String("gateway", "", "gateway base URL for eviction notices; empty skips them")
	swimAddr := flag.String("swim", "", "udp address for membership; empty keeps swim off")
	swimSeed := flag.String("swim-seed", "", "comma-separated gateway swim addresses")
	flag.Parse()

	if *id == "" {
		log.Fatal("backend id is required")
	}
	if *memoryMB <= 0 {
		log.Fatal("memory-mb must be positive")
	}

	var store backend.Store
	if addrs := splitList(*storeSpec); len(addrs) > 0 {
		store = kvstore.NewClient(addrs)
	}

	memBytes := *memoryMB << 20
	if *memoryKB > 0 {
		memBytes = *memoryKB << 10
	}
	srv := backend.NewServer(*id, *interval, *recompute, memBytes, store)
	srv.Gateway = *gatewayURL
	if *swimAddr != "" {
		cfg := membership.DefaultConfig()
		cfg.Role = "backend"
		if _, err := membership.Start(*swimAddr, splitList(*swimSeed), cfg); err != nil {
			log.Fatal(err)
		}
	}
	log.Printf("backend %s listening on %s recompute=%s store=%q", *id, *addr, *recompute, *storeSpec)
	log.Fatal(http.ListenAndServe(*addr, srv.Handler()))
}

// splitList turns "host:port,host:port" into addresses and drops blank entries.
func splitList(spec string) []string {
	var out []string
	for _, part := range strings.Split(spec, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
