package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"p3/internal/gateway"
	"p3/internal/membership"
)

// main starts the reverse proxy: parse the backend list, pick a routing policy, and serve chat completions.
func main() {
	addr := flag.String("addr", ":8080", "listen address")
	backends := flag.String("backends", "", "comma-separated id=host:port list")
	policyName := flag.String("policy", "random", "routing policy: random, round-robin, least-loaded, or cache-aware")
	margin := flag.Int("load-margin", 2, "cache-aware falls back to least-loaded when the best backend is busier by at least this many requests")
	swimAddr := flag.String("swim", "", "udp address for membership; empty keeps swim off")
	peers := flag.String("peers", "", "comma-separated peer gateway URLs; empty keeps index gossip off")
	flag.Parse()

	parsed, err := gateway.ParseBackends(*backends)
	if err != nil {
		log.Fatal(err)
	}

	tree := gateway.NewTree()
	loads := gateway.NewLoads()
	var policy gateway.Policy
	switch *policyName {
	case "random":
		policy = gateway.RandomPolicy{}
	case "round-robin":
		policy = &gateway.RoundRobinPolicy{}
	case "least-loaded":
		policy = gateway.LeastLoadedPolicy{Loads: loads}
	case "cache-aware":
		policy = gateway.CacheAwarePolicy{Tree: tree, Loads: loads, Margin: *margin}
	default:
		log.Fatalf("unsupported policy %q", *policyName)
	}

	gw := gateway.New(policy, parsed, tree, loads)
	if *peers != "" {
		self := fmt.Sprintf("%s@%d", *addr, time.Now().UnixNano())
		gw.Sync(self, splitList(*peers), 200*time.Millisecond)
	}
	if *swimAddr != "" {
		var seeds []string
		for _, b := range parsed {
			seeds = append(seeds, hostport(b.Addr))
		}
		if err := gw.Join(*swimAddr, seeds, membership.DefaultConfig()); err != nil {
			log.Fatal(err)
		}
	}
	log.Printf("gateway listening on %s policy=%s backends=%s", *addr, *policyName, *backends)
	log.Fatal(http.ListenAndServe(*addr, gw))
}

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

func hostport(addr string) string {
	if i := strings.Index(addr, "://"); i >= 0 {
		addr = addr[i+3:]
	}
	return strings.TrimRight(addr, "/")
}
