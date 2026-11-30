// swim benchmark, crash detection time and false deaths vs packet loss
//   go run ./cmd/swimbench

package main

import (
	"flag"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"p3/internal/membership"
	"p3/internal/transport"
)

func main() {
	losses := flag.String("loss", "0,0.05,0.1,0.2,0.3", "packet loss rates to try")
	n := flag.Int("nodes", 8, "cluster size")
	quiet := flag.Duration("quiet", 10*time.Second, "no-crash window for counting false deaths")
	crashes := flag.Int("crashes", 3, "crashes timed per loss rate")
	flag.Parse()

	cfg := membership.DefaultConfig()
	fmt.Printf("%d nodes, period %s, ping timeout %s, suspect timeout %s\n",
		*n, cfg.Period, cfg.PingTimeout, cfg.SuspectTimeout)
	fmt.Printf("%6s %12s %12s %12s %10s\n", "loss", "detect p50", "detect max", "false dead", "suspects")
	for _, s := range strings.Split(*losses, ",") {
		loss, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
		if err != nil {
			log.Fatal(err)
		}
		run(loss, *n, *quiet, *crashes)
	}
}

func run(loss float64, n int, quiet time.Duration, crashes int) {
	f := transport.New(1)
	var mu sync.Mutex
	crashed := map[string]bool{}
	falseDead, suspects := 0, 0

	cfg := membership.DefaultConfig()
	cfg.Faults = f
	cfg.OnChange = func(m membership.Member) {
		mu.Lock()
		defer mu.Unlock()
		if crashed[m.Addr] {
			return
		}
		switch m.State {
		case membership.Dead:
			falseDead++
		case membership.Suspect:
			suspects++
		}
	}

	var nodes []*membership.Node
	for i := 0; i < n; i++ {
		var seeds []string
		if i > 0 {
			seeds = []string{nodes[0].Addr()}
		}
		node, err := membership.Start("127.0.0.1:0", seeds, cfg)
		if err != nil {
			log.Fatal(err)
		}
		nodes = append(nodes, node)
	}
	defer func() {
		for _, node := range nodes {
			mu.Lock()
			dead := crashed[node.Addr()]
			mu.Unlock()
			if !dead {
				node.Stop()
			}
		}
	}()

	// join with no loss, then turn loss on
	waitFor(10*time.Second, func() bool {
		for _, node := range nodes {
			if len(node.Live()) != n {
				return false
			}
		}
		return true
	})
	mu.Lock()
	falseDead, suspects = 0, 0
	mu.Unlock()
	f.SetDrop(loss)

	time.Sleep(quiet)
	mu.Lock()
	quietDead, quietSuspects := falseDead, suspects
	mu.Unlock()

	// crash nodes one at a time from the end
	var times []time.Duration
	for c := 0; c < crashes; c++ {
		victim := nodes[n-1-c]
		mu.Lock()
		crashed[victim.Addr()] = true
		mu.Unlock()
		victim.Stop()
		start := time.Now()
		ok := waitFor(30*time.Second, func() bool {
			for _, node := range nodes[:n-1-c] {
				if stateOf(node, victim.Addr()) != membership.Dead {
					return false
				}
			}
			return true
		})
		if ok {
			times = append(times, time.Since(start))
		}
	}

	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	p50, max := "timeout", "timeout"
	if len(times) > 0 {
		p50 = times[len(times)/2].Round(10 * time.Millisecond).String()
		max = times[len(times)-1].Round(10 * time.Millisecond).String()
	}
	fmt.Printf("%5.0f%% %12s %12s %12d %10d\n", loss*100, p50, max, quietDead, quietSuspects)
}

func stateOf(node *membership.Node, addr string) membership.State {
	for _, m := range node.Members() {
		if m.Addr == addr {
			return m.State
		}
	}
	return membership.Alive
}

func waitFor(limit time.Duration, cond func() bool) bool {
	for end := time.Now().Add(limit); time.Now().Before(end); {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}