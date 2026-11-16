// go run ./cmd/storenode -addr 127.0.0.1:7001 -limit-mb 512

package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"

	"p3/internal/kvstore"
)

// main starts one RAM-backed store node and blocks until Ctrl+C, then closes its listener.
func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "listen addr")
	limitMB := flag.Int64("limit-mb", 512, "memory limit (MB)")
	flag.Parse()

	node, err := kvstore.StartNode(*addr, *limitMB*1024*1024)
	if err != nil {
		fmt.Println("start failed:", err)
		os.Exit(1)
	}
	fmt.Printf("store node on %s, limit %d MB\n", node.Addr, *limitMB)

	// wait for ctrl+c
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop

	node.Stop()
	fmt.Println("stopped")
}
