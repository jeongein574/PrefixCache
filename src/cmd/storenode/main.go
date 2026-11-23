// go run ./cmd/storenode -addr 127.0.0.1:7001 -limit-mb 512

package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"

	"p3/internal/kvstore"
	"p3/internal/membership"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:7001", "listen addr")
	limitMB := flag.Int64("limit-mb", 512, "memory limit (MB)")
	seeds := flag.String("seeds", "", "store addrs to join, comma separated")
	flag.Parse()

	node, err := kvstore.StartNode(*addr, *limitMB*1024*1024)
	if err != nil {
		fmt.Println("start failed:", err)
		os.Exit(1)
	}
	if *seeds != "" {
		if err := node.JoinCluster(strings.Split(*seeds, ","), membership.DefaultConfig()); err != nil {
			fmt.Println("swim failed:", err)
			os.Exit(1)
		}
	}
	fmt.Printf("store node on %s, limit %d MB\n", node.Addr, *limitMB)

	// ctrl+c to crash
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt)
	<-stop

	node.Stop()
	fmt.Println("stopped")
}