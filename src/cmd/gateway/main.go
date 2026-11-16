package main

import (
	"flag"
	"log"
	"net/http"

	"p3/internal/gateway"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	backends := flag.String("backends", "", "comma-separated id=host:port list")
	policyName := flag.String("policy", "random", "routing policy (only random is implemented)")
	flag.Parse()

	if *policyName != "random" {
		log.Fatalf("unsupported policy %q", *policyName)
	}

	parsed, err := gateway.ParseBackends(*backends)
	if err != nil {
		log.Fatal(err)
	}

	gw := gateway.New(gateway.RandomPolicy{}, parsed)
	log.Printf("gateway listening on %s policy=%s backends=%s", *addr, *policyName, *backends)
	log.Fatal(http.ListenAndServe(*addr, gw))
}
