package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"p3/internal/backend"
)

func main() {
	addr := flag.String("addr", ":9001", "listen address")
	id := flag.String("id", "b1", "backend id included in the canned reply")
	interval := flag.Duration("token-interval", 150*time.Millisecond, "delay between streamed chunks")
	flag.Parse()

	if *id == "" {
		log.Fatal("backend id is required")
	}

	srv := &backend.Server{ID: *id, TokenInterval: *interval}
	log.Printf("backend %s listening on %s", *id, *addr)
	log.Fatal(http.ListenAndServe(*addr, srv.Handler()))
}
