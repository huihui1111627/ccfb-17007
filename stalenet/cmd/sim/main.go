// Command sim runs the stale-connection simulation: real-socket upstreams,
// silent middleboxes and an instrumented pooled gateway, with a live dashboard.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"stalenet/internal/config"
	"stalenet/internal/dashboard"
	"stalenet/internal/events"
	"stalenet/internal/simulator"
	"stalenet/internal/store"
)

func main() {
	addr := flag.String("http", ":8080", "dashboard listen address")
	auto := flag.Bool("auto", false, "run all phases sequentially at startup, then keep serving the dashboard")
	flag.Parse()

	sink := events.NewSink(200_000)
	st := store.New(sink)
	run := simulator.New(sink, st)
	if err := run.Start(); err != nil {
		log.Fatalf("start topology: %v", err)
	}
	defer run.Stop()

	log.Printf("topology up: %d upstreams, %d behind middleboxes",
		len(run.Upstreams()), countMiddleboxes(run.Upstreams()))

	if *auto {
		go func() {
			time.Sleep(500 * time.Millisecond)
			for _, ph := range run.Phases() {
				log.Printf("=== phase %s starting (%s) ===", ph.Name, ph.Duration)
				run.RunPhase(ph, nil)
				log.Printf("=== phase %s done ===", ph.Name)
			}
			base, per := run.RecommendedGateway()
			log.Printf("=== phase 3-recommended-tuned starting ===")
			run.RunPhase(config.PhaseConfig{Name: "3-recommended-tuned",
				Duration: 45 * time.Second, Gateway: base, Reuse: config.RetrySafeOnly}, per)
			log.Printf("=== recommended phase done; dashboard: http://localhost%s ===", *addr)
		}()
	}

	srv := dashboard.New(st, sink, run)
	fmt.Fprintf(os.Stderr, "dashboard: http://localhost%s\n", *addr)
	log.Fatal(srv.ListenAndServe(*addr))
}

func countMiddleboxes(ups []config.UpstreamConfig) int {
	n := 0
	for _, u := range ups {
		if u.Middlebox != nil {
			n++
		}
	}
	return n
}
