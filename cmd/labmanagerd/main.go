// Command labmanagerd is the labmanager control-plane daemon: HTTP API,
// dynamic iPXE endpoint, embedded TFTP, and Web UI in a single binary.
//
// Implementation lands story-by-story per PRD.json (US-001 onward).
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/svyourmom/labmanager/internal/server"
	"github.com/svyourmom/labmanager/internal/store"
)

func main() {
	var (
		storePath = flag.String("store", ":memory:", "SQLite database path or :memory:")
		addr      = flag.String("addr", ":8080", "HTTP server listen address")
	)
	flag.Parse()

	// Open the persistent store.
	s, err := store.Open(*storePath)
	if err != nil {
		log.Fatalf("store open: %v", err)
	}
	defer s.Close()

	// Create and start the HTTP server.
	srv := server.New(s, *addr)
	go func() {
		log.Printf("labmanagerd: listening on %s", *addr)
		if err := srv.Start(); err != nil {
			log.Printf("server error: %v", err)
		}
	}()

	// Graceful shutdown on SIGINT / SIGTERM.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("server shutdown: %v", err)
	}
	log.Println("labmanagerd: stopped")
}
