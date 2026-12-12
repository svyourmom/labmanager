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

	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/inject"
	"github.com/svyourmom/labmanager/internal/server"
	"github.com/svyourmom/labmanager/internal/store"
	"github.com/svyourmom/labmanager/internal/tftp"
	"github.com/svyourmom/labmanager/internal/wol"
)

func main() {
	var (
		dbPath    = flag.String("db", "/var/lib/labmanager/db/labmanager.db", "SQLite database path (':memory:' allowed for testing)")
		addr      = flag.String("addr", ":8080", "HTTP server listen address")
		tftpAddr  = flag.String("tftp", ":69", "TFTP server listen address (disable with ':none')")
		serverURL = flag.String("server-url", "", "public base URL advertised to PXE clients (labmanager.server kernel arg); defaults to the request Host header")
		imagesDir = flag.String("images", "/var/lib/labmanager/images", "imaging store root directory for revision promotion")
	)
	flag.Parse()

	// Open the persistent store.
	s, err := store.Open(*dbPath)
	if err != nil {
		log.Fatalf("store open: %v", err)
	}
	defer s.Close()

	// Open the imaging store for artifact blob promotion.
	imgStore, err := imaging.New(*imagesDir)
	if err != nil {
		log.Fatalf("imaging store open: %v", err)
	}

	// Create and start the HTTP server.
	srv := server.New(s, imgStore, *addr, *serverURL)

	// WoL broadcaster for lab switching (US-007): magic packets go to
	// 255.255.255.255:9 unless labmanagerd runs with a restricted network
	// namespace, in which case --wake reports per-node send failures.
	srv.SetWakeSender(&wol.UDPSender{})

	// Offline image patching (US-009): clone → mount → copy → recompress →
	// new revision. Production mounter uses kernel loop devices; the server
	// must run with the privileges mount(8) requires.
	srv.SetInjector(inject.New(imgStore, s, inject.LoopMounter{}))

	// Admin API (US-006): fail-closed — enabled only when
	// LABMANAGER_ADMIN_TOKEN is set at startup.
	if tok := os.Getenv("LABMANAGER_ADMIN_TOKEN"); tok != "" {
		srv.EnableAdmin(tok)
		log.Print("labmanagerd: admin API enabled (/api/v1/admin)")
	} else {
		log.Print("labmanagerd: admin API disabled (set LABMANAGER_ADMIN_TOKEN to enable)")
	}

	// Embedded TFTP server (US-011): serves iPXE bootloaders over UDP/69.
	tftpSrv := tftp.New(*tftpAddr)
	if tftpSrv != nil {
		go func() {
			if err := tftpSrv.Start(); err != nil {
				log.Printf("tftp error: %v", err)
			}
		}()
	}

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

	if tftpSrv != nil {
		tftpSrv.Close()
	}
	log.Println("labmanagerd: stopped")
}
