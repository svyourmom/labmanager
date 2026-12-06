// Package server provides the HTTP API for labmanager.
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/svyourmom/labmanager/internal/ipxe"
	"github.com/svyourmom/labmanager/internal/store"
)

// nodeStore is the narrow set of store methods used by the HTTP handlers.
type nodeStore interface {
	GetNode(ctx context.Context, mac string) (*store.Node, error)
	LatestPendingLease(ctx context.Context, mac string) (*store.Lease, error)
}

// Server is the HTTP API server.
type Server struct {
	httpr     *http.ServeMux
	srv       *http.Server
	store     nodeStore
	serverURL string // public base URL advertised to workers; falls back to the request Host when empty
}

// New creates a new Server backed by the given store. serverURL is the base
// URL advertised to PXE clients via the labmanager.server kernel argument
// (e.g. "http://10.0.0.1:8080"); when empty, the request's Host header is
// used instead.
func New(st nodeStore, addr, serverURL string) *Server {
	srv := &Server{
		httpr: http.NewServeMux(),
		srv: &http.Server{
			Addr:        addr,
			ReadTimeout: 5 * time.Second,
		},
		store:     st,
		serverURL: serverURL,
	}
	srv.registerRoutes()
	srv.srv.Handler = srv
	return srv
}

func (s *Server) registerRoutes() {
	s.httpr.HandleFunc("/health", s.HealthHandler)
	s.httpr.HandleFunc("/boot/ipxe", s.handleBootIPXE)
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.httpr.ServeHTTP(w, r)
}

// Start begins listening on the configured address.
func (s *Server) Start() error {
	return s.srv.ListenAndServe()
}

// Shutdown gracefully shuts down the server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}

// HealthHandler returns a JSON health check.
func (s *Server) HealthHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// handleBootIPXE handles GET /boot/ipxe?mac=<mac>&arch=<arch>. It returns
// either a valid iPXE chainload script or the fail-closed body.
//
// Fail-closed rules (project invariant 3): a missing, malformed, or
// unregistered MAC; a node state other than ARMED_CAPTURE/ARMED_DEPLOY; an
// unsupported arch; or the absence of an active (PENDING, unexpired) lease
// all produce exactly ipxe.FailClosedBody with HTTP 200 and
// Content-Type: text/plain. A boot script is emitted only when every check
// passes.
func (s *Server) handleBootIPXE(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse and validate the mac query parameter.
	rawMAC := strings.TrimSpace(r.URL.Query().Get("mac"))
	if rawMAC == "" {
		s.writeFailClosed(w)
		return
	}
	mac, err := store.NormalizeMAC(rawMAC)
	if err != nil {
		s.writeFailClosed(w)
		return
	}

	// Look up the node; unregistered nodes fail closed.
	node, err := s.store.GetNode(r.Context(), mac)
	if err != nil {
		s.writeFailClosed(w)
		return
	}

	// Only ARMED_CAPTURE / ARMED_DEPLOY nodes may boot.
	if !ipxe.Bootable(node.State) {
		s.writeFailClosed(w)
		return
	}

	// Validate and normalize the arch query parameter.
	arch, ok := normalizeArch(r.URL.Query().Get("arch"))
	if !ok {
		s.writeFailClosed(w)
		return
	}

	// An active (PENDING, unexpired) lease is required.
	lease, err := s.store.LatestPendingLease(r.Context(), mac)
	if err != nil || lease == nil {
		s.writeFailClosed(w)
		return
	}
	if time.Now().After(lease.ExpiresAt) {
		// Defense in depth: LatestPendingLease already filters expired
		// leases in SQL; re-check so a stale lease never boots a node.
		s.writeFailClosed(w)
		return
	}

	server := s.serverURL
	if server == "" {
		server = r.Host
	}

	script, err := ipxe.BuildScript(ipxe.ScriptParams{
		Server: server,
		Token:  lease.Token,
		MAC:    mac,
		Arch:   arch,
	})
	if err != nil {
		s.writeFailClosed(w)
		return
	}

	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, script)
}

// normalizeArch maps the arch query parameter to a canonical Go architecture
// name. Accepted: amd64/x86_64 -> "amd64", arm64/aarch64 -> "arm64".
// Everything else (including empty) is rejected; the caller fails closed.
func normalizeArch(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "amd64", "x86_64":
		return "amd64", true
	case "arm64", "aarch64":
		return "arm64", true
	}
	return "", false
}

// writeFailClosed writes the fail-closed iPXE body.
func (s *Server) writeFailClosed(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, ipxe.FailClosedBody)
}
