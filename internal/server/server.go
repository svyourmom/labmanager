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
	httpr *http.ServeMux
	srv   *http.Server
	store nodeStore
}

// New creates a new Server backed by the given store.
func New(store nodeStore, addr string) *Server {
	srv := &Server{
		httpr: http.NewServeMux(),
		srv: &http.Server{
			Addr:        addr,
			ReadTimeout: 5 * time.Second,
		},
		store: store,
	}
	srv.registerRoutes()
	srv.srv.Handler = srv
	return srv
}

func (s *Server) registerRoutes() {
	s.httpr.HandleFunc("/health", s.HealthHandler)
	s.httpr.HandleFunc("/boot/ipxe", s.handleBootIPXE)
	s.httpr.HandleFunc("/admin/prepare", s.AdminHandler)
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

// AdminHandler is a POST-only stub for the admin prepare endpoint.
func (s *Server) AdminHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.WriteHeader(http.StatusCreated)
	fmt.Fprintf(w, "{\"message\": \"pending\"}\n")
}

// handleBootIPXE handles GET /boot/ipxe. It returns either a valid iPXE
// chainload script or the fail-closed body, depending on node state.
func (s *Server) handleBootIPXE(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Parse and validate mac query parameter.
	rawMAC := strings.TrimSpace(r.URL.Query().Get("mac"))
	if rawMAC == "" {
		s.writeFailClosed(w)
		return
	}

	// Normalize and validate the MAC address.
	mac, err := store.NormalizeMAC(rawMAC)
	if err != nil {
		s.writeFailClosed(w)
		return
	}

	// Look up the node. If unregistered, fail-closed.
	node, err := s.store.GetNode(r.Context(), mac)
	if err != nil {
		s.writeFailClosed(w)
		return
	}

	// Check architecture support.
	arch := node.TargetDevID
	if arch != "amd64" && arch != "arm64" {
		s.writeFailClosed(w)
		return
	}

	// Check for an active pending lease.
	lease, err := s.store.LatestPendingLease(r.Context(), mac)
	if err != nil {
		s.writeFailClosed(w)
		return
	}

	// Check if the node state permits booting with this lease.
	if !ipxe.HasPendingLease(node.State, true) {
		s.writeFailClosed(w)
		return
	}

	// Build and return the boot script.
	script, err := ipxe.BuildScript(ipxe.ScriptParams{
		Server: r.Host,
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

// writeFailClosed writes the fail-closed iPXE body.
func (s *Server) writeFailClosed(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain")
	w.WriteHeader(http.StatusOK)
	fmt.Fprint(w, ipxe.FailClosedBody)
}
