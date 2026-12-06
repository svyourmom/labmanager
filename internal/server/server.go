// Package server provides the HTTP API for labmanager.
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/ipxe"
	"github.com/svyourmom/labmanager/internal/store"
)

// nodeStore is the narrow set of store methods used by the HTTP handlers.
type nodeStore interface {
	GetNode(ctx context.Context, mac string) (*store.Node, error)
	LatestPendingLease(ctx context.Context, mac string) (*store.Lease, error)
	VerifyLease(ctx context.Context, token string, now time.Time) (*store.Lease, *store.Node, error)
	CompleteTask(ctx context.Context, token string, success bool, now time.Time, sha256Manifest string, imgStore *imaging.Store) (string, error)
}

// Server is the HTTP API server.
type Server struct {
	httpr        *http.ServeMux
	srv          *http.Server
	store        nodeStore
	imagingStore *imaging.Store
	serverURL    string // public base URL advertised to workers; falls back to the request Host when empty
}

// New creates a new Server backed by the given store. serverURL is the base
// URL advertised to PXE clients via the labmanager.server kernel argument
// (e.g. "http://10.0.0.1:8080"); when empty, the request's Host header is
// used instead. imagingStore is the imaging store for serving partition
// artifacts; it may be nil when imaging is not yet enabled.
func New(st nodeStore, img *imaging.Store, addr, serverURL string) *Server {
	srv := &Server{
		httpr: http.NewServeMux(),
		srv: &http.Server{
			Addr:        addr,
			ReadTimeout: 5 * time.Second,
		},
		store:        st,
		imagingStore: img,
		serverURL:    serverURL,
	}
	srv.registerRoutes()
	srv.srv.Handler = srv
	return srv
}

func (s *Server) registerRoutes() {
	s.httpr.HandleFunc("/health", s.HealthHandler)
	s.httpr.HandleFunc("/boot/ipxe", s.handleBootIPXE)
	s.httpr.HandleFunc("/api/v1/tasks/verify", s.VerifyHandler)
	s.httpr.HandleFunc("/api/v1/tasks/complete", s.CompleteHandler)
	// Imaging store endpoints (served when an imaging store is configured).
	if s.imagingStore != nil {
		streamH := &imaging.StreamHandler{
			Store:         s.imagingStore,
			ValidateToken: s.verifyToken,
		}
		s.httpr.HandleFunc("/api/v1/images/stream", streamH.ServeHTTP)
		artifactH := &imaging.ArtifactHandler{
			Store: s.imagingStore,
		}
		s.httpr.HandleFunc("/api/v1/images/artifact", artifactH.ServeHTTP)
	}
}

// ServeHTTP implements http.Handler.
func (s *Server) verifyToken(token string) (labID, nodeMAC string, err error) {
	lease, node, verr := s.store.VerifyLease(context.Background(), token, time.Now().UTC())
	if verr != nil {
		return "", "", verr
	}
	return lease.LabID, node.MAC, nil
}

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

// verifyRequest is the JSON body for POST /api/v1/tasks/verify.
type verifyRequest struct {
	Token string `json:"token"`
}

// verifyResponse is the JSON body returned by POST /api/v1/tasks/verify.
//
// Artifacts are absolute paths on this server (the worker resolves them
// against the labmanager.server kernel argument). DEPLOY leases with an
// attached revision advertise the revision manifest; the partition streams
// and disk geometry it indexes are served by the images API (US-004) under
// the same /api/v1/images/<lab>/<mac>/<rev>/ prefix. CAPTURE tasks pull
// nothing, so their artifacts map is empty.
type verifyResponse struct {
	Mode        string            `json:"mode"`
	TargetDevID string            `json:"target_dev_id"`
	RevisionID  string            `json:"revision_id,omitempty"`
	Artifacts   map[string]string `json:"artifacts"`
}

// VerifyHandler handles POST /api/v1/tasks/verify. It atomically verifies a
// lease token, consumes the one-shot lease, and transitions the node to
// STREAMING (all in one store transaction). It returns 200 with the task
// metadata on success, or 403 on any API-level failure: unknown, replayed,
// expired, or non-PENDING token; a node that is not armed for the lease's
// mode; or an unregistered node. Note this is deliberately NOT the iPXE
// fail-closed 200 — the JSON API contract uses 403.
func (s *Server) VerifyHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req verifyRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.Token) == "" {
		writeJSONError(w, http.StatusBadRequest, "missing token")
		return
	}

	lease, node, err := s.store.VerifyLease(r.Context(), req.Token, time.Now().UTC())
	if err != nil {
		// One generic message for every rejection: the API must not leak
		// whether a token exists, is expired, or the node state.
		writeJSONError(w, http.StatusForbidden, "forbidden")
		return
	}

	resp := verifyResponse{
		Mode:        lease.Mode,
		TargetDevID: node.TargetDevID,
		RevisionID:  lease.RevisionID,
		Artifacts:   map[string]string{},
	}
	if lease.Mode == store.ModeDeploy && lease.RevisionID != "" {
		resp.Artifacts["manifest"] = fmt.Sprintf("/api/v1/images/%s/%s/%s/manifest.json",
			lease.LabID, lease.NodeMAC, lease.RevisionID)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// completeRequest is the JSON body for POST /api/v1/tasks/complete.
type completeRequest struct {
	Token          string `json:"token"`
	Success        *bool  `json:"success"`
	SHA256Manifest string `json:"sha256_manifest,omitempty"`
}

// CompleteHandler handles POST /api/v1/tasks/complete. It records the
// outcome of a verified task: success=true → lease COMPLETED, node IDLE
// (plus a revision commit for CAPTURE tasks that carry a sha256_manifest);
// success=false → lease FAILED, node ERROR_HALT. The manifest is optional
// in US-003 (US-004 will require it for captures). Returns 200 JSON with
// the resulting node state, or 403 for unknown, unverified (not CONSUMED),
// or already-completed tokens.
func (s *Server) CompleteHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req completeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if strings.TrimSpace(req.Token) == "" {
		writeJSONError(w, http.StatusBadRequest, "missing token")
		return
	}
	if req.Success == nil {
		writeJSONError(w, http.StatusBadRequest, "missing success flag")
		return
	}

	nodeState, err := s.store.CompleteTask(r.Context(), req.Token, *req.Success, time.Now().UTC(), req.SHA256Manifest, s.imagingStore)
	if err != nil {
		writeJSONError(w, http.StatusForbidden, "forbidden")
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok", "node_state": nodeState})
}

// writeJSONError writes a small JSON error body with the given status.
func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
