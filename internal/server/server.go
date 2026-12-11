// Package server provides the HTTP API for labmanager.
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/inject"
	"github.com/svyourmom/labmanager/internal/ipxe"
	"github.com/svyourmom/labmanager/internal/store"
	"github.com/svyourmom/labmanager/internal/wol"
)

// nodeStore is the narrow set of store methods used by the HTTP handlers.
type nodeStore interface {
	GetNode(ctx context.Context, mac string) (*store.Node, error)
	LatestPendingLease(ctx context.Context, mac string) (*store.Lease, error)
	GetLease(ctx context.Context, token string) (*store.Lease, error)
	GetRevision(ctx context.Context, id string) (*store.Revision, error)
	SetRevisionManifest(ctx context.Context, revisionID, sha256 string) error
	VerifyLease(ctx context.Context, token string, now time.Time) (*store.Lease, *store.Node, error)
	CompleteTask(ctx context.Context, token string, success bool, now time.Time) (*store.CompleteResult, error)
	// Admin API (US-006).
	CreateLab(ctx context.Context, id, name, description string) (*store.Lab, error)
	ListLabs(ctx context.Context) ([]*store.Lab, error)
	RegisterNode(ctx context.Context, labID, rawMAC, hostname, targetDevID, wolMAC string) (*store.Node, error)
	ListNodes(ctx context.Context, labID string) ([]*store.Node, error)
	UpdateNodeState(ctx context.Context, rawMAC, state string) error
	CreateLease(ctx context.Context, nodeMAC, labID, mode, revisionID string, expiresAt time.Time) (*store.Lease, error)
	SetLeaseState(ctx context.Context, token, state string) error
	ListRevisions(ctx context.Context, rawMAC string) ([]*store.Revision, error)
	// Differential sync (US-010).
	CreateRevision(ctx context.Context, labID, nodeMAC, sha256Manifest string) (*store.Revision, error)
	// Lab switching (US-007).
	SwitchLab(ctx context.Context, labID string, now, expiresAt time.Time) (*store.SwitchResult, error)
}

// Server is the HTTP API server.
type Server struct {
	httpr        *http.ServeMux
	srv          *http.Server
	store        nodeStore
	imagingStore *imaging.Store
	serverURL    string          // public base URL advertised to workers; falls back to the request Host when empty
	adminToken   string          // bearer token for /api/v1/admin; empty disables the admin API (fail-closed)
	wakeSender   wol.Sender      // WoL broadcaster for lab switching (US-007); nil refuses wake requests
	injector     *inject.Service // offline image patching (US-009); nil refuses inject requests
	deltaSvc     *DeltaService   // differential sync (US-010); nil refuses delta requests
}

// New creates a new Server backed by the given store. serverURL is the base
// URL advertised to PXE clients via the labmanager.server kernel argument
// (e.g. "http://10.0.0.1:8080"); when empty, the request's Host header is
// used instead. imagingStore is the imaging store for streaming and serving
// artifact blobs; it may be nil when imaging is not yet enabled.
func New(st nodeStore, img *imaging.Store, addr, serverURL string) *Server {
	srv := &Server{
		httpr: http.NewServeMux(),
		srv: &http.Server{
			Addr: addr,
			// No ReadTimeout: CAPTURE uploads stream multi-GB whole-disk
			// blobs and must not be killed by a request-read deadline
			// (the lab network is trusted; US-004). WriteTimeout is
			// deliberately unset for the same reason on artifact serves.
		},
		store:        st,
		imagingStore: img,
		serverURL:    serverURL,
	}
	// Differential sync (US-010) is auto-wired whenever an imaging store is
	// configured: it needs the revision artifacts, nothing else.
	if img != nil {
		srv.deltaSvc = NewDeltaService(img, st)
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

	// Admin API (US-006). Routes are always registered; requireAdmin fails
	// closed with 503 when no admin token is configured.
	s.httpr.HandleFunc("GET /api/v1/admin/labs", s.adminListLabs)
	s.httpr.HandleFunc("POST /api/v1/admin/labs", s.adminCreateLab)
	s.httpr.HandleFunc("GET /api/v1/admin/nodes", s.adminListNodes)
	s.httpr.HandleFunc("POST /api/v1/admin/nodes", s.adminRegisterNode)
	s.httpr.HandleFunc("GET /api/v1/admin/nodes/{mac}", s.adminNodeStatus)
	s.httpr.HandleFunc("POST /api/v1/admin/leases", s.adminCreateLease)
	// Lab switching (US-007).
	s.httpr.HandleFunc("POST /api/v1/admin/switch", s.adminSwitchLab)
	// Offline image patching (US-009). The route is always registered;
	// requireAdmin and the nil-injector check fail closed.
	s.httpr.HandleFunc("POST /api/v1/admin/inject", s.adminInject)
	// Differential sync (US-010). Routes are always registered; requireAdmin
	// and the nil-service check fail closed.
	s.httpr.HandleFunc("POST /api/v1/admin/delta/generate", s.adminDeltaGenerate)
	s.httpr.HandleFunc("POST /api/v1/admin/delta/rebuild", s.adminDeltaRebuild)
	// Imaging endpoints (served when an imaging store is configured).
	if s.imagingStore != nil {
		streamH := &imaging.StreamHandler{
			Store:         s.imagingStore,
			ValidateToken: s.validateCaptureToken,
		}
		s.httpr.HandleFunc("/api/v1/images/stream", streamH.ServeHTTP)

		artifactH := &imaging.ArtifactHandler{
			Store:           s.imagingStore,
			ResolveRevision: s.resolveRevision,
		}
		// {rev} is the revision UUID; the pattern's wildcard segments
		// never span "/", so file stays a single path component.
		s.httpr.HandleFunc("/api/v1/images/{lab}/{mac}/{rev}/{file}", artifactH.ServeHTTP)
	}
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.httpr.ServeHTTP(w, r)
}

// validateCaptureToken authenticates a streaming request: the token must
// belong to a lease that is already CONSUMED (verified via
// /api/v1/tasks/verify) and in CAPTURE mode, and must not be expired.
// The returned lab/MAC identify the lease's target for logging; staging is
// keyed by token alone.
func (s *Server) validateCaptureToken(token string) (string, string, error) {
	lease, err := s.store.GetLease(context.Background(), token)
	if err != nil {
		return "", "", err
	}
	if lease.State != store.LeaseConsumed {
		return "", "", fmt.Errorf("server: lease %s is %s, not CONSUMED", token, lease.State)
	}
	if lease.Mode != store.ModeCapture {
		return "", "", fmt.Errorf("server: lease %s mode %s, want CAPTURE", token, lease.Mode)
	}
	if time.Now().After(lease.ExpiresAt) {
		return "", "", fmt.Errorf("server: lease %s expired", token)
	}
	return lease.LabID, lease.NodeMAC, nil
}

// resolveRevision maps a revision UUID to its canonical store location
// for the artifact API.
func (s *Server) resolveRevision(ctx context.Context, revisionID string) (string, string, int, error) {
	rev, err := s.store.GetRevision(ctx, revisionID)
	if err != nil {
		return "", "", 0, err
	}
	return rev.LabID, rev.NodeMAC, rev.Seq, nil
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
// attached revision advertise the revision manifest; the whole-disk blob
// it indexes is served by the images API (US-004) under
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
//
// There is no client-supplied manifest field: for CAPTURE tasks the
// manifest is server-computed from the staged blobs (their streaming
// digests are recorded at stream time and re-verified at promotion).
type completeRequest struct {
	Token   string `json:"token"`
	Success *bool  `json:"success"`
}

// CompleteHandler handles POST /api/v1/tasks/complete. It records the
// outcome of a verified task: success=true → lease COMPLETED, node IDLE;
// success=false → lease FAILED, node ERROR_HALT.
//
// For a successful CAPTURE with an imaging store configured, the handler
// additionally orchestrates US-004 staging promotion:
//
//  1. Pre-flight: the token's staging area must hold at least one recorded
//     artifact; otherwise the request is rejected with 400 and NOTHING is
//     mutated (a capture of nothing is not a capture).
//  2. store.CompleteTask commits lease/node/revision in one transaction
//     and returns the new revision's id and seq.
//  3. imaging.Store.Promote renames the staged blobs into
//     rev_<seq>/ and writes manifest.json last. On failure the response
//     is 500 and staging is preserved for forensics (the DB commit cannot
//     be rolled back, so the pre-flight keeps this window tiny).
//  4. The manifest digest is recorded on the revision row (best effort;
//     the on-disk manifest is the source of truth).
//
// A failed CAPTURE best-effort purges the token's staging area. When no
// imaging store is configured (tests), the capture simply records the
// revision metadata row without promotion.
//
// Returns 200 JSON with the resulting node state, or 403 for unknown,
// unverified (not CONSUMED), or already-completed tokens.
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

	// Pre-flight for successful captures: require staged artifacts
	// before anything is committed.
	if *req.Success && s.imagingStore != nil {
		lease, err := s.store.GetLease(r.Context(), req.Token)
		if err != nil {
			writeJSONError(w, http.StatusForbidden, "forbidden")
			return
		}
		if lease.Mode == store.ModeCapture {
			files, err := s.imagingStore.Files(req.Token)
			if err != nil || len(files) == 0 {
				writeJSONError(w, http.StatusBadRequest, "no staged artifacts")
				return
			}
		}
	}

	res, err := s.store.CompleteTask(r.Context(), req.Token, *req.Success, time.Now().UTC())
	if err != nil {
		writeJSONError(w, http.StatusForbidden, "forbidden")
		return
	}

	if *req.Success && res.RevisionID != "" && s.imagingStore != nil {
		promo, perr := s.imagingStore.Promote(req.Token, res.RevisionID, res.LabID, res.NodeMAC, res.Seq)
		if perr != nil {
			log.Printf("labmanagerd: promote revision %s (token %s): %v", res.RevisionID, req.Token, perr)
			writeJSONError(w, http.StatusInternalServerError, "imaging promotion failed")
			return
		}
		// Best effort: the promoted files and manifest.json are already
		// on disk; a failed metadata update is logged, not fatal.
		if uerr := s.store.SetRevisionManifest(r.Context(), res.RevisionID, promo.ManifestSHA256); uerr != nil {
			log.Printf("labmanagerd: record manifest digest for revision %s: %v", res.RevisionID, uerr)
		}
	}

	if !*req.Success && s.imagingStore != nil {
		// The task failed: drop any staged blobs (no-op for DEPLOY,
		// which never stages).
		if perr := s.imagingStore.PurgeStaging(req.Token); perr != nil {
			log.Printf("labmanagerd: purge staging for failed task %s: %v", req.Token, perr)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "ok", "node_state": res.NodeState})
}

// writeJSONError writes a small JSON error body with the given status.
func writeJSONError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
