// Admin API (US-006): the authenticated management surface used by
// labmanagerctl. Fail-closed: with no admin token configured
// (LABMANAGER_ADMIN_TOKEN unset), every /api/v1/admin route answers 503;
// with a token configured, requests must present it as
// "Authorization: Bearer <token>" (constant-time compare).
package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/svyourmom/labmanager/internal/store"
	"github.com/svyourmom/labmanager/internal/wol"
)

// Lease TTL bounds for admin-armed leases (seconds).
const (
	adminDefaultTTL = 30 * 60
	adminMaxTTL     = 24 * 60 * 60
)

// EnableAdmin turns on the /api/v1/admin surface with the given bearer
// token. An empty token leaves the surface disabled (fail-closed).
func (s *Server) EnableAdmin(token string) { s.adminToken = token }

// SetWakeSender installs the WoL broadcaster used by
// POST /api/v1/admin/switch when wake is requested (US-007). With no sender
// configured, wake requests are refused fail-closed — before any mutation —
// so an operator never gets a silently half-performed switch.
func (s *Server) SetWakeSender(sender wol.Sender) { s.wakeSender = sender }

// requireAdmin authenticates an admin request. It writes the error response
// and returns false when the request must not proceed.
func (s *Server) requireAdmin(w http.ResponseWriter, r *http.Request) bool {
	if s.adminToken == "" {
		writeAdminJSON(w, http.StatusServiceUnavailable,
			map[string]string{"error": "admin API disabled (set LABMANAGER_ADMIN_TOKEN on labmanagerd)"})
		return false
	}
	got := r.Header.Get("Authorization")
	got = strings.TrimPrefix(strings.TrimSpace(got), "Bearer ")
	if got == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.adminToken)) != 1 {
		writeAdminJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return false
	}
	return true
}

func writeAdminJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// adminError writes a JSON error and maps well-known store errors to
// sensible status codes for the management surface.
func adminError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeAdminJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
	default:
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
	}
}

// Wire shapes for the admin API. These mirror the store entities with
// stable JSON field names (the labmanagerctl CLI depends on them).
type adminLab struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"created_at"`
}

type adminNode struct {
	MAC         string    `json:"mac"`
	LabID       string    `json:"lab_id"`
	Hostname    string    `json:"hostname"`
	TargetDevID string    `json:"target_dev_id"`
	WOLMAC      string    `json:"wol_mac"`
	State       string    `json:"state"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type adminRevision struct {
	ID             string    `json:"id"`
	LabID          string    `json:"lab_id"`
	NodeMAC        string    `json:"node_mac"`
	Seq            int       `json:"seq"`
	SHA256Manifest string    `json:"sha256_manifest"`
	CreatedAt      time.Time `json:"created_at"`
}

type adminLease struct {
	Token      string    `json:"token"`
	NodeMAC    string    `json:"node_mac"`
	LabID      string    `json:"lab_id"`
	RevisionID string    `json:"revision_id,omitempty"`
	Mode       string    `json:"mode"`
	State      string    `json:"state"`
	ExpiresAt  time.Time `json:"expires_at"`
	CreatedAt  time.Time `json:"created_at"`
}

func labToWire(l *store.Lab) adminLab {
	return adminLab{ID: l.ID, Name: l.Name, Description: l.Description, CreatedAt: l.CreatedAt}
}

func nodeToWire(n *store.Node) adminNode {
	return adminNode{MAC: n.MAC, LabID: n.LabID, Hostname: n.Hostname, TargetDevID: n.TargetDevID, WOLMAC: n.WOLMAC, State: n.State, UpdatedAt: n.UpdatedAt}
}

func revisionToWire(r *store.Revision) adminRevision {
	return adminRevision{ID: r.ID, LabID: r.LabID, NodeMAC: r.NodeMAC, Seq: r.Seq, SHA256Manifest: r.SHA256Manifest, CreatedAt: r.CreatedAt}
}

func leaseToWire(l *store.Lease) adminLease {
	return adminLease{Token: l.Token, NodeMAC: l.NodeMAC, LabID: l.LabID, RevisionID: l.RevisionID, Mode: l.Mode, State: l.State, ExpiresAt: l.ExpiresAt, CreatedAt: l.CreatedAt}
}

// adminListLabs handles GET /api/v1/admin/labs.
func (s *Server) adminListLabs(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	labs, err := s.store.ListLabs(r.Context())
	if err != nil {
		adminError(w, err)
		return
	}
	out := make([]adminLab, 0, len(labs))
	for _, l := range labs {
		out = append(out, labToWire(l))
	}
	writeAdminJSON(w, http.StatusOK, map[string]any{"labs": out})
}

// adminCreateLab handles POST /api/v1/admin/labs with {id, name, description}.
func (s *Server) adminCreateLab(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req struct {
		ID          string `json:"id"`
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if req.ID == "" || req.Name == "" {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "id and name are required"})
		return
	}
	lab, err := s.store.CreateLab(r.Context(), req.ID, req.Name, req.Description)
	if err != nil {
		adminError(w, err)
		return
	}
	writeAdminJSON(w, http.StatusCreated, map[string]any{"lab": labToWire(lab)})
}

// adminListNodes handles GET /api/v1/admin/nodes, optionally filtered by
// ?lab=<id>.
func (s *Server) adminListNodes(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	nodes, err := s.store.ListNodes(r.Context(), r.URL.Query().Get("lab"))
	if err != nil {
		adminError(w, err)
		return
	}
	out := make([]adminNode, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, nodeToWire(n))
	}
	writeAdminJSON(w, http.StatusOK, map[string]any{"nodes": out})
}

type adminRegisterNodeRequest struct {
	MAC         string `json:"mac"`
	LabID       string `json:"lab_id"`
	Hostname    string `json:"hostname"`
	TargetDevID string `json:"target_dev_id"`
	WOLMAC      string `json:"wol_mac,omitempty"`
}

// adminRegisterNode handles POST /api/v1/admin/nodes.
func (s *Server) adminRegisterNode(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req adminRegisterNodeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if req.MAC == "" || req.LabID == "" || req.Hostname == "" || req.TargetDevID == "" {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "mac, lab_id, hostname, and target_dev_id are required"})
		return
	}
	node, err := s.store.RegisterNode(r.Context(), req.LabID, req.MAC, req.Hostname, req.TargetDevID, req.WOLMAC)
	if err != nil {
		adminError(w, err)
		return
	}
	writeAdminJSON(w, http.StatusCreated, map[string]any{"node": nodeToWire(node)})
}

// adminNodeStatus handles GET /api/v1/admin/nodes/{mac}: the node row, its
// revisions (seq ascending), and its latest pending lease (null when none).
func (s *Server) adminNodeStatus(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	mac := r.PathValue("mac")
	node, err := s.store.GetNode(r.Context(), mac)
	if err != nil {
		adminError(w, err)
		return
	}
	revisions, err := s.store.ListRevisions(r.Context(), mac)
	if err != nil {
		adminError(w, err)
		return
	}
	revs := make([]adminRevision, 0, len(revisions))
	for _, rev := range revisions {
		revs = append(revs, revisionToWire(rev))
	}
	var pending *adminLease
	if l, err := s.store.LatestPendingLease(r.Context(), mac); err == nil {
		pending = &adminLease{}
		*pending = leaseToWire(l)
	}
	writeAdminJSON(w, http.StatusOK, map[string]any{
		"node":          nodeToWire(node),
		"revisions":     revs,
		"pending_lease": pending,
	})
}

type adminCreateLeaseRequest struct {
	NodeMAC    string `json:"node_mac"`
	Mode       string `json:"mode"`
	RevisionID string `json:"revision_id,omitempty"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

// adminCreateLease arms a one-shot task lease (POST /api/v1/admin/leases)
// and transitions the node to the matching ARMED_* state. CAPTURE leases
// take no revision; DEPLOY leases require a known one.
func (s *Server) adminCreateLease(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req adminCreateLeaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	switch req.Mode {
	case store.ModeCapture, store.ModeDeploy:
	default:
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "mode must be CAPTURE or DEPLOY"})
		return
	}
	node, err := s.store.GetNode(r.Context(), req.NodeMAC)
	if err != nil {
		adminError(w, err)
		return
	}
	revisionID := strings.TrimSpace(req.RevisionID)
	switch req.Mode {
	case store.ModeCapture:
		if revisionID != "" {
			writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "CAPTURE leases take no revision"})
			return
		}
	case store.ModeDeploy:
		if revisionID == "" {
			writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "DEPLOY leases require revision_id"})
			return
		}
		if _, err := s.store.GetRevision(r.Context(), revisionID); err != nil {
			adminError(w, err)
			return
		}
	}

	ttl := req.TTLSeconds
	if ttl <= 0 {
		ttl = adminDefaultTTL
	}
	if ttl > adminMaxTTL {
		ttl = adminMaxTTL
	}
	lease, err := s.store.CreateLease(r.Context(), node.MAC, node.LabID, req.Mode, revisionID,
		time.Now().Add(time.Duration(ttl)*time.Second))
	if err != nil {
		adminError(w, err)
		return
	}

	state := store.StateArmedCapture
	if req.Mode == store.ModeDeploy {
		state = store.StateArmedDeploy
	}
	if err := s.store.UpdateNodeState(r.Context(), node.MAC, state); err != nil {
		// The lease exists but the node could not be armed: fail the lease
		// so it can never be consumed by a stale PXE boot.
		_ = s.store.SetLeaseState(r.Context(), lease.Token, store.LeaseFailed)
		writeAdminJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeAdminJSON(w, http.StatusCreated, map[string]any{
		"lease":      leaseToWire(lease),
		"node_state": state,
	})
}
