// Lab switching (US-007): POST /api/v1/admin/switch atomically re-arms every
// member node of a lab for DEPLOY at its latest valid revision, optionally
// broadcasting Wake-on-LAN magic packets so powered-off nodes come up into
// the new lab state.
package server

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/svyourmom/labmanager/internal/store"
	"github.com/svyourmom/labmanager/internal/wol"
)

type adminSwitchRequest struct {
	LabID      string `json:"lab_id"`
	Wake       bool   `json:"wake,omitempty"`
	TTLSeconds int    `json:"ttl_seconds,omitempty"`
}

// adminSwitchNode is one node's outcome in the switch response.
type adminSwitchNode struct {
	MAC        string `json:"mac"`
	State      string `json:"state"`
	RevisionID string `json:"revision_id"`
	LeaseToken string `json:"lease_token"`
	Woken      bool   `json:"woken"`
	WakeError  string `json:"wake_error,omitempty"`
}

type adminSwitchResponse struct {
	LabID         string            `json:"lab_id"`
	ExpiredLeases int               `json:"expired_leases"`
	Wake          bool              `json:"wake"`
	Nodes         []adminSwitchNode `json:"nodes"`
}

// adminSwitchLab handles POST /api/v1/admin/switch with
// {lab_id, wake?, ttl_seconds?}. The store transaction expires the lab's
// pending leases, arms every member node with a DEPLOY lease at its latest
// valid revision, and flips the nodes to ARMED_DEPLOY — all-or-nothing.
//
// When wake is true, a WoL magic packet is broadcast per node AFTER the
// switch commits, preferring the node's wol_mac when configured. Wake
// failures do not roll back the switch (the DB state is the source of
// truth; a node that never receives its packet simply stays off until
// powered manually) — they are reported per node in the response.
func (s *Server) adminSwitchLab(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	var req adminSwitchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	labID := strings.TrimSpace(req.LabID)
	if labID == "" {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "lab_id is required"})
		return
	}
	ttl := req.TTLSeconds
	if ttl <= 0 {
		ttl = adminDefaultTTL
	}
	if ttl > adminMaxTTL {
		ttl = adminMaxTTL
	}
	// Fail closed BEFORE mutating: a wake request against a daemon with no
	// WoL sender configured is refused, not silently downgraded.
	if req.Wake && s.wakeSender == nil {
		writeAdminJSON(w, http.StatusInternalServerError,
			map[string]string{"error": "wake requested but no WoL sender is configured on this daemon"})
		return
	}

	now := time.Now().UTC()
	res, err := s.store.SwitchLab(r.Context(), labID, now, now.Add(time.Duration(ttl)*time.Second))
	if err != nil {
		adminError(w, err)
		return
	}

	leasesByMAC := make(map[string]*store.Lease, len(res.Leases))
	for _, l := range res.Leases {
		leasesByMAC[l.NodeMAC] = l
	}

	nodes := make([]adminSwitchNode, 0, len(res.Nodes))
	for _, n := range res.Nodes {
		entry := adminSwitchNode{MAC: n.MAC, State: n.State}
		if l, ok := leasesByMAC[n.MAC]; ok {
			entry.RevisionID = l.RevisionID
			entry.LeaseToken = l.Token
		}
		if req.Wake {
			// Prefer the dedicated WoL NIC when the node has one.
			target := n.WOLMAC
			if target == "" {
				target = n.MAC
			}
			if werr := s.wakeNode(target); werr != nil {
				entry.WakeError = werr.Error()
			} else {
				entry.Woken = true
			}
		}
		nodes = append(nodes, entry)
	}

	writeAdminJSON(w, http.StatusOK, adminSwitchResponse{
		LabID:         res.LabID,
		ExpiredLeases: res.Expired,
		Wake:          req.Wake,
		Nodes:         nodes,
	})
}

// wakeNode builds and broadcasts one magic packet for targetMAC.
func (s *Server) wakeNode(targetMAC string) error {
	pkt, err := wol.MagicPacket(targetMAC)
	if err != nil {
		return err
	}
	return s.wakeSender.Send(pkt)
}
