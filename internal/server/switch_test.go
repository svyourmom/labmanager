package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/svyourmom/labmanager/internal/store"
)

// recordingSender captures every magic packet the handler emits so tests can
// inspect the raw frames byte-for-byte (US-007 AC3).
type recordingSender struct {
	packets [][]byte
	err     error
}

func (r *recordingSender) Send(packet []byte) error {
	r.packets = append(r.packets, append([]byte(nil), packet...))
	return r.err
}

// switchMock embeds mockStore and serves a canned SwitchLab result, so the
// handler tests exercise the HTTP surface without a database.
type switchMock struct {
	*mockStore
	result *store.SwitchResult
	err    error
	called bool
	labID  string
}

func (m *switchMock) SwitchLab(_ context.Context, labID string, _, _ time.Time) (*store.SwitchResult, error) {
	m.called = true
	m.labID = labID
	return m.result, m.err
}

// cannedSwitchResult builds a two-node switch outcome: node one has a
// dedicated WoL MAC, node two does not.
func cannedSwitchResult() *store.SwitchResult {
	return &store.SwitchResult{
		LabID:   "lab1",
		Expired: 2,
		Nodes: []*store.Node{
			{MAC: "aa:bb:cc:dd:ee:01", LabID: "lab1", WOLMAC: "aa:bb:cc:dd:ee:99", State: store.StateArmedDeploy},
			{MAC: "aa:bb:cc:dd:ee:02", LabID: "lab1", State: store.StateArmedDeploy},
		},
		Leases: []*store.Lease{
			{Token: "tok-01", NodeMAC: "aa:bb:cc:dd:ee:01", LabID: "lab1", RevisionID: "rev-01", Mode: store.ModeDeploy, State: store.LeasePending},
			{Token: "tok-02", NodeMAC: "aa:bb:cc:dd:ee:02", LabID: "lab1", RevisionID: "rev-02", Mode: store.ModeDeploy, State: store.LeasePending},
		},
	}
}

func doSwitch(t *testing.T, srv *Server, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var rdr *bytes.Reader
	if body != nil {
		buf, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		rdr = bytes.NewReader(buf)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/switch", rdr)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func newSwitchServer(t *testing.T, st nodeStore, token string, sender interface{ Send([]byte) error }) *Server {
	t.Helper()
	srv := New(st, nil, "127.0.0.1:0", "")
	srv.EnableAdmin(token)
	if sender != nil {
		srv.SetWakeSender(sender)
	}
	return srv
}

// TestAdminSwitchWakeFrames verifies the wire contract end to end (US-007
// AC2+AC3): the handler emits exactly one 102-byte magic packet per node,
// each frame being six 0xFF bytes followed by sixteen copies of the target
// MAC — the node's wol_mac when configured, else its primary MAC.
func TestAdminSwitchWakeFrames(t *testing.T) {
	mock := &switchMock{mockStore: newMockStore(), result: cannedSwitchResult()}
	sender := &recordingSender{}
	srv := newSwitchServer(t, mock, testSwitchToken, sender)

	rec := doSwitch(t, srv, testSwitchToken, map[string]any{"lab_id": "lab1", "wake": true})
	if rec.Code != http.StatusOK {
		t.Fatalf("switch: status %d, want 200: %s", rec.Code, rec.Body.String())
	}
	if !mock.called || mock.labID != "lab1" {
		t.Fatalf("SwitchLab not called with lab1 (called=%v lab=%q)", mock.called, mock.labID)
	}

	var resp adminSwitchResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.LabID != "lab1" || resp.ExpiredLeases != 2 || !resp.Wake || len(resp.Nodes) != 2 {
		t.Fatalf("unexpected response: %+v", resp)
	}
	if resp.Nodes[0].LeaseToken != "tok-01" || resp.Nodes[0].RevisionID != "rev-01" {
		t.Errorf("node 0 lease wiring: %+v", resp.Nodes[0])
	}
	if !resp.Nodes[0].Woken || !resp.Nodes[1].Woken {
		t.Errorf("expected both nodes woken: %+v", resp.Nodes)
	}

	// Raw frame inspection.
	if len(sender.packets) != 2 {
		t.Fatalf("emitted %d packets, want 2", len(sender.packets))
	}
	wantTargets := []string{"aa:bb:cc:dd:ee:99", "aa:bb:cc:dd:ee:02"} // wol_mac preferred; primary otherwise
	for i, pkt := range sender.packets {
		if len(pkt) != 102 {
			t.Fatalf("packet %d: length %d, want 102", i, len(pkt))
		}
		for b := 0; b < 6; b++ {
			if pkt[b] != 0xFF {
				t.Fatalf("packet %d: preamble byte %d = %#x, want 0xFF", i, b, pkt[b])
			}
		}
		want, err := hexMAC(wantTargets[i])
		if err != nil {
			t.Fatal(err)
		}
		for rep := 0; rep < 16; rep++ {
			got := pkt[6+rep*6 : 6+(rep+1)*6]
			if !bytes.Equal(got, want) {
				t.Fatalf("packet %d repeat %d = %x, want %x", i, rep, got, want)
			}
		}
	}
}

// hexMAC parses a colon-separated MAC into 6 bytes for frame assertions.
func hexMAC(mac string) ([]byte, error) {
	parts := strings.Split(mac, ":")
	if len(parts) != 6 {
		return nil, fmt.Errorf("bad mac %q", mac)
	}
	out := make([]byte, 0, 6)
	for _, p := range parts {
		var b byte
		if _, err := fmt.Sscanf(p, "%02x", &b); err != nil {
			return nil, fmt.Errorf("bad mac %q: %w", mac, err)
		}
		out = append(out, b)
	}
	return out, nil
}

func TestAdminSwitchAuth(t *testing.T) {
	mock := &switchMock{mockStore: newMockStore(), result: cannedSwitchResult()}

	// Admin API disabled: 503, and the store must not be touched.
	srv := newSwitchServer(t, mock, "", nil)
	if rec := doSwitch(t, srv, "", map[string]any{"lab_id": "lab1"}); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("switch without admin token: status %d, want 503", rec.Code)
	}
	if mock.called {
		t.Error("SwitchLab called against disabled admin API")
	}

	// Wrong token: 401, store untouched.
	srv = newSwitchServer(t, mock, testSwitchToken, nil)
	if rec := doSwitch(t, srv, "wrong", map[string]any{"lab_id": "lab1"}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("switch with wrong token: status %d, want 401", rec.Code)
	}
	if mock.called {
		t.Error("SwitchLab called with wrong token")
	}
}

func TestAdminSwitchValidation(t *testing.T) {
	mock := &switchMock{mockStore: newMockStore(), result: cannedSwitchResult()}
	srv := newSwitchServer(t, mock, testSwitchToken, nil)

	// Missing lab_id: 400.
	if rec := doSwitch(t, srv, testSwitchToken, map[string]any{}); rec.Code != http.StatusBadRequest {
		t.Fatalf("switch without lab_id: status %d, want 400", rec.Code)
	}
	if mock.called {
		t.Error("SwitchLab called without lab_id")
	}

	// Wake requested with no sender configured: refused BEFORE any mutation.
	if rec := doSwitch(t, srv, testSwitchToken, map[string]any{"lab_id": "lab1", "wake": true}); rec.Code != http.StatusInternalServerError {
		t.Fatalf("switch --wake without sender: status %d, want 500", rec.Code)
	}
	if mock.called {
		t.Error("SwitchLab called despite unfulfillable wake request")
	}
}

// TestAdminSwitchStoreError maps a store failure (e.g. a node without a
// valid revision) to a 400 with the store's explanatory message.
func TestAdminSwitchStoreError(t *testing.T) {
	mock := &switchMock{mockStore: newMockStore(),
		err: fmt.Errorf("store: switch: node aa:bb:cc:dd:ee:02 has no valid revision; lab lab1 not switched")}
	srv := newSwitchServer(t, mock, testSwitchToken, nil)

	rec := doSwitch(t, srv, testSwitchToken, map[string]any{"lab_id": "lab1"})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("switch with store error: status %d, want 400", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "no valid revision") {
		t.Errorf("error body missing store message: %s", rec.Body.String())
	}
}

const testSwitchToken = "switch-test-token"
