package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/svyourmom/labmanager/internal/ipxe"
	"github.com/svyourmom/labmanager/internal/store"
)

// mockStore implements nodeStore for testing.
type mockStore struct {
	mu     sync.Mutex
	nodes  map[string]*store.Node
	leases map[string]*store.Lease
}

func newMockStore() *mockStore {
	return &mockStore{
		nodes:  make(map[string]*store.Node),
		leases: make(map[string]*store.Lease),
	}
}

func (m *mockStore) GetNode(_ context.Context, mac string) (*store.Node, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n, ok := m.nodes[mac]
	if !ok {
		return nil, fmt.Errorf("%w: %s", store.ErrNotFound, mac)
	}
	return n, nil
}

func (m *mockStore) LatestPendingLease(_ context.Context, mac string) (*store.Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[mac]
	if !ok {
		return nil, fmt.Errorf("%w: %s", store.ErrNotFound, mac)
	}
	return l, nil
}

func (m *mockStore) VerifyLease(_ context.Context, token string, _ time.Time) (*store.Lease, *store.Node, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[token]
	if !ok {
		return nil, nil, fmt.Errorf("%w: %s", store.ErrNotFound, token)
	}
	if l.State != store.LeasePending {
		return nil, nil, fmt.Errorf("%w: %s is %s", store.ErrNotFound, token, l.State)
	}
	if !l.ExpiresAt.After(time.Now()) {
		return nil, nil, fmt.Errorf("%w: %s expired", store.ErrNotFound, token)
	}
	n, ok := m.nodes[l.NodeMAC]
	if !ok {
		return nil, nil, fmt.Errorf("%w: node %s", store.ErrNotFound, l.NodeMAC)
	}
	// Consume the lease and stream the node so a replay is rejected.
	l.State = store.LeaseConsumed
	l.ConsumedAt = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	n.State = store.StateStreaming
	return l, n, nil
}

func (m *mockStore) GetLease(_ context.Context, token string) (*store.Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if l, ok := m.leases[token]; ok {
		return l, nil
	}
	// The mock keys some entries by MAC (LatestPendingLease); scan as a
	// fallback so token lookups still find them.
	for _, l := range m.leases {
		if l.Token == token {
			return l, nil
		}
	}
	return nil, fmt.Errorf("%w: %s", store.ErrNotFound, token)
}

func (m *mockStore) GetRevision(_ context.Context, id string) (*store.Revision, error) {
	// The mock does not track revisions.
	return nil, fmt.Errorf("%w: %s", store.ErrNotFound, id)
}

func (m *mockStore) SetRevisionManifest(_ context.Context, _, _ string) error {
	// The mock does not track revisions.
	return nil
}

func (m *mockStore) CompleteTask(_ context.Context, token string, success bool, _ time.Time) (*store.CompleteResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[token]
	if !ok {
		return nil, fmt.Errorf("%w: %s", store.ErrNotFound, token)
	}
	if l.State != store.LeaseConsumed {
		return nil, fmt.Errorf("%w: %s is %s", store.ErrNotFound, token, l.State)
	}
	res := &store.CompleteResult{LabID: l.LabID, NodeMAC: l.NodeMAC}
	if success {
		l.State = store.LeaseCompleted
		res.NodeState = store.StateIdle
		if l.Mode == store.ModeCapture {
			res.RevisionID = "mock-rev-uuid"
			res.Seq = 1
		}
		return res, nil
	}
	l.State = store.LeaseFailed
	res.NodeState = store.StateErrorHalt
	return res, nil
}

// Admin API methods (US-006): the task-path tests in this file never touch
// the admin surface, so these stubs only exist to satisfy nodeStore.

func (m *mockStore) CreateLab(_ context.Context, _, _, _ string) (*store.Lab, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) ListLabs(_ context.Context) ([]*store.Lab, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) RegisterNode(_ context.Context, _, _, _, _, _ string) (*store.Node, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) ListNodes(_ context.Context, _ string) ([]*store.Node, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) UpdateNodeState(_ context.Context, _, _ string) error {
	return fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) CreateLease(_ context.Context, _, _, _, _ string, _ time.Time) (*store.Lease, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) SetLeaseState(_ context.Context, _, _ string) error {
	return fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) ListRevisions(_ context.Context, _ string) ([]*store.Revision, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) CreateRevision(_ context.Context, _, _, _ string) (*store.Revision, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

func (m *mockStore) SwitchLab(_ context.Context, _ string, _, _ time.Time) (*store.SwitchResult, error) {
	return nil, fmt.Errorf("mockStore: admin API unused in these tests")
}

// activeLease returns a PENDING lease that has not expired.
// The caller must set NodeMAC and Mode before using the returned lease, since
// VerifyHandler looks up the node by lease.NodeMAC.
func activeLease(token string) *store.Lease {
	return &store.Lease{Token: token, State: store.LeasePending, ExpiresAt: time.Now().Add(time.Hour)}
}

// armedNode returns a registered node in an armed state. TargetDevID is
// deliberately a realistic disk serial: the boot architecture must come from
// the arch query parameter, never from the node record.
func armedNode(mac, state string) *store.Node {
	return &store.Node{
		MAC:         mac,
		TargetDevID: "ata-WDC_WD10EZEX-08WN4A0_WD-WMC4N1234567",
		State:       state,
		LabID:       "test-lab",
	}
}

func TestHandleBootIPXE(t *testing.T) {
	const mac = "aa:bb:cc:dd:ee:ff"
	tests := []struct {
		name        string
		url         string
		method      string
		node        *store.Node
		lease       *store.Lease
		wantStatus  int
		wantBody    string
		wantContent string
	}{
		{
			name:        "missing mac parameter",
			url:         "/boot/ipxe?arch=amd64",
			method:      "GET",
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "malformed mac",
			url:         "/boot/ipxe?mac=not-a-mac&arch=amd64",
			method:      "GET",
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "unregistered mac",
			url:         "/boot/ipxe?mac=" + mac + "&arch=amd64",
			method:      "GET",
			node:        nil,
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "idle node",
			url:         "/boot/ipxe?mac=" + mac + "&arch=amd64",
			method:      "GET",
			node:        armedNode(mac, store.StateIdle),
			lease:       activeLease("tok"),
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "error_halt node",
			url:         "/boot/ipxe?mac=" + mac + "&arch=amd64",
			method:      "GET",
			node:        armedNode(mac, store.StateErrorHalt),
			lease:       activeLease("tok"),
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "streaming node",
			url:         "/boot/ipxe?mac=" + mac + "&arch=amd64",
			method:      "GET",
			node:        armedNode(mac, store.StateStreaming),
			lease:       activeLease("tok"),
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "armed_capture with pending lease",
			url:         "/boot/ipxe?mac=" + mac + "&arch=amd64",
			method:      "GET",
			node:        armedNode(mac, store.StateArmedCapture),
			lease:       activeLease("abc123"),
			wantStatus:  http.StatusOK,
			wantBody:    "", // script content asserted in TestHandleBootIPXEValidScriptContent
			wantContent: "text/plain",
		},
		{
			name:        "armed_deploy with pending lease",
			url:         "/boot/ipxe?mac=11:22:33:44:55:66&arch=arm64",
			method:      "GET",
			node:        armedNode("11:22:33:44:55:66", store.StateArmedDeploy),
			lease:       activeLease("xyz789"),
			wantStatus:  http.StatusOK,
			wantBody:    "",
			wantContent: "text/plain",
		},
		{
			name:        "armed_capture no lease",
			url:         "/boot/ipxe?mac=" + mac + "&arch=amd64",
			method:      "GET",
			node:        armedNode(mac, store.StateArmedCapture),
			lease:       nil,
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "armed_capture expired lease",
			url:         "/boot/ipxe?mac=" + mac + "&arch=amd64",
			method:      "GET",
			node:        armedNode(mac, store.StateArmedCapture),
			lease:       &store.Lease{Token: "tok", State: store.LeasePending, ExpiresAt: time.Now().Add(-time.Hour)},
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "missing arch parameter",
			url:         "/boot/ipxe?mac=" + mac,
			method:      "GET",
			node:        armedNode(mac, store.StateArmedCapture),
			lease:       activeLease("tok"),
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "unsupported arch",
			url:         "/boot/ipxe?mac=" + mac + "&arch=riscv64",
			method:      "GET",
			node:        armedNode(mac, store.StateArmedCapture),
			lease:       activeLease("tok"),
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "arch x86_64 accepted as amd64",
			url:         "/boot/ipxe?mac=" + mac + "&arch=x86_64",
			method:      "GET",
			node:        armedNode(mac, store.StateArmedCapture),
			lease:       activeLease("tok"),
			wantStatus:  http.StatusOK,
			wantBody:    "",
			wantContent: "text/plain",
		},
		{
			name:        "arch aarch64 accepted as arm64",
			url:         "/boot/ipxe?mac=" + mac + "&arch=aarch64",
			method:      "GET",
			node:        armedNode(mac, store.StateArmedDeploy),
			lease:       activeLease("tok"),
			wantStatus:  http.StatusOK,
			wantBody:    "",
			wantContent: "text/plain",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms := newMockStore()
			if tt.node != nil {
				ms.nodes[tt.node.MAC] = tt.node
			}
			if tt.lease != nil && tt.node != nil {
				ms.leases[tt.node.MAC] = tt.lease
			}

			req := httptest.NewRequest(tt.method, tt.url, nil)
			rec := httptest.NewRecorder()

			srv := New(ms, nil, ":0", "")
			srv.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}

			gotBody := rec.Body.String()
			if tt.wantBody != "" && gotBody != tt.wantBody {
				t.Errorf("body = %q, want %q", gotBody, tt.wantBody)
			}

			contentType := rec.Header().Get("Content-Type")
			if contentType != tt.wantContent {
				t.Errorf("Content-Type = %q, want %q", contentType, tt.wantContent)
			}
		})
	}
}

func TestHandleBootIPXEValidScriptContent(t *testing.T) {
	const mac = "aa:bb:cc:dd:ee:ff"
	ms := newMockStore()
	ms.nodes[mac] = armedNode(mac, store.StateArmedCapture)
	ms.leases[mac] = activeLease("abc123")

	// serverURL empty: falls back to the request Host header.
	req := httptest.NewRequest("GET", "http://10.0.0.1/boot/ipxe?mac="+mac+"&arch=amd64", nil)
	rec := httptest.NewRecorder()
	New(ms, nil, "10.0.0.1", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	got := rec.Body.String()
	for _, want := range []string{
		"#!ipxe", "kernel", "initrd", "boot",
		"labmanager.server=10.0.0.1", "labmanager.token=abc123",
		"labmanager.mac=" + mac, "console=ttyS0",
		"/boot/kernel/amd64/vmlinuz", "/boot/initrd/amd64/worker.cpio.gz",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("script missing %q:\n%s", want, got)
		}
	}

	// An explicit serverURL wins over the Host header.
	req2 := httptest.NewRequest("GET", "http://10.0.0.1/boot/ipxe?mac="+mac+"&arch=amd64", nil)
	rec2 := httptest.NewRecorder()
	New(ms, nil, "10.0.0.1", "http://labmanager.internal:8080").ServeHTTP(rec2, req2)
	if !strings.Contains(rec2.Body.String(), "labmanager.server=http://labmanager.internal:8080") {
		t.Errorf("serverURL not advertised in script:\n%s", rec2.Body.String())
	}

	// x86_64 normalizes to amd64 in the script paths.
	req3 := httptest.NewRequest("GET", "http://10.0.0.1/boot/ipxe?mac="+mac+"&arch=x86_64", nil)
	rec3 := httptest.NewRecorder()
	New(ms, nil, "10.0.0.1", "").ServeHTTP(rec3, req3)
	if !strings.Contains(rec3.Body.String(), "/boot/kernel/amd64/vmlinuz") {
		t.Errorf("x86_64 not normalized to amd64:\n%s", rec3.Body.String())
	}
}

func TestHandleBootIPXEInvalidMethod(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("POST", "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, nil, ":0", "")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /boot/ipxe status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestHealthHandler(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("GET", "/health", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, nil, ":0", "")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("health status = %d, want %d", rec.Code, http.StatusOK)
	}

	var resp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal health: %v", err)
	}
	if resp["status"] != "ok" {
		t.Errorf("health status = %q, want %q", resp["status"], "ok")
	}
}

func TestHealthHandlerInvalidMethod(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("POST", "/health", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, nil, ":0", "")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /health status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestUnregisteredEndpoints(t *testing.T) {
	ms := newMockStore()
	for _, path := range []string{"/nonexistent", "/admin/prepare"} {
		req := httptest.NewRequest("GET", path, nil)
		rec := httptest.NewRecorder()
		New(ms, nil, ":0", "").ServeHTTP(rec, req)

		// Go's default mux returns 404 for unregistered paths.
		if rec.Code != http.StatusNotFound {
			t.Errorf("%s status = %d, want %d", path, rec.Code, http.StatusNotFound)
		}
	}
}

func TestMACNormalization(t *testing.T) {
	// Uppercase MACs are normalized to lowercase before lookup and boot.
	const mac = "aa:bb:cc:dd:ee:ff"
	ms := newMockStore()
	ms.nodes[mac] = armedNode(mac, store.StateArmedCapture)
	ms.leases[mac] = activeLease("abc123")

	req := httptest.NewRequest("GET", "/boot/ipxe?mac=AA:BB:CC:DD:EE:FF&arch=amd64", nil)
	rec := httptest.NewRecorder()
	New(ms, nil, "10.0.0.1", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	got := rec.Body.String()
	if !strings.Contains(got, "labmanager.mac="+mac) {
		t.Errorf("normalized MAC not in script: %s", got)
	}
}

func TestStoreLevelLatestPendingLease(t *testing.T) {
	// Integration test: verify that the store correctly filters consumed
	// and expired leases.
	ctx := context.Background()
	s := testStore(t)

	// Create a lab and node for testing.
	labID := "lease-test"
	_, err := s.CreateLab(ctx, labID, "Lease test lab", "for testing LatestPendingLease")
	if err != nil {
		t.Fatalf("CreateLab: %v", err)
	}

	mac := "aa:bb:cc:dd:ee:01"
	_, err = s.RegisterNode(ctx, labID, mac, "lease-node", "ata-disk-serial-1", "")
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}

	// Insert a CONSUMED lease (should NOT be returned).
	_, err = s.DB().ExecContext(ctx,
		`INSERT INTO leases (token, node_mac, lab_id, mode, state, expires_at, created_at) VALUES (?, ?, ?, ?, ?, datetime('now'), datetime('now'))`,
		"consumed", mac, labID, "CAPTURE", store.LeaseConsumed)
	if err != nil {
		t.Fatalf("insert consumed lease: %v", err)
	}

	// Insert a PENDING lease (should be returned).
	_, err = s.DB().ExecContext(ctx,
		`INSERT INTO leases (token, node_mac, lab_id, mode, state, expires_at, created_at) VALUES (?, ?, ?, ?, ?, datetime('now', '+1 hour'), datetime('now'))`,
		"pending", mac, labID, "CAPTURE", store.LeasePending)
	if err != nil {
		t.Fatalf("insert pending lease: %v", err)
	}

	// Insert an EXPIRED lease (should NOT be returned).
	_, err = s.DB().ExecContext(ctx,
		`INSERT INTO leases (token, node_mac, lab_id, mode, state, expires_at, created_at) VALUES (?, ?, ?, ?, ?, datetime('now', '-1 hour'), datetime('now', '-2 hours'))`,
		"expired", mac, labID, "CAPTURE", store.LeaseExpired)
	if err != nil {
		t.Fatalf("insert expired lease: %v", err)
	}

	// LatestPendingLease should return the PENDING lease.
	lease, err := s.LatestPendingLease(ctx, mac)
	if err != nil {
		t.Fatalf("LatestPendingLease: %v", err)
	}
	if lease.Token != "pending" {
		t.Errorf("token = %q, want %q", lease.Token, "pending")
	}

	// Request for non-existent MAC should return ErrNotFound.
	_, err = s.LatestPendingLease(ctx, "ff:ee:dd:cc:bb:aa")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("LatestPendingLease(missing) err = %v, want ErrNotFound", err)
	}

	// Request for node with no pending lease should return ErrNotFound.
	_, err = s.LatestPendingLease(ctx, "aa:bb:cc:dd:ee:02")
	if !errors.Is(err, store.ErrNotFound) {
		t.Errorf("LatestPendingLease(no pending) err = %v, want ErrNotFound", err)
	}
}

func testStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// --- VerifyHandler tests (real store) ---

func mustCreateLab(t *testing.T, s *store.Store, id string) {
	t.Helper()
	if _, err := s.CreateLab(context.Background(), id, "lab "+id, ""); err != nil {
		t.Fatalf("CreateLab(%s): %v", id, err)
	}
}

// mustRegisterNode registers a node and (optionally) arms it: state ""
// leaves the node IDLE. TargetDevID is a realistic disk serial.
func mustRegisterNode(t *testing.T, s *store.Store, labID, mac, state string) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.RegisterNode(ctx, labID, mac, "host", "ata-SERIAL-123", ""); err != nil {
		t.Fatalf("RegisterNode(%s): %v", mac, err)
	}
	if state != "" {
		if err := s.UpdateNodeState(ctx, mac, state); err != nil {
			t.Fatalf("UpdateNodeState(%s -> %s): %v", mac, state, err)
		}
	}
}

func mustCreateLease(t *testing.T, s *store.Store, mac, labID, mode, revisionID string, expiresAt time.Time) *store.Lease {
	t.Helper()
	l, err := s.CreateLease(context.Background(), mac, labID, mode, revisionID, expiresAt)
	if err != nil {
		t.Fatalf("CreateLease: %v", err)
	}
	return l
}

func postJSON(t *testing.T, srv *Server, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest("POST", path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func TestVerifyHandlerBadRequest(t *testing.T) {
	srv := New(testStore(t), nil, ":0", "")

	tests := []struct{ name, body, wantBody string }{
		{"malformed JSON", `{not json}`, "{\"error\":\"invalid JSON body\"}\n"},
		{"missing token", `{"token":""}`, "{\"error\":\"missing token\"}\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := postJSON(t, srv, "/api/v1/tasks/verify", tt.body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
			if rec.Body.String() != tt.wantBody {
				t.Errorf("body = %q, want %q", rec.Body.String(), tt.wantBody)
			}
		})
	}
}

func TestVerifyHandlerRejections(t *testing.T) {
	const (
		mac   = "aa:bb:cc:dd:ee:ff"
		labID = "verify-lab"
	)
	const wantForbidden = "{\"error\":\"forbidden\"}\n"

	tests := []struct {
		name      string
		nodeState string
		mode      string
		expired   bool
		knownTok  bool
	}{
		{"unknown token", store.StateArmedCapture, store.ModeCapture, false, false},
		{"expired token", store.StateArmedCapture, store.ModeCapture, true, true},
		{"node not armed", store.StateIdle, store.ModeCapture, false, true},
		{"mode mismatch: capture lease on deploy-armed node", store.StateArmedDeploy, store.ModeCapture, false, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := testStore(t)
			mustCreateLab(t, s, labID)
			mustRegisterNode(t, s, labID, mac, tt.nodeState)

			body := `{"token":"no-such-token"}`
			var leaseToken string
			if tt.knownTok {
				expiresAt := time.Now().Add(time.Hour)
				if tt.expired {
					expiresAt = time.Now().Add(-time.Hour)
				}
				l := mustCreateLease(t, s, mac, labID, tt.mode, "", expiresAt)
				leaseToken = l.Token
				body = `{"token":"` + leaseToken + `"}`
			}

			rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/verify", body)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("status = %d, want %d (body %q)", rec.Code, http.StatusForbidden, rec.Body.String())
			}
			if rec.Body.String() != wantForbidden {
				t.Errorf("body = %q, want %q", rec.Body.String(), wantForbidden)
			}

			// No mutation on any rejection path.
			if tt.knownTok {
				l, err := s.GetLease(context.Background(), leaseToken)
				if err != nil {
					t.Fatalf("GetLease: %v", err)
				}
				if l.State != store.LeasePending {
					t.Errorf("lease state = %q, want PENDING after rejection", l.State)
				}
			}
			n, err := s.GetNode(context.Background(), mac)
			if err != nil {
				t.Fatalf("GetNode: %v", err)
			}
			if n.State != tt.nodeState {
				t.Errorf("node state = %q, want %q after rejection", n.State, tt.nodeState)
			}
		})
	}
}

func TestVerifyHandlerSuccessCapture(t *testing.T) {
	const (
		mac   = "aa:bb:cc:dd:ee:ff"
		labID = "verify-lab"
	)
	s := testStore(t)
	mustCreateLab(t, s, labID)
	mustRegisterNode(t, s, labID, mac, store.StateArmedCapture)
	l := mustCreateLease(t, s, mac, labID, store.ModeCapture, "", time.Now().Add(time.Hour))

	rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/verify", `{"token":"`+l.Token+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}
	want := `{"mode":"CAPTURE","target_dev_id":"ata-SERIAL-123","artifacts":{}}` + "\n"
	if rec.Body.String() != want {
		t.Errorf("body = %q, want %q", rec.Body.String(), want)
	}

	// Durable state: lease CONSUMED with consumed_at set, node STREAMING.
	ctx := context.Background()
	gl, err := s.GetLease(ctx, l.Token)
	if err != nil || gl.State != store.LeaseConsumed || !gl.ConsumedAt.Valid {
		t.Errorf("lease = %+v (err %v), want CONSUMED with consumed_at", gl, err)
	}
	gn, err := s.GetNode(ctx, mac)
	if err != nil || gn.State != store.StateStreaming {
		t.Errorf("node = %+v (err %v), want STREAMING", gn, err)
	}
}

func TestVerifyHandlerSuccessDeploy(t *testing.T) {
	const (
		mac   = "aa:bb:cc:dd:ee:ff"
		labID = "verify-lab"
	)
	s := testStore(t)
	mustCreateLab(t, s, labID)
	mustRegisterNode(t, s, labID, mac, store.StateArmedDeploy)

	// DEPLOY leases reference a revision (FK-enforced), so create one.
	rev, err := s.CreateRevision(context.Background(), labID, mac, "sha256:image")
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	l := mustCreateLease(t, s, mac, labID, store.ModeDeploy, rev.ID, time.Now().Add(time.Hour))

	rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/verify", `{"token":"`+l.Token+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}

	var resp verifyResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v (body %q)", err, rec.Body.String())
	}
	if resp.Mode != store.ModeDeploy {
		t.Errorf("mode = %q, want DEPLOY", resp.Mode)
	}
	if resp.TargetDevID != "ata-SERIAL-123" {
		t.Errorf("target_dev_id = %q, want the node's disk serial", resp.TargetDevID)
	}
	if resp.RevisionID != rev.ID {
		t.Errorf("revision_id = %q, want %q", resp.RevisionID, rev.ID)
	}
	wantManifest := "/api/v1/images/" + labID + "/" + mac + "/" + rev.ID + "/manifest.json"
	if resp.Artifacts["manifest"] != wantManifest {
		t.Errorf("artifacts[manifest] = %q, want %q", resp.Artifacts["manifest"], wantManifest)
	}
}

func TestVerifyHandlerInvalidMethod(t *testing.T) {
	ms := newMockStore()
	ms.nodes["aa:bb:cc:dd:ee:ff"] = armedNode("aa:bb:cc:dd:ee:ff", store.StateArmedCapture)
	ms.leases["tok"] = activeLease("tok")

	req := httptest.NewRequest("GET", "/api/v1/tasks/verify?token=tok", nil)
	rec := httptest.NewRecorder()
	New(ms, nil, ":0", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/v1/tasks/verify status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestVerifyHandlerConcurrent(t *testing.T) {
	// One-shot invariant end-to-end over HTTP: 8 goroutines verify the
	// same token against a real store; exactly one may get 200.
	const (
		mac   = "aa:bb:cc:dd:ee:01"
		labID = "race-lab"
	)
	s := testStore(t)
	mustCreateLab(t, s, labID)
	mustRegisterNode(t, s, labID, mac, store.StateArmedCapture)
	l := mustCreateLease(t, s, mac, labID, store.ModeCapture, "", time.Now().Add(time.Hour))

	srv := New(s, nil, ":0", "")
	const racers = 8
	codes := make(chan int, racers)
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest("POST", "/api/v1/tasks/verify",
				strings.NewReader(`{"token":"`+l.Token+`"}`))
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			codes <- rec.Code
		}()
	}
	wg.Wait()
	close(codes)

	okCount, forbiddenCount := 0, 0
	for c := range codes {
		switch c {
		case http.StatusOK:
			okCount++
		case http.StatusForbidden:
			forbiddenCount++
		default:
			t.Errorf("unexpected status %d from verify racer", c)
		}
	}
	if okCount != 1 || forbiddenCount != racers-1 {
		t.Errorf("verify: %d ok / %d forbidden out of %d racers, want 1 / %d",
			okCount, forbiddenCount, racers, racers-1)
	}
}

// --- CompleteHandler tests (real store) ---

func TestCompleteHandlerBadRequest(t *testing.T) {
	srv := New(testStore(t), nil, ":0", "")

	tests := []struct{ name, body, wantBody string }{
		{"malformed JSON", `{bad}`, "{\"error\":\"invalid JSON body\"}\n"},
		{"missing token", `{"success":true}`, "{\"error\":\"missing token\"}\n"},
		{"missing success", `{"token":"tok"}`, "{\"error\":\"missing success flag\"}\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := postJSON(t, srv, "/api/v1/tasks/complete", tt.body)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want %d", rec.Code, http.StatusBadRequest)
			}
			if rec.Body.String() != tt.wantBody {
				t.Errorf("body = %q, want %q", rec.Body.String(), tt.wantBody)
			}
		})
	}
}

func TestCompleteHandlerRejections(t *testing.T) {
	const (
		mac   = "aa:bb:cc:dd:ee:ff"
		labID = "complete-lab"
	)
	const wantForbidden = "{\"error\":\"forbidden\"}\n"

	t.Run("unknown token", func(t *testing.T) {
		s := testStore(t)
		// Regression: token validation comes first; unknown tokens get the
		// generic 403 regardless of body shape. The second body also guards
		// that a stale client-supplied sha256_manifest field (dropped in
		// US-004; the manifest is server-computed) is simply ignored.
		for _, body := range []string{
			`{"token":"nope","success":true}`,
			`{"token":"nope","success":true,"sha256_manifest":"sha256:x"}`,
		} {
			rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/complete", body)
			if rec.Code != http.StatusForbidden {
				t.Errorf("body %s: status = %d, want %d", body, rec.Code, http.StatusForbidden)
			}
			if rec.Body.String() != wantForbidden {
				t.Errorf("body %s: %q, want %q", body, rec.Body.String(), wantForbidden)
			}
		}
	})

	t.Run("unverified token", func(t *testing.T) {
		s := testStore(t)
		mustCreateLab(t, s, labID)
		mustRegisterNode(t, s, labID, mac, store.StateArmedCapture)
		l := mustCreateLease(t, s, mac, labID, store.ModeCapture, "", time.Now().Add(time.Hour))

		rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/complete",
			`{"token":"`+l.Token+`","success":true}`)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want %d (body %q)", rec.Code, http.StatusForbidden, rec.Body.String())
		}

		// Nothing mutated: node still armed, lease still PENDING.
		n, err := s.GetNode(context.Background(), mac)
		if err != nil || n.State != store.StateArmedCapture {
			t.Errorf("node = %+v (err %v), want ARMED_CAPTURE after rejected complete", n, err)
		}
		gl, err := s.GetLease(context.Background(), l.Token)
		if err != nil || gl.State != store.LeasePending {
			t.Errorf("lease = %+v (err %v), want PENDING after rejected complete", gl, err)
		}
	})
}

func TestCompleteHandlerSuccess(t *testing.T) {
	const (
		mac   = "aa:bb:cc:dd:ee:ff"
		labID = "complete-lab"
	)

	// verified arms a node, creates a lease, and verifies it so the token
	// is CONSUMED and the node STREAMING — the only completable state.
	verified := func(t *testing.T, s *store.Store, mode string) *store.Lease {
		t.Helper()
		nodeState := store.StateArmedCapture
		if mode == store.ModeDeploy {
			nodeState = store.StateArmedDeploy
		}
		mustCreateLab(t, s, labID)
		mustRegisterNode(t, s, labID, mac, nodeState)
		l := mustCreateLease(t, s, mac, labID, mode, "", time.Now().Add(time.Hour))
		rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/verify", `{"token":"`+l.Token+`"}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("verify status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
		}
		return l
	}

	countRevisions := func(t *testing.T, s *store.Store) int {
		t.Helper()
		var n int
		if err := s.DB().QueryRow(`SELECT COUNT(*) FROM revisions WHERE node_mac = ?`, mac).Scan(&n); err != nil {
			t.Fatalf("count revisions: %v", err)
		}
		return n
	}

	t.Run("deploy success commits no revision", func(t *testing.T) {
		// DEPLOY tasks pull artifacts; they never commit a revision.
		s := testStore(t)
		l := verified(t, s, store.ModeDeploy)

		rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/complete",
			`{"token":"`+l.Token+`","success":true}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
		}
		if want := "{\"node_state\":\"IDLE\",\"status\":\"ok\"}\n"; rec.Body.String() != want {
			t.Errorf("body = %q, want %q", rec.Body.String(), want)
		}
		n, err := s.GetNode(context.Background(), mac)
		if err != nil || n.State != store.StateIdle {
			t.Errorf("node = %+v (err %v), want IDLE", n, err)
		}
		if n := countRevisions(t, s); n != 0 {
			t.Errorf("revisions = %d, want 0 (DEPLOY captures nothing)", n)
		}
	})

	t.Run("capture success commits revision without imaging store", func(t *testing.T) {
		// US-004: the manifest is server-computed at promotion time, so
		// every successful CAPTURE commits revision metadata. Without an
		// imaging store there is no staging to promote, but the row still
		// lands (the promotion itself is covered in imaging_test.go).
		s := testStore(t)
		l := verified(t, s, store.ModeCapture)

		rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/complete",
			`{"token":"`+l.Token+`","success":true}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
		}
		if want := "{\"node_state\":\"IDLE\",\"status\":\"ok\"}\n"; rec.Body.String() != want {
			t.Errorf("body = %q, want %q", rec.Body.String(), want)
		}
		if n := countRevisions(t, s); n != 1 {
			t.Errorf("revisions = %d, want 1", n)
		}
		gl, err := s.GetLease(context.Background(), l.Token)
		if err != nil || gl.State != store.LeaseCompleted {
			t.Errorf("lease = %+v (err %v), want COMPLETED", gl, err)
		}
	})

	t.Run("failure halts the node", func(t *testing.T) {
		s := testStore(t)
		l := verified(t, s, store.ModeCapture)

		rec := postJSON(t, New(s, nil, ":0", ""), "/api/v1/tasks/complete",
			`{"token":"`+l.Token+`","success":false}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
		}
		if want := "{\"node_state\":\"ERROR_HALT\",\"status\":\"ok\"}\n"; rec.Body.String() != want {
			t.Errorf("body = %q, want %q", rec.Body.String(), want)
		}
		n, err := s.GetNode(context.Background(), mac)
		if err != nil || n.State != store.StateErrorHalt {
			t.Errorf("node = %+v (err %v), want ERROR_HALT", n, err)
		}
		gl, err := s.GetLease(context.Background(), l.Token)
		if err != nil || gl.State != store.LeaseFailed {
			t.Errorf("lease = %+v (err %v), want FAILED", gl, err)
		}
	})

	t.Run("double complete", func(t *testing.T) {
		s := testStore(t)
		l := verified(t, s, store.ModeCapture)
		srv := New(s, nil, ":0", "")

		body := `{"token":"` + l.Token + `","success":true}`
		if rec := postJSON(t, srv, "/api/v1/tasks/complete", body); rec.Code != http.StatusOK {
			t.Fatalf("first complete status = %d, want 200", rec.Code)
		}
		if rec := postJSON(t, srv, "/api/v1/tasks/complete", body); rec.Code != http.StatusForbidden {
			t.Errorf("second complete status = %d, want 403", rec.Code)
		}
	})
}

func TestCompleteHandlerInvalidMethod(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("GET", "/api/v1/tasks/complete?token=tok", nil)
	rec := httptest.NewRecorder()
	New(ms, nil, ":0", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/v1/tasks/complete status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}
func TestServerStartStop(t *testing.T) {
	ms := newMockStore()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := New(ms, nil, ln.Addr().String(), "")

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.srv.Serve(ln)
	}()

	// Verify server is listening by hitting health.
	time.Sleep(10 * time.Millisecond)

	resp, err := http.Get(fmt.Sprintf("http://%s/health", ln.Addr()))
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("GET /health status = %d, want %d", resp.StatusCode, http.StatusOK)
	}

	// Shutdown.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// After Shutdown, Serve returns with a non-nil error (expected).
	if err := <-errCh; err == nil {
		t.Fatal("Start goroutine exited without error (expected non-nil after Shutdown)")
	}
}
