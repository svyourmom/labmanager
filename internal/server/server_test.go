package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/svyourmom/labmanager/internal/ipxe"
	"github.com/svyourmom/labmanager/internal/store"
)

// mockStore implements nodeStore for testing.
type mockStore struct {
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
	n, ok := m.nodes[mac]
	if !ok {
		return nil, fmt.Errorf("%w: %s", store.ErrNotFound, mac)
	}
	return n, nil
}

func (m *mockStore) LatestPendingLease(_ context.Context, mac string) (*store.Lease, error) {
	l, ok := m.leases[mac]
	if !ok {
		return nil, fmt.Errorf("%w: %s", store.ErrNotFound, mac)
	}
	return l, nil
}

func TestHandleBootIPXE(t *testing.T) {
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
			url:         "/boot/ipxe",
			method:      "GET",
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "malformed mac",
			url:         "/boot/ipxe?mac=not-a-mac",
			method:      "GET",
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "unregistered mac",
			url:         "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff",
			method:      "GET",
			node:        nil,
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "idle node",
			url:         "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff",
			method:      "GET",
			node:        &store.Node{MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64"},
			lease:       &store.Lease{Token: "tok"},
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "error_halt node",
			url:         "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff",
			method:      "GET",
			node:        &store.Node{MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64", State: store.StateErrorHalt},
			lease:       &store.Lease{Token: "tok"},
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "streaming node",
			url:         "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff",
			method:      "GET",
			node:        &store.Node{MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64", State: store.StateStreaming},
			lease:       &store.Lease{Token: "tok"},
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "armed_capture with pending lease",
			url:         "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff",
			method:      "GET",
			node:        &store.Node{MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64", State: store.StateArmedCapture},
			lease:       &store.Lease{Token: "abc123"},
			wantStatus:  http.StatusOK,
			wantContent: "text/plain",
		},
		{
			name:        "armed_deploy with pending lease",
			url:         "/boot/ipxe?mac=11:22:33:44:55:66",
			method:      "GET",
			node:        &store.Node{MAC: "11:22:33:44:55:66", TargetDevID: "arm64", State: store.StateArmedDeploy},
			lease:       &store.Lease{Token: "xyz789"},
			wantStatus:  http.StatusOK,
			wantContent: "text/plain",
		},
		{
			name:        "armed_capture no lease",
			url:         "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff",
			method:      "GET",
			node:        &store.Node{MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64", State: store.StateArmedCapture},
			lease:       nil,
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
		{
			name:        "unsupported arch",
			url:         "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff",
			method:      "GET",
			node:        &store.Node{MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "riscv64"},
			lease:       &store.Lease{Token: "tok"},
			wantStatus:  http.StatusOK,
			wantBody:    ipxe.FailClosedBody,
			wantContent: "text/plain",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms := newMockStore()
			if tt.node != nil {
				ms.nodes[tuple(tt.node.MAC)] = tt.node
			}
			if tt.lease != nil && tt.node != nil {
				ms.leases[tuple(tt.node.MAC)] = tt.lease
			}

			req := httptest.NewRequest(tt.method, tt.url, nil)
			rec := httptest.NewRecorder()

			srv := New(ms, ":0")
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
	// Verify that when armed_capture has a pending lease, the script content
	// is a valid iPXE boot script.
	ms := newMockStore()
	ms.nodes[tuple("aa:bb:cc:dd:ee:ff")] = &store.Node{
		MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64",
		State: store.StateArmedCapture, LabID: "test-lab",
	}
	ms.leases[tuple("aa:bb:cc:dd:ee:ff")] = &store.Lease{Token: "abc123"}

	req := httptest.NewRequest("GET", "http://10.0.0.1/boot/ipxe?mac=aa:bb:cc:dd:ee:ff", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, "10.0.0.1")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	got := rec.Body.String()
	for _, want := range []string{
		"#!ipxe", "kernel", "initrd", "boot",
		"labmanager.server=10.0.0.1", "labmanager.token=abc123",
		"labmanager.mac=aa:bb:cc:dd:ee:ff",
		"/csls/kernels/amd64/vmlinuz", "/csls/initrds/amd64/initrd.img",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("script missing %q: %s", want, got)
		}
	}
}

func TestHandleBootIPXEInvalidMethod(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("POST", "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /boot/ipxe status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestHealthHandler(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("GET", "/health", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0")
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
	srv := New(ms, ":0")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /health status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestAdminHandler(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("POST", "/admin/prepare", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusCreated {
		t.Errorf("POST /admin/prepare status = %d, want %d", rec.Code, http.StatusCreated)
	}

	got, _ := io.ReadAll(rec.Body)
	var resp map[string]string
	if err := json.Unmarshal(got, &resp); err != nil {
		t.Fatalf("unmarshal admin response: %v", err)
	}
	if resp["message"] != "pending" {
		t.Errorf("admin message = %q, want %q", resp["message"], "pending")
	}
}

func TestAdminHandlerInvalidMethod(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("GET", "/admin/prepare", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /admin/prepare status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestMissingEndpoints(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("GET", "/nonexistent", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0")
	srv.ServeHTTP(rec, req)

	// Go's default mux returns 404 for unregistered paths.
	if rec.Code != http.StatusNotFound {
		t.Errorf("/nonexistent status = %d, want %d", rec.Code, http.StatusNotFound)
	}
}

func TestMACNormalization(t *testing.T) {
	// Test that uppercase MACs are normalized to lowercase.
	ms := newMockStore()
	ms.nodes[tuple("aa:bb:cc:dd:ee:ff")] = &store.Node{
		MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64",
		State: store.StateArmedCapture, LabID: "test-lab",
	}
	ms.leases[tuple("aa:bb:cc:dd:ee:ff")] = &store.Lease{Token: "abc123"}

	// Send uppercase MAC.
	req := httptest.NewRequest("GET", "/boot/ipxe?mac=AA:BB:CC:DD:EE:FF", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, "10.0.0.1")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	got := rec.Body.String()
	if !strings.Contains(got, "labmanager.mac=aa:bb:cc:dd:ee:ff") {
		t.Errorf("normalized MAC not in script: %s", got)
	}
}

func TestLeaseNotFound(t *testing.T) {
	ms := newMockStore()
	ms.nodes[tuple("aa:bb:cc:dd:ee:ff")] = &store.Node{
		MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64",
		State: store.StateArmedCapture, LabID: "test-lab",
	}
	// No lease for this node.

	req := httptest.NewRequest("GET", "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	got := rec.Body.String()
	if got != ipxe.FailClosedBody {
		t.Errorf("body = %q, want %q", got, ipxe.FailClosedBody)
	}
}

func TestLeaseNotFoundForNode(t *testing.T) {
	ms := newMockStore()
	ms.nodes[tuple("aa:bb:cc:dd:ee:ff")] = &store.Node{
		MAC: "aa:bb:cc:dd:ee:ff", TargetDevID: "amd64",
		State: store.StateArmedCapture, LabID: "test-lab",
	}
	// No lease registered — LatestPendingLease will return ErrNotFound.

	req := httptest.NewRequest("GET", "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusOK)
	}

	got := rec.Body.String()
	if got != ipxe.FailClosedBody {
		t.Errorf("body = %q, want %q", got, ipxe.FailClosedBody)
	}
}

func TestStoreLevelLatestPendingLease(t *testing.T) {
	// Integration test: verify that the store correctly filters expired leases.
	ctx := context.Background()
	s := testStore(t)

	// Create a lab and node for testing.
	labID := "lease-test"
	_, err := s.CreateLab(ctx, labID, "Lease test lab", "for testing LatestPendingLease")
	if err != nil {
		t.Fatalf("CreateLab: %v", err)
	}

	mac := "aa:bb:cc:dd:ee:01"
	_, err = s.RegisterNode(ctx, labID, mac, "lease-node", "amd64", "")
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

func tuple(mac string) string {
	return mac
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

func TestReadTimeout(t *testing.T) {
	ms := newMockStore()
	srv := New(ms, ":0")

	if srv.srv.ReadTimeout != 5*time.Second {
		t.Errorf("ReadTimeout = %v, want 5s", srv.srv.ReadTimeout)
	}
}

func TestServerStartStop(t *testing.T) {
	ms := newMockStore()
	ln, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := New(ms, ln.Addr().String())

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
