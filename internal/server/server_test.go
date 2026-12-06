package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// activeLease returns a PENDING lease that has not expired.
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

			srv := New(ms, ":0", "")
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
	New(ms, "10.0.0.1", "").ServeHTTP(rec, req)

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
	New(ms, "10.0.0.1", "http://labmanager.internal:8080").ServeHTTP(rec2, req2)
	if !strings.Contains(rec2.Body.String(), "labmanager.server=http://labmanager.internal:8080") {
		t.Errorf("serverURL not advertised in script:\n%s", rec2.Body.String())
	}

	// x86_64 normalizes to amd64 in the script paths.
	req3 := httptest.NewRequest("GET", "http://10.0.0.1/boot/ipxe?mac="+mac+"&arch=x86_64", nil)
	rec3 := httptest.NewRecorder()
	New(ms, "10.0.0.1", "").ServeHTTP(rec3, req3)
	if !strings.Contains(rec3.Body.String(), "/boot/kernel/amd64/vmlinuz") {
		t.Errorf("x86_64 not normalized to amd64:\n%s", rec3.Body.String())
	}
}

func TestHandleBootIPXEInvalidMethod(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("POST", "/boot/ipxe?mac=aa:bb:cc:dd:ee:ff", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0", "")
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /boot/ipxe status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestHealthHandler(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("GET", "/health", nil)
	rec := httptest.NewRecorder()
	srv := New(ms, ":0", "")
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
	srv := New(ms, ":0", "")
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
		New(ms, ":0", "").ServeHTTP(rec, req)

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
	New(ms, "10.0.0.1", "").ServeHTTP(rec, req)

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

func TestReadTimeout(t *testing.T) {
	ms := newMockStore()
	srv := New(ms, ":0", "")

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
	srv := New(ms, ln.Addr().String(), "")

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
