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

func (m *mockStore) VerifyLease(_ context.Context, token string, _ time.Time) (*store.Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[token]
	if !ok {
		return nil, fmt.Errorf("%w: %s", store.ErrNotFound, token)
	}
	if l.State == store.LeaseConsumed || l.State == store.LeaseCompleted || l.State == store.LeaseFailed {
		return nil, fmt.Errorf("%w: %s is %s", store.ErrNotFound, token, l.State)
	}
	if l.State != store.LeasePending {
		return nil, fmt.Errorf("%w: %s is %s", store.ErrNotFound, token, l.State)
	}
	if !l.ExpiresAt.After(time.Now()) {
		return nil, fmt.Errorf("%w: %s expired", store.ErrNotFound, token)
	}
	// Consume the lease so a replay is rejected.
	l.State = store.LeaseConsumed
	l.ConsumedAt = sql.NullTime{Time: time.Now().UTC(), Valid: true}
	return l, nil
}

func (m *mockStore) CompleteTask(_ context.Context, token string, success bool, _ time.Time, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.leases[token]
	if !ok {
		return fmt.Errorf("%w: %s", store.ErrNotFound, token)
	}
	if l.State != store.LeaseConsumed {
		return fmt.Errorf("%w: %s is %s", store.ErrNotFound, token, l.State)
	}
	if success {
		l.State = store.LeaseCompleted
	} else {
		l.State = store.LeaseFailed
	}
	return nil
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

// --- VerifyHandler tests ---

func TestVerifyHandler(t *testing.T) {
	const (
		mac          = "aa:bb:cc:dd:ee:ff"
		token        = "valid-token"
		anotherToken = "other-token"
	)

	tests := []struct {
		name       string
		body       string
		leases     map[string]*store.Lease
		nodes      map[string]*store.Node
		wantStatus int
		wantBody   string
	}{
		{
			name:       "missing token",
			body:       `{"token":""}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusBadRequest,
			wantBody:   "missing token\n",
		},
		{
			name:       "malformed JSON",
			body:       `{not json}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusBadRequest,
			wantBody:   "invalid JSON body\n",
		},
		{
			name:       "unknown token",
			body:       `{"token":"no-such-token"}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusForbidden,
			wantBody:   "forbidden\n",
		},
		{
			name:       "consumed token replay",
			body:       `{"token":"replayed"}`,
			leases:     map[string]*store.Lease{anotherToken: {Token: anotherToken, State: store.LeaseConsumed, NodeMAC: mac}},
			nodes:      map[string]*store.Node{mac: armedNode(mac, store.StateStreaming)},
			wantStatus: http.StatusForbidden,
			wantBody:   "forbidden\n",
		},
		{
			name:       "expired token",
			body:       `{"token":"expired"}`,
			leases:     map[string]*store.Lease{token: {Token: token, State: store.LeasePending, NodeMAC: mac, ExpiresAt: time.Now().Add(-time.Hour)}},
			nodes:      map[string]*store.Node{mac: armedNode(mac, store.StateArmedCapture)},
			wantStatus: http.StatusForbidden,
			wantBody:   "forbidden\n",
		},
		{
			name:       "successful capture verify",
			body:       `{"token":"valid-token"}`,
			leases:     map[string]*store.Lease{token: {Token: token, State: store.LeasePending, NodeMAC: mac, Mode: store.ModeCapture, ExpiresAt: time.Now().Add(time.Hour)}},
			nodes:      map[string]*store.Node{mac: armedNode(mac, store.StateArmedCapture)},
			wantStatus: http.StatusOK,
			wantBody:   `{"mode":"CAPTURE","target_dev_id":"ata-WDC_WD10EZEX-08WN4A0_WD-WMC4N1234567","artifacts":{}}` + "\n",
		},
		{
			name: "successful deploy verify",
			body: `{"token":"deploy-token"}`,
			leases: map[string]*store.Lease{
				"deploy-token": {Token: "deploy-token", State: store.LeasePending, NodeMAC: mac, Mode: store.ModeDeploy, RevisionID: "rev-123", ExpiresAt: time.Now().Add(time.Hour)},
			},
			nodes:      map[string]*store.Node{mac: armedNode(mac, store.StateArmedDeploy)},
			wantStatus: http.StatusOK,
			wantBody:   `{"mode":"DEPLOY","target_dev_id":"ata-WDC_WD10EZEX-08WN4A0_WD-WMC4N1234567","artifacts":{"initrd":"worker.cpio.gz","kernel":"vmlinuz"}}` + "\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms := newMockStore()
			for k, v := range tt.leases {
				ms.leases[k] = v
			}
			for k, v := range tt.nodes {
				ms.nodes[k] = v
			}

			req := httptest.NewRequest("POST", "/api/v1/tasks/verify", strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			New(ms, ":0", "").ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			got := rec.Body.String()
			if got != tt.wantBody {
				t.Errorf("body = %q, want %q", got, tt.wantBody)
			}
		})
	}
}

func TestVerifyHandlerInvalidMethod(t *testing.T) {
	ms := newMockStore()
	ms.nodes["aa:bb:cc:dd:ee:ff"] = armedNode("aa:bb:cc:dd:ee:ff", store.StateArmedCapture)
	ms.leases["tok"] = activeLease("tok")

	req := httptest.NewRequest("GET", "/api/v1/tasks/verify?token=tok", nil)
	rec := httptest.NewRecorder()
	New(ms, ":0", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/v1/tasks/verify status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestVerifyHandlerNodeNotFound(t *testing.T) {
	ms := newMockStore()
	ms.leases["tok"] = activeLease("tok")
	// Node not registered — VerifyLease succeeds but GetNode fails.
	ms.nodes = map[string]*store.Node{} // empty

	req := httptest.NewRequest("POST", "/api/v1/tasks/verify",
		strings.NewReader(`{"token":"tok"}`))
	rec := httptest.NewRecorder()
	New(ms, ":0", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusForbidden {
		t.Errorf("verify with missing node status = %d, want %d", rec.Code, http.StatusForbidden)
	}
}

func TestVerifyHandlerConcurrent(t *testing.T) {
	// Spawn 8 goroutines that all try to verify the same token.
	// Exactly one should succeed; the rest get 403 (the mock consumes
	// on first call, subsequent calls see CONSUMED state).
	const (
		mac   = "aa:bb:cc:dd:ee:01"
		token = "concurrent-tok"
		n     = 8
	)
	ms := newMockStore()
	ms.leases[token] = &store.Lease{
		Token:     token,
		NodeMAC:   mac,
		Mode:      store.ModeCapture,
		State:     store.LeasePending,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	ms.nodes[mac] = armedNode(mac, store.StateArmedCapture)

	results := make(chan int, n)
	for i := 0; i < n; i++ {
		go func() {
			req := httptest.NewRequest("POST", "/api/v1/tasks/verify",
				strings.NewReader(`{"token":"concurrent-tok"}`))
			rec := httptest.NewRecorder()
			New(ms, ":0", "").ServeHTTP(rec, req)
			results <- rec.Code
		}()
	}

	succeeded := 0
	for i := 0; i < n; i++ {
		code := <-results
		if code == http.StatusOK {
			succeeded++
		}
	}
	if succeeded != 1 {
		t.Errorf("expected exactly 1 successful verify out of %d, got %d", n, succeeded)
	}
}

// --- CompleteHandler tests ---

func TestCompleteHandler(t *testing.T) {
	const (
		mac    = "aa:bb:cc:dd:ee:ff"
		tokOK  = "consumed-token"
		tokBad = "bad-token"
	)

	tests := []struct {
		name       string
		body       string
		leases     map[string]*store.Lease
		nodes      map[string]*store.Node
		wantStatus int
		wantBody   string
	}{
		{
			name:       "missing token",
			body:       `{"success":true}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusBadRequest,
			wantBody:   "missing token\n",
		},
		{
			name:       "missing success",
			body:       `{"token":"tok"}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusBadRequest,
			wantBody:   "missing success flag\n",
		},
		{
			name:       "malformed JSON",
			body:       `{bad}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusBadRequest,
			wantBody:   "invalid JSON body\n",
		},
		{
			name:       "unknown token",
			body:       `{"token":"nope","success":true}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusBadRequest,
			wantBody:   "sha256_manifest required for success\n",
		},
		{
			name:       "token not consumed",
			body:       `{"token":"pending","success":true}`,
			leases:     map[string]*store.Lease{"pending": activeLease("pending")},
			nodes:      nil,
			wantStatus: http.StatusBadRequest,
			wantBody:   "sha256_manifest required for success\n",
		},
		{
			name:       "unknown token with manifest",
			body:       `{"token":"nope","success":true,"sha256_manifest":"sha256abc"}`,
			leases:     nil,
			nodes:      nil,
			wantStatus: http.StatusForbidden,
			wantBody:   "forbidden\n",
		},
		{
			name:       "token not consumed with manifest",
			body:       `{"token":"pending","success":true,"sha256_manifest":"sha256abc"}`,
			leases:     map[string]*store.Lease{"pending": activeLease("pending")},
			nodes:      nil,
			wantStatus: http.StatusForbidden,
			wantBody:   "forbidden\n",
		},
		{
			name:       "success without manifest",
			body:       `{"token":"consumed-token","success":true}`,
			leases:     map[string]*store.Lease{tokOK: {Token: tokOK, State: store.LeaseConsumed, NodeMAC: mac}},
			nodes:      map[string]*store.Node{mac: armedNode(mac, store.StateStreaming)},
			wantStatus: http.StatusBadRequest,
			wantBody:   "sha256_manifest required for success\n",
		},
		{
			name:       "successful capture complete",
			body:       `{"token":"consumed-token","success":true,"sha256_manifest":"sha256abc"}`,
			leases:     map[string]*store.Lease{tokOK: {Token: tokOK, State: store.LeaseConsumed, NodeMAC: mac, Mode: store.ModeCapture}},
			nodes:      map[string]*store.Node{mac: armedNode(mac, store.StateStreaming)},
			wantStatus: http.StatusOK,
			wantBody:   `{"status":"ok"}` + "\n",
		},
		{
			name:       "failed task",
			body:       `{"token":"consumed-token","success":false}`,
			leases:     map[string]*store.Lease{tokOK: {Token: tokOK, State: store.LeaseConsumed, NodeMAC: mac, Mode: store.ModeCapture}},
			nodes:      map[string]*store.Node{mac: armedNode(mac, store.StateStreaming)},
			wantStatus: http.StatusOK,
			wantBody:   `{"status":"ok"}` + "\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ms := newMockStore()
			for k, v := range tt.leases {
				ms.leases[k] = v
			}
			for k, v := range tt.nodes {
				ms.nodes[k] = v
			}

			req := httptest.NewRequest("POST", "/api/v1/tasks/complete", strings.NewReader(tt.body))
			rec := httptest.NewRecorder()
			New(ms, ":0", "").ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d", rec.Code, tt.wantStatus)
			}
			got := rec.Body.String()
			if got != tt.wantBody {
				t.Errorf("body = %q, want %q", got, tt.wantBody)
			}
		})
	}
}

func TestCompleteHandlerInvalidMethod(t *testing.T) {
	ms := newMockStore()
	req := httptest.NewRequest("GET", "/api/v1/tasks/complete?token=tok", nil)
	rec := httptest.NewRecorder()
	New(ms, ":0", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET /api/v1/tasks/complete status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestCompleteHandlerEmptySuccessTrue(t *testing.T) {
	// success=false with empty sha256_manifest should succeed (manifest only required for success=true).
	ms := newMockStore()
	ms.leases["tok"] = &store.Lease{
		Token:   "tok",
		State:   store.LeaseConsumed,
		NodeMAC: "aa:bb:cc:dd:ee:ff",
		Mode:    store.ModeCapture,
	}
	ms.nodes["aa:bb:cc:dd:ee:ff"] = armedNode("aa:bb:cc:dd:ee:ff", store.StateStreaming)

	req := httptest.NewRequest("POST", "/api/v1/tasks/complete",
		strings.NewReader(`{"token":"tok","success":false}`))
	rec := httptest.NewRecorder()
	New(ms, ":0", "").ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("complete with success=false status = %d, want %d", rec.Code, http.StatusOK)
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
