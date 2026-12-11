// Integration tests (US-006): execute the real labmanagerctl binary against
// an ephemeral labmanagerd (in-memory store + httptest listener) and verify
// exit codes and state mutations.
package main

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/svyourmom/labmanager/internal/delta"
	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/inject"
	"github.com/svyourmom/labmanager/internal/server"
	"github.com/svyourmom/labmanager/internal/store"
)

const testAdminToken = "test-admin-token"

const (
	testLabID = "lab1"
	testMAC   = "aa:bb:cc:dd:ee:01"
)

var ctlBin string

// TestMain builds the CLI binary once for the whole suite; every test shells
// out to it exactly like an operator would.
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "labmanagerctl-it")
	if err != nil {
		fmt.Fprintln(os.Stderr, "tempdir:", err)
		os.Exit(1)
	}
	ctlBin = filepath.Join(dir, "labmanagerctl")
	build := exec.Command("go", "build", "-o", ctlBin, ".")
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		os.RemoveAll(dir)
		fmt.Fprintln(os.Stderr, "build labmanagerctl:", err)
		os.Exit(1)
	}
	code := m.Run()
	os.RemoveAll(dir)
	os.Exit(code)
}

// newTestServer boots an ephemeral labmanagerd and returns its store handle
// plus the base URL. adminToken "" leaves the admin API disabled.
func newTestServer(t *testing.T, adminToken string) (*store.Store, string) {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store open: %v", err)
	}
	srv := server.New(st, nil, "127.0.0.1:0", "")
	srv.EnableAdmin(adminToken)
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		st.Close()
	})
	return st, ts.URL
}

// runCLI executes the built labmanagerctl. When token is "" no --token flag
// is passed at all.
func runCLI(t *testing.T, url, token string, args ...string) (stdout, stderr string, code int) {
	t.Helper()
	full := []string{"--server", url}
	if token != "" {
		full = append(full, "--token", token)
	}
	full = append(full, args...)
	cmd := exec.Command(ctlBin, full...)
	var out, errBuf bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errBuf
	err := cmd.Run()
	code = 0
	if err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			code = ee.ExitCode()
		} else {
			t.Fatalf("run labmanagerctl %v: %v", full, err)
		}
	}
	return out.String(), errBuf.String(), code
}

// seedLabAndNode creates the fixture lab and node directly in the store, so
// individual tests focus on the CLI surface under test.
func seedLabAndNode(t *testing.T, st *store.Store) {
	t.Helper()
	ctx := context.Background()
	if _, err := st.CreateLab(ctx, testLabID, "Test Lab", "fixture"); err != nil {
		t.Fatalf("seed lab: %v", err)
	}
	if _, err := st.RegisterNode(ctx, testLabID, testMAC, "node1", "WORLD-WIDE-SERIAL1", ""); err != nil {
		t.Fatalf("seed node: %v", err)
	}
}

func TestLabCreateAndStatus(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)

	// JSON output: lab create.
	out, _, code := runCLI(t, url, testAdminToken,
		"--json", "lab", "create", "lab2", "--name", "Lab Two", "--description", "second lab")
	if code != 0 {
		t.Fatalf("lab create: exit %d, want 0", code)
	}
	var parsed struct {
		Lab labJSON `json:"lab"`
	}
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("lab create --json: %v\noutput: %s", err, out)
	}
	if parsed.Lab.ID != "lab2" || parsed.Lab.Name != "Lab Two" {
		t.Fatalf("lab create --json: unexpected lab: %+v", parsed.Lab)
	}
	// State mutation landed in the store.
	if lab, err := st.GetLab(context.Background(), "lab2"); err != nil || lab.Name != "Lab Two" {
		t.Fatalf("store: lab2 not created: %v", err)
	}

	// Text output: status lists the created lab and the empty node table.
	out, _, code = runCLI(t, url, testAdminToken, "status")
	if code != 0 {
		t.Fatalf("status: exit %d, want 0\n%s", code, out)
	}
	for _, want := range []string{"LABS", "NODES", "lab2", "Lab Two", "(none)"} {
		if !strings.Contains(out, want) {
			t.Errorf("status output missing %q:\n%s", want, out)
		}
	}
}

func TestLabCreateValidation(t *testing.T) {
	_, url := newTestServer(t, testAdminToken)

	// Missing --name is rejected client-side (no server round trip).
	_, errOut, code := runCLI(t, url, testAdminToken, "lab", "create", "lab9")
	if code == 0 || !strings.Contains(errOut, "--name") {
		t.Fatalf("lab create without --name: exit %d, stderr %q", code, errOut)
	}

	// Duplicate id is rejected by the server.
	if _, _, code = runCLI(t, url, testAdminToken, "lab", "create", "dup", "--name", "D"); code != 0 {
		t.Fatalf("first lab create failed: exit %d", code)
	}
	_, errOut, code = runCLI(t, url, testAdminToken, "lab", "create", "dup", "--name", "D")
	if code == 0 {
		t.Fatal("duplicate lab create: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "UNIQUE") {
		t.Errorf("duplicate lab create: stderr missing UNIQUE error: %q", errOut)
	}
}

func TestNodeRegister(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)
	seedLabAndNode(t, st)

	// Happy path via CLI against a second lab.
	out, _, code := runCLI(t, url, testAdminToken, "lab", "create", "lab2", "--name", "Lab Two")
	if code != 0 {
		t.Fatalf("lab create: exit %d\n%s", code, out)
	}
	out, _, code = runCLI(t, url, testAdminToken, "node", "register", "11:22:33:44:55:66",
		"--lab", "lab2", "--hostname", "node2", "--target-dev-id", "SERIAL2", "--wol-mac", "11:22:33:44:55:67")
	if code != 0 {
		t.Fatalf("node register: exit %d\n%s", code, out)
	}
	n, err := st.GetNode(context.Background(), "11:22:33:44:55:66")
	if err != nil {
		t.Fatalf("store: node not registered: %v", err)
	}
	if n.State != store.StateIdle || n.WOLMAC != "11:22:33:44:55:67" || n.TargetDevID != "SERIAL2" {
		t.Fatalf("store: unexpected node: %+v", n)
	}

	// Invalid MAC is rejected (store-level normalization).
	_, errOut, code := runCLI(t, url, testAdminToken, "node", "register", "not-a-mac",
		"--lab", "lab2", "--hostname", "x", "--target-dev-id", "y")
	if code == 0 || !strings.Contains(errOut, "mac") {
		t.Fatalf("node register bad mac: exit %d, stderr %q", code, errOut)
	}

	// Duplicate registration is rejected.
	_, errOut, code = runCLI(t, url, testAdminToken, "node", "register", testMAC,
		"--lab", "lab2", "--hostname", "x", "--target-dev-id", "y")
	if code == 0 {
		t.Fatal("duplicate node register: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "constraint") {
		t.Errorf("duplicate node register: stderr missing constraint error: %q", errOut)
	}
}

func TestCaptureArmsNode(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)
	seedLabAndNode(t, st)
	ctx := context.Background()

	out, _, code := runCLI(t, url, testAdminToken, "capture", testMAC)
	if code != 0 {
		t.Fatalf("capture: exit %d\n%s", code, out)
	}
	if !strings.Contains(out, "Lease armed") {
		t.Errorf("capture output missing lease banner:\n%s", out)
	}
	// State mutations: node ARMED_CAPTURE + one PENDING CAPTURE lease.
	n, err := st.GetNode(ctx, testMAC)
	if err != nil || n.State != store.StateArmedCapture {
		t.Fatalf("store: node state = %v, %v; want ARMED_CAPTURE", n, err)
	}
	l, err := st.LatestPendingLease(ctx, testMAC)
	if err != nil {
		t.Fatalf("store: no pending lease: %v", err)
	}
	if l.Mode != store.ModeCapture || l.State != store.LeasePending || l.RevisionID != "" {
		t.Fatalf("store: unexpected lease: %+v", l)
	}

	// status <mac> reflects the armed state and shows the pending lease.
	out, _, code = runCLI(t, url, testAdminToken, "status", testMAC)
	if code != 0 {
		t.Fatalf("status mac: exit %d\n%s", code, out)
	}
	for _, want := range []string{"ARMED_CAPTURE", "PENDING LEASE", l.Token, "CAPTURE"} {
		if !strings.Contains(out, want) {
			t.Errorf("status mac output missing %q:\n%s", want, out)
		}
	}

	// capture rejects --revision.
	_, errOut, code := runCLI(t, url, testAdminToken, "capture", testMAC, "--revision", "abc")
	if code == 0 || !strings.Contains(errOut, "revision") {
		t.Fatalf("capture --revision: exit %d, stderr %q", code, errOut)
	}
}

func TestDeployArmsNode(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)
	seedLabAndNode(t, st)
	ctx := context.Background()
	rev, err := st.CreateRevision(ctx, testLabID, testMAC, "sha256:deadbeef")
	if err != nil {
		t.Fatalf("seed revision: %v", err)
	}

	out, _, code := runCLI(t, url, testAdminToken, "deploy", testMAC, "--revision", rev.ID)
	if code != 0 {
		t.Fatalf("deploy: exit %d\n%s", code, out)
	}
	n, err := st.GetNode(ctx, testMAC)
	if err != nil || n.State != store.StateArmedDeploy {
		t.Fatalf("store: node state = %v, %v; want ARMED_DEPLOY", n, err)
	}
	l, err := st.LatestPendingLease(ctx, testMAC)
	if err != nil || l.RevisionID != rev.ID || l.Mode != store.ModeDeploy {
		t.Fatalf("store: unexpected lease %v: %v", l, err)
	}

	// Missing --revision is rejected client-side.
	_, errOut, code := runCLI(t, url, testAdminToken, "deploy", testMAC)
	if code == 0 || !strings.Contains(errOut, "--revision") {
		t.Fatalf("deploy without --revision: exit %d, stderr %q", code, errOut)
	}
	// Unknown revision is rejected by the server.
	_, errOut, code = runCLI(t, url, testAdminToken, "deploy", testMAC, "--revision", "no-such-rev")
	if code == 0 || !strings.Contains(errOut, "no-such-rev") {
		t.Fatalf("deploy unknown revision: exit %d, stderr %q", code, errOut)
	}
}

func TestRollback(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)
	seedLabAndNode(t, st)
	ctx := context.Background()
	rev1, err := st.CreateRevision(ctx, testLabID, testMAC, "sha256:one")
	if err != nil {
		t.Fatalf("seed rev1: %v", err)
	}
	rev2, err := st.CreateRevision(ctx, testLabID, testMAC, "sha256:two")
	if err != nil {
		t.Fatalf("seed rev2: %v", err)
	}
	if rev1.Seq != 1 || rev2.Seq != 2 {
		t.Fatalf("seed: unexpected seqs %d, %d", rev1.Seq, rev2.Seq)
	}

	// Default rollback targets the latest revision (seq 2).
	out, _, code := runCLI(t, url, testAdminToken, "--json", "rollback", testMAC)
	if code != 0 {
		t.Fatalf("rollback: exit %d\n%s", code, out)
	}
	var parsed leaseResponse
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("rollback --json: %v\n%s", err, out)
	}
	if parsed.Lease.RevisionID != rev2.ID || parsed.Lease.Mode != store.ModeDeploy {
		t.Fatalf("rollback default: unexpected lease: %+v", parsed.Lease)
	}
	if parsed.NodeState != store.StateArmedDeploy {
		t.Fatalf("rollback default: node state %q, want ARMED_DEPLOY", parsed.NodeState)
	}

	// --to 1 targets the older revision. (Assert on the CLI response, not
	// LatestPendingLease: two leases armed in the same second tie on the
	// store's created_at DESC ordering.)
	out, _, code = runCLI(t, url, testAdminToken, "--json", "rollback", testMAC, "--to", "1")
	if code != 0 {
		t.Fatalf("rollback --to 1: exit %d", code)
	}
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("rollback --to 1 --json: %v\n%s", err, out)
	}
	if parsed.Lease.RevisionID != rev1.ID {
		t.Fatalf("rollback --to 1: lease revision %q, want %q", parsed.Lease.RevisionID, rev1.ID)
	}

	// Unknown seq is rejected client-side.
	_, errOut, code := runCLI(t, url, testAdminToken, "rollback", testMAC, "--to", "9")
	if code == 0 || !strings.Contains(errOut, "seq 9") {
		t.Fatalf("rollback --to 9: exit %d, stderr %q", code, errOut)
	}

	// A node without revisions cannot roll back.
	if _, err := st.RegisterNode(ctx, testLabID, "de:ad:be:ef:00:01", "node2", "SERIAL2", ""); err != nil {
		t.Fatalf("seed node2: %v", err)
	}
	_, errOut, code = runCLI(t, url, testAdminToken, "rollback", "de:ad:be:ef:00:01")
	if code == 0 || !strings.Contains(errOut, "no revisions") {
		t.Fatalf("rollback without revisions: exit %d, stderr %q", code, errOut)
	}
}

func TestAuthFailClosed(t *testing.T) {
	// Admin API disabled on the server (no token configured).
	_, url := newTestServer(t, "")
	_, errOut, code := runCLI(t, url, testAdminToken, "lab", "create", "x", "--name", "X")
	if code == 0 {
		t.Fatal("lab create against disabled admin API: exit 0, want non-zero")
	}
	combined := errOut
	if !strings.Contains(combined, "disabled") {
		t.Errorf("disabled admin API: stderr missing 'disabled': %q", errOut)
	}

	// Wrong token: 401.
	_, url2 := newTestServer(t, testAdminToken)
	_, errOut, code = runCLI(t, url2, "wrong-token", "status")
	if code == 0 {
		t.Fatal("status with wrong token: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "unauthorized") {
		t.Errorf("wrong token: stderr missing 'unauthorized': %q", errOut)
	}

	// Unknown MAC: 404 surfaces as non-zero exit.
	_, errOut, code = runCLI(t, url2, testAdminToken, "status", "ff:ff:ff:ff:ff:ff")
	if code == 0 || !strings.Contains(errOut, "ff:ff:ff:ff:ff:ff") {
		t.Fatalf("status unknown mac: exit %d, stderr %q", code, errOut)
	}
}

func TestStatusJSON(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)
	seedLabAndNode(t, st)

	out, _, code := runCLI(t, url, testAdminToken, "--json", "status")
	if code != 0 {
		t.Fatalf("status --json: exit %d\n%s", code, out)
	}
	var parsed struct {
		Labs  []labJSON  `json:"labs"`
		Nodes []nodeJSON `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("status --json: %v\n%s", err, out)
	}
	if len(parsed.Labs) != 1 || parsed.Labs[0].ID != testLabID {
		t.Fatalf("status --json: unexpected labs: %+v", parsed.Labs)
	}
	if len(parsed.Nodes) != 1 || parsed.Nodes[0].MAC != testMAC {
		t.Fatalf("status --json: unexpected nodes: %+v", parsed.Nodes)
	}
}

// ---------------------------------------------------------------- US-007 switch

// TestSwitchCommand drives the full lab-switch flow through the CLI: a
// two-node lab where one node carries an incomplete revision (must be
// skipped in favor of the latest valid one) and a stale CAPTURE lease (must
// be expired), plus a second node with a dedicated WoL MAC.
func TestSwitchCommand(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)
	ctx := context.Background()
	seedLabAndNode(t, st) // lab1 + node aa:bb:cc:dd:ee:01

	const mac2 = "aa:bb:cc:dd:ee:03"
	if _, err := st.RegisterNode(ctx, testLabID, mac2, "node2", "SERIAL2", "aa:bb:cc:dd:ee:99"); err != nil {
		t.Fatalf("seed node2: %v", err)
	}
	// Node 1: an incomplete revision followed by a valid one.
	if _, err := st.CreateRevision(ctx, testLabID, testMAC, ""); err != nil {
		t.Fatalf("seed incomplete rev: %v", err)
	}
	rev1Valid, err := st.CreateRevision(ctx, testLabID, testMAC, "sha256:one")
	if err != nil {
		t.Fatalf("seed valid rev: %v", err)
	}
	rev2Valid, err := st.CreateRevision(ctx, testLabID, mac2, "sha256:two")
	if err != nil {
		t.Fatalf("seed node2 rev: %v", err)
	}
	// A stale CAPTURE lease on node 1 that the switch must expire.
	stale, err := st.CreateLease(ctx, testMAC, testLabID, store.ModeCapture, "", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("seed stale lease: %v", err)
	}
	if err := st.UpdateNodeState(ctx, testMAC, store.StateArmedCapture); err != nil {
		t.Fatalf("pre-arm node1: %v", err)
	}

	// JSON run.
	out, _, code := runCLI(t, url, testAdminToken, "--json", "switch", testLabID)
	if code != 0 {
		t.Fatalf("switch: exit %d\n%s", code, out)
	}
	var parsed switchResponse
	if err := json.Unmarshal([]byte(out), &parsed); err != nil {
		t.Fatalf("switch --json: %v\n%s", err, out)
	}
	if parsed.LabID != testLabID || parsed.Wake || len(parsed.Nodes) != 2 {
		t.Fatalf("switch response: %+v", parsed)
	}
	if parsed.ExpiredLeases != 1 {
		t.Errorf("ExpiredLeases = %d, want 1", parsed.ExpiredLeases)
	}
	byMAC := map[string]switchNodeJSON{}
	for _, n := range parsed.Nodes {
		byMAC[n.MAC] = n
	}
	if n := byMAC[testMAC]; n.State != store.StateArmedDeploy || n.RevisionID != rev1Valid.ID || n.LeaseToken == "" {
		t.Errorf("node1 switch entry: %+v (want ARMED_DEPLOY at %s)", n, rev1Valid.ID)
	}
	if n := byMAC[mac2]; n.State != store.StateArmedDeploy || n.RevisionID != rev2Valid.ID {
		t.Errorf("node2 switch entry: %+v (want ARMED_DEPLOY at %s)", n, rev2Valid.ID)
	}

	// Store state agrees: both nodes ARMED_DEPLOY with fresh PENDING DEPLOY
	// leases; the stale CAPTURE lease is EXPIRED.
	for mac, wantRev := range map[string]string{testMAC: rev1Valid.ID, mac2: rev2Valid.ID} {
		n, err := st.GetNode(ctx, mac)
		if err != nil || n.State != store.StateArmedDeploy {
			t.Fatalf("store: node %s = %v, %v; want ARMED_DEPLOY", mac, n, err)
		}
		l, err := st.LatestPendingLease(ctx, mac)
		if err != nil || l.Mode != store.ModeDeploy || l.RevisionID != wantRev || l.State != store.LeasePending {
			t.Fatalf("store: node %s lease = %v, %v; want PENDING DEPLOY at %s", mac, l, err, wantRev)
		}
	}
	if l, err := st.GetLease(ctx, stale.Token); err != nil || l.State != store.LeaseExpired {
		t.Fatalf("store: stale lease = %v, %v; want EXPIRED", l, err)
	}

	// Text run: operator-facing summary (arms a second round; the previous
	// DEPLOY leases are the ones expired this time).
	out, _, code = runCLI(t, url, testAdminToken, "switch", testLabID)
	if code != 0 {
		t.Fatalf("switch text: exit %d\n%s", code, out)
	}
	for _, want := range []string{"Lab " + testLabID + " switched", testMAC, mac2, "ARMED_DEPLOY"} {
		if !strings.Contains(out, want) {
			t.Errorf("switch text output missing %q:\n%s", want, out)
		}
	}
}

// TestSwitchWakeWithoutSender covers the fail-closed wake path: the test
// server has no WoL sender, so --wake must be refused BEFORE any mutation.
func TestSwitchWakeWithoutSender(t *testing.T) {
	st, url := newTestServer(t, testAdminToken)
	ctx := context.Background()
	seedLabAndNode(t, st)
	if _, err := st.CreateRevision(ctx, testLabID, testMAC, "sha256:one"); err != nil {
		t.Fatalf("seed rev: %v", err)
	}

	_, errOut, code := runCLI(t, url, testAdminToken, "switch", testLabID, "--wake")
	if code == 0 {
		t.Fatal("switch --wake without sender: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "wake") {
		t.Errorf("switch --wake: stderr missing 'wake': %q", errOut)
	}
	// Nothing mutated: the node is still IDLE with no leases.
	n, err := st.GetNode(ctx, testMAC)
	if err != nil || n.State != store.StateIdle {
		t.Fatalf("store: node state = %v, %v; want IDLE (switch refused)", n, err)
	}
	if _, err := st.LatestPendingLease(ctx, testMAC); err == nil {
		t.Error("store: lease armed despite refused switch")
	}
}

func TestSwitchUnknownLab(t *testing.T) {
	_, url := newTestServer(t, testAdminToken)
	_, errOut, code := runCLI(t, url, testAdminToken, "switch", "no-such-lab")
	if code == 0 {
		t.Fatal("switch unknown lab: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "no-such-lab") {
		t.Errorf("switch unknown lab: stderr missing lab id: %q", errOut)
	}
}

// --- US-009: labmanagerctl inject ---

// injectStubMounter is a minimal inject.Mounter for the CLI integration
// server: the pipeline's storage layer runs for real while the mount is
// stubbed (real-mount coverage lives in internal/inject's tests).
type injectStubMounter struct{}

func (injectStubMounter) Mount(context.Context, string) (inject.View, error) {
	return injectStubView{}, nil
}

type injectStubView struct{}

func (injectStubView) Stat(string) (fs.FileInfo, error) { return injectStubInfo{}, nil }

func (injectStubView) WriteFile(_ string, r io.Reader, _ fs.FileMode) (int64, error) {
	return io.Copy(io.Discard, r)
}

func (injectStubView) Close() error { return nil }

type injectStubInfo struct{}

func (injectStubInfo) Name() string       { return "stub" }
func (injectStubInfo) Size() int64        { return 0 }
func (injectStubInfo) Mode() fs.FileMode  { return 0o644 }
func (injectStubInfo) ModTime() time.Time { return time.Time{} }
func (injectStubInfo) IsDir() bool        { return false }
func (injectStubInfo) Sys() any           { return nil }

// newInjectServer boots an ephemeral labmanagerd with an imaging store and
// a stubbed injector, returning the store, the imaging store, and the URL.
func newInjectServer(t *testing.T, adminToken string) (*store.Store, *imaging.Store, string) {
	t.Helper()
	st, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store open: %v", err)
	}
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	srv := server.New(st, img, "127.0.0.1:0", "")
	srv.EnableAdmin(adminToken)
	srv.SetInjector(inject.New(img, st, injectStubMounter{}))
	ts := httptest.NewServer(srv)
	t.Cleanup(func() {
		ts.Close()
		st.Close()
	})
	return st, img, ts.URL
}

// seedImageRevision promotes one source revision for the fixture lab/node:
// a zstd-compressed fake whole-disk image, exactly like a capture.
func seedImageRevision(t *testing.T, st *store.Store, img *imaging.Store) {
	t.Helper()
	ctx := context.Background()
	var zbuf bytes.Buffer
	zw, err := zstd.NewWriter(&zbuf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write([]byte("fake-whole-disk-image")); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	sum := sha256.Sum256(zbuf.Bytes())
	tok := "cli-seed-token"
	sp, err := img.StagingPath(tok, inject.ArtifactFile)
	if err != nil {
		t.Fatalf("StagingPath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(sp), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sp, zbuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := img.RecordStream(tok, imaging.FileInfo{
		Name:   inject.ArtifactFile,
		SHA256: hex.EncodeToString(sum[:]),
		Size:   int64(zbuf.Len()),
	}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	rev, err := st.CreateRevision(ctx, testLabID, testMAC, "")
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	prom, err := img.Promote(tok, rev.ID, testLabID, testMAC, rev.Seq)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := st.SetRevisionManifest(ctx, rev.ID, prom.ManifestSHA256); err != nil {
		t.Fatalf("SetRevisionManifest: %v", err)
	}
}

func TestInjectCommand(t *testing.T) {
	st, img, url := newInjectServer(t, testAdminToken)
	ctx := context.Background()
	seedLabAndNode(t, st)
	seedImageRevision(t, st, img)

	payload := filepath.Join(t.TempDir(), "patch.conf")
	if err := os.WriteFile(payload, []byte("patched\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// JSON output: inject seals revision seq 2.
	out, _, code := runCLI(t, url, testAdminToken,
		"--json", "inject", "--lab", testLabID, "--mac", testMAC,
		"--src", payload, "--dest", "/etc/patched.conf")
	if code != 0 {
		t.Fatalf("inject --json: exit %d", code)
	}
	var res inject.Result
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("decode inject output: %v (out %q)", err, out)
	}
	if res.RevisionSeq != 2 {
		t.Errorf("revision_seq = %d, want 2", res.RevisionSeq)
	}
	if res.Dest != "/etc/patched.conf" {
		t.Errorf("dest = %q, want /etc/patched.conf", res.Dest)
	}
	if res.Artifact.Name != inject.ArtifactFile || res.Artifact.SHA256 == "" {
		t.Errorf("artifact = %+v, want a hashed %s", res.Artifact, inject.ArtifactFile)
	}

	// Human output: a second injection seals seq 3 and prints the summary.
	out, _, code = runCLI(t, url, testAdminToken,
		"inject", "--lab", testLabID, "--mac", testMAC,
		"--src", payload, "--dest", "/etc/patched.conf")
	if code != 0 {
		t.Fatalf("inject: exit %d", code)
	}
	if !strings.Contains(out, "revision seq 3") {
		t.Errorf("inject output missing 'revision seq 3': %q", out)
	}

	revisions, err := st.ListRevisions(ctx, testMAC)
	if err != nil {
		t.Fatalf("ListRevisions: %v", err)
	}
	if len(revisions) != 3 {
		t.Errorf("revision count = %d, want 3 (seed + two injects)", len(revisions))
	}
}

func TestInjectMissingFlags(t *testing.T) {
	_, _, url := newInjectServer(t, testAdminToken)
	_, errOut, code := runCLI(t, url, testAdminToken,
		"inject", "--lab", testLabID, "--mac", testMAC)
	if code == 0 {
		t.Fatal("inject without --src/--dest: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "usage") {
		t.Errorf("stderr missing usage: %q", errOut)
	}
}

func TestInjectSrcNotExist(t *testing.T) {
	st, img, url := newInjectServer(t, testAdminToken)
	seedLabAndNode(t, st)
	seedImageRevision(t, st, img)

	_, errOut, code := runCLI(t, url, testAdminToken,
		"inject", "--lab", testLabID, "--mac", testMAC,
		"--src", filepath.Join(t.TempDir(), "no-such-file"), "--dest", "/etc/x")
	if code == 0 {
		t.Fatal("inject with missing --src: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "no-such-file") {
		t.Errorf("stderr missing file name: %q", errOut)
	}
}

func TestInjectNoToken(t *testing.T) {
	st, img, url := newInjectServer(t, testAdminToken)
	seedLabAndNode(t, st)
	seedImageRevision(t, st, img)

	payload := filepath.Join(t.TempDir(), "patch.conf")
	if err := os.WriteFile(payload, []byte("patched\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	_, errOut, code := runCLI(t, url, "",
		"inject", "--lab", testLabID, "--mac", testMAC,
		"--src", payload, "--dest", "/etc/patched.conf")
	if code == 0 {
		t.Fatal("inject without token: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "LABMANAGER_ADMIN_TOKEN") {
		t.Errorf("stderr missing token hint: %q", errOut)
	}
}

// --- US-010 CLI tests: delta-patch / delta-rebuild against an ephemeral server.

// requireZstdCLI skips the test when the zstd CLI (a hard dependency of
// differential sync) is not available.
func requireZstdCLI(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skipf("zstd CLI not available: %v", err)
	}
}

// sha256Hex returns the hex-encoded SHA-256 of b.
func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// seedChunkedRevision promotes one revision of the fixture node whose
// artifact carries a 4 MiB chunk map, exactly like a capture through the
// US-010 pipeline.
func seedChunkedRevision(t *testing.T, st *store.Store, img *imaging.Store, raw []byte, tok string) {
	t.Helper()
	var zbuf bytes.Buffer
	zw, err := zstd.NewWriter(&zbuf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	sum := sha256.Sum256(zbuf.Bytes())
	sp, err := img.StagingPath(tok, inject.ArtifactFile)
	if err != nil {
		t.Fatalf("StagingPath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(sp), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sp, zbuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	acc := delta.NewAccumulator()
	acc.Write(raw)
	rawSize, chunks := acc.Result()
	if err := delta.WriteSidecar(filepath.Dir(sp), rawSize, chunks); err != nil {
		t.Fatalf("WriteSidecar: %v", err)
	}
	if err := img.RecordStream(tok, imaging.FileInfo{
		Name:   inject.ArtifactFile,
		SHA256: hex.EncodeToString(sum[:]),
		Size:   int64(zbuf.Len()),
	}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	rev, err := st.CreateRevision(context.Background(), testLabID, testMAC, "")
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	prom, err := img.Promote(tok, rev.ID, testLabID, testMAC, rev.Seq)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := st.SetRevisionManifest(context.Background(), rev.ID, prom.ManifestSHA256); err != nil {
		t.Fatalf("SetRevisionManifest: %v", err)
	}
}

// deltaCLIImages returns two whole-disk images (4 MiB + 128 KiB each);
// target differs from base in a 128 KiB region straddling the chunk
// boundary, so exactly both chunks report as changed.
func deltaCLIImages(t *testing.T) (base, target []byte) {
	t.Helper()
	const size = (4 << 20) + (128 << 10)
	base = make([]byte, size)
	if _, err := cryptorand.Read(base); err != nil {
		t.Fatal(err)
	}
	target = make([]byte, size)
	copy(target, base)
	const span = 64 << 10
	start := (4 << 20) - span
	if _, err := cryptorand.Read(target[start : start+2*span]); err != nil {
		t.Fatal(err)
	}
	return base, target
}

// deltaPatchMeta mirrors the JSON metadata delta-patch prints with --json.
type deltaPatchMeta struct {
	PatchPath       string `json:"patch_path"`
	PatchSHA256     string `json:"patch_sha256"`
	PatchSize       int64  `json:"patch_size"`
	BaseSeq         int    `json:"base_seq"`
	TargetSeq       int    `json:"target_seq"`
	ChangedChunks   int    `json:"changed_chunks"`
	TotalChunks     int    `json:"total_chunks"`
	ChangedBytes    int64  `json:"changed_bytes"`
	TargetRawSHA256 string `json:"target_raw_sha256"`
	TargetRawSize   int64  `json:"target_raw_size"`
}

func TestDeltaPatchCommand(t *testing.T) {
	requireZstdCLI(t)
	st, img, url := newInjectServer(t, testAdminToken)
	seedLabAndNode(t, st)
	base, target := deltaCLIImages(t)
	seedChunkedRevision(t, st, img, base, "cli-delta-patch-base")
	seedChunkedRevision(t, st, img, target, "cli-delta-patch-target")

	patchPath := filepath.Join(t.TempDir(), "delta.patch")

	// JSON output: patch metadata consistent with the written file.
	out, _, code := runCLI(t, url, testAdminToken, "--json", "delta-patch",
		"--lab", testLabID, "--mac", testMAC, "--base", "1", "--target", "2", "--out", patchPath)
	if code != 0 {
		t.Fatalf("delta-patch --json: exit %d\n%s", code, out)
	}
	var meta deltaPatchMeta
	if err := json.Unmarshal([]byte(out), &meta); err != nil {
		t.Fatalf("decode delta-patch output: %v\noutput: %s", err, out)
	}
	patch, err := os.ReadFile(patchPath)
	if err != nil {
		t.Fatalf("read patch file: %v", err)
	}
	if meta.PatchSHA256 != sha256Hex(patch) {
		t.Errorf("patch_sha256 = %q, want sha256 of the written file %q", meta.PatchSHA256, sha256Hex(patch))
	}
	if meta.PatchSize != int64(len(patch)) {
		t.Errorf("patch_size = %d, want %d", meta.PatchSize, len(patch))
	}
	if meta.BaseSeq != 1 || meta.TargetSeq != 2 {
		t.Errorf("seqs = %d -> %d, want 1 -> 2", meta.BaseSeq, meta.TargetSeq)
	}
	if meta.TargetRawSHA256 != sha256Hex(target) {
		t.Errorf("target_raw_sha256 = %q, want %q", meta.TargetRawSHA256, sha256Hex(target))
	}
	if meta.TargetRawSize != int64(len(target)) {
		t.Errorf("target_raw_size = %d, want %d", meta.TargetRawSize, len(target))
	}
	if meta.ChangedChunks != 2 || meta.TotalChunks != 2 {
		t.Errorf("changed/total chunks = %d/%d, want 2/2", meta.ChangedChunks, meta.TotalChunks)
	}

	// Human output: the summary plus the ready-to-run rebuild command.
	out, _, code = runCLI(t, url, testAdminToken, "delta-patch",
		"--lab", testLabID, "--mac", testMAC, "--base", "1", "--target", "2", "--out", patchPath)
	if code != 0 {
		t.Fatalf("delta-patch: exit %d\n%s", code, out)
	}
	for _, want := range []string{"Patch written to", "seq 1 -> seq 2", "delta-rebuild", sha256Hex(target)} {
		if !strings.Contains(out, want) {
			t.Errorf("delta-patch output missing %q:\n%s", want, out)
		}
	}
}

func TestDeltaRebuildCommand(t *testing.T) {
	requireZstdCLI(t)
	st, img, url := newInjectServer(t, testAdminToken)
	seedLabAndNode(t, st)
	base, target := deltaCLIImages(t)
	seedChunkedRevision(t, st, img, base, "cli-delta-rb-base")
	seedChunkedRevision(t, st, img, target, "cli-delta-rb-target")

	patchPath := filepath.Join(t.TempDir(), "delta.patch")
	out, _, code := runCLI(t, url, testAdminToken, "--json", "delta-patch",
		"--lab", testLabID, "--mac", testMAC, "--base", "1", "--target", "2", "--out", patchPath)
	if code != 0 {
		t.Fatalf("delta-patch: exit %d\n%s", code, out)
	}
	var meta deltaPatchMeta
	if err := json.Unmarshal([]byte(out), &meta); err != nil {
		t.Fatalf("decode delta-patch output: %v\noutput: %s", err, out)
	}

	// JSON output: the rebuild seals revision seq 3.
	out, _, code = runCLI(t, url, testAdminToken, "--json", "delta-rebuild",
		"--lab", testLabID, "--mac", testMAC, "--base", "1",
		"--patch", patchPath, "--expected-sha", meta.TargetRawSHA256)
	if code != 0 {
		t.Fatalf("delta-rebuild --json: exit %d\n%s", code, out)
	}
	var res deltaRebuildResponse
	if err := json.Unmarshal([]byte(out), &res); err != nil {
		t.Fatalf("decode delta-rebuild output: %v\noutput: %s", err, out)
	}
	if res.RevisionSeq != 3 || res.BaseSeq != 1 {
		t.Errorf("seqs = base %d -> new %d, want base 1 -> new 3", res.BaseSeq, res.RevisionSeq)
	}
	if res.RawSHA256 != sha256Hex(target) || res.RawSize != int64(len(target)) {
		t.Errorf("raw = %d bytes sha %q, want %d bytes sha %q",
			res.RawSize, res.RawSHA256, len(target), sha256Hex(target))
	}

	// Human output: a second rebuild seals seq 4 and prints the summary.
	out, _, code = runCLI(t, url, testAdminToken, "delta-rebuild",
		"--lab", testLabID, "--mac", testMAC, "--base", "1",
		"--patch", patchPath, "--expected-sha", meta.TargetRawSHA256)
	if code != 0 {
		t.Fatalf("delta-rebuild: exit %d\n%s", code, out)
	}
	if !strings.Contains(out, "Rebuilt as revision seq 4") {
		t.Errorf("delta-rebuild output missing 'Rebuilt as revision seq 4': %q", out)
	}

	// The sealed revision is on disk with a fresh chunk map and an
	// artifact that decompresses to the target image.
	revs, err := st.ListRevisions(context.Background(), testMAC)
	if err != nil {
		t.Fatalf("ListRevisions: %v", err)
	}
	if len(revs) != 4 {
		t.Fatalf("revision count = %d, want 4 (two seeds + two rebuilds)", len(revs))
	}
	revDir, err := img.RevisionDir(testLabID, testMAC, 4)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	manifest, err := imaging.ReadManifest(revDir)
	if err != nil {
		t.Fatalf("ReadManifest: %v", err)
	}
	if manifest.ChunkSize != delta.ChunkSize || len(manifest.Chunks) != 2 || manifest.RawSize != int64(len(target)) {
		t.Errorf("manifest chunk map = size %d, %d chunks, raw %d; want %d, 2, %d",
			manifest.ChunkSize, len(manifest.Chunks), manifest.RawSize, delta.ChunkSize, len(target))
	}
	f, err := os.Open(filepath.Join(revDir, manifest.Files[0].Name))
	if err != nil {
		t.Fatalf("open artifact: %v", err)
	}
	defer f.Close()
	zr, err := zstd.NewReader(f)
	if err != nil {
		t.Fatalf("zstd reader: %v", err)
	}
	defer zr.Close()
	got, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("decompress artifact: %v", err)
	}
	if sha256Hex(got) != sha256Hex(target) {
		t.Fatal("rebuilt artifact does not decompress to the target image")
	}
}

func TestDeltaRebuildWrongExpectedSHA(t *testing.T) {
	requireZstdCLI(t)
	st, img, url := newInjectServer(t, testAdminToken)
	seedLabAndNode(t, st)
	base, target := deltaCLIImages(t)
	seedChunkedRevision(t, st, img, base, "cli-delta-wrong-base")
	seedChunkedRevision(t, st, img, target, "cli-delta-wrong-target")

	patchPath := filepath.Join(t.TempDir(), "delta.patch")
	out, _, code := runCLI(t, url, testAdminToken, "delta-patch",
		"--lab", testLabID, "--mac", testMAC, "--base", "1", "--target", "2", "--out", patchPath)
	if code != 0 {
		t.Fatalf("delta-patch: exit %d\n%s", code, out)
	}

	// A wrong expected digest must fail closed: no revision row.
	_, errOut, code := runCLI(t, url, testAdminToken, "delta-rebuild",
		"--lab", testLabID, "--mac", testMAC, "--base", "1",
		"--patch", patchPath, "--expected-sha", sha256Hex([]byte("not the target")))
	if code == 0 {
		t.Fatal("delta-rebuild with wrong --expected-sha: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "expected_sha256") {
		t.Errorf("stderr missing digest-mismatch error: %q", errOut)
	}
	revs, err := st.ListRevisions(context.Background(), testMAC)
	if err != nil {
		t.Fatalf("ListRevisions: %v", err)
	}
	if len(revs) != 2 {
		t.Errorf("revision count = %d, want 2 (failed rebuild must leave no row)", len(revs))
	}
}

func TestDeltaPatchIdenticalRejected(t *testing.T) {
	// No zstd CLI needed: the server short-circuits identical revisions
	// before any patching.
	st, img, url := newInjectServer(t, testAdminToken)
	seedLabAndNode(t, st)
	raw := []byte("same-same-same-whole-disk")
	seedChunkedRevision(t, st, img, raw, "cli-delta-id-a")
	seedChunkedRevision(t, st, img, raw, "cli-delta-id-b")

	_, errOut, code := runCLI(t, url, testAdminToken, "delta-patch",
		"--lab", testLabID, "--mac", testMAC, "--base", "1", "--target", "2",
		"--out", filepath.Join(t.TempDir(), "delta.patch"))
	if code == 0 {
		t.Fatal("delta-patch on identical revisions: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "byte-identical") {
		t.Errorf("stderr missing identical-revisions error: %q", errOut)
	}
}

func TestDeltaPatchMissingFlags(t *testing.T) {
	_, _, url := newInjectServer(t, testAdminToken)
	_, errOut, code := runCLI(t, url, testAdminToken,
		"delta-patch", "--lab", testLabID, "--mac", testMAC, "--base", "1", "--target", "2")
	if code == 0 {
		t.Fatal("delta-patch without --out: exit 0, want non-zero")
	}
	if !strings.Contains(errOut, "usage") {
		t.Errorf("stderr missing usage: %q", errOut)
	}
}
