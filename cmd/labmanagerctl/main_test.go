// Integration tests (US-006): execute the real labmanagerctl binary against
// an ephemeral labmanagerd (in-memory store + httptest listener) and verify
// exit codes and state mutations.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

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
