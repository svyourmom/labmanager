package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestLabCRUD(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)

	lab, err := s.CreateLab(ctx, "k8s-staging", "Kubernetes staging lab", "3 nodes")
	if err != nil {
		t.Fatalf("CreateLab: %v", err)
	}
	if lab.Name != "Kubernetes staging lab" || lab.Description != "3 nodes" {
		t.Errorf("CreateLab returned %+v", lab)
	}
	if lab.CreatedAt.IsZero() {
		t.Error("CreatedAt is zero")
	}

	got, err := s.GetLab(ctx, "k8s-staging")
	if err != nil {
		t.Fatalf("GetLab: %v", err)
	}
	if got.ID != lab.ID {
		t.Errorf("GetLab id = %q, want %q", got.ID, lab.ID)
	}

	if _, err := s.GetLab(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetLab(missing) err = %v, want ErrNotFound", err)
	}

	// Duplicate id rejected.
	if _, err := s.CreateLab(ctx, "k8s-staging", "dup", ""); err == nil {
		t.Error("duplicate lab id accepted, want error")
	}

	if _, err := s.CreateLab(ctx, "win-lab", "Windows lab", ""); err != nil {
		t.Fatal(err)
	}
	labs, err := s.ListLabs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(labs) != 2 {
		t.Errorf("ListLabs = %d, want 2", len(labs))
	}

	if err := s.DeleteLab(ctx, "win-lab"); err != nil {
		t.Fatalf("DeleteLab: %v", err)
	}
	if err := s.DeleteLab(ctx, "win-lab"); !errors.Is(err, ErrNotFound) {
		t.Errorf("second DeleteLab err = %v, want ErrNotFound", err)
	}
}

func TestNodeRegisterAndGet(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")

	// Every accepted MAC spelling must land in canonical form.
	for _, in := range []string{"AA:BB:CC:00:11:22", "aa-bb-cc-00-11-33", "aabb.cc00.1144", "AA-BB-CC-00-11-23", "aabbcc001124"} {
		n, err := s.RegisterNode(ctx, "lab1", in, "h", "dev-"+in[:4], "")
		if err != nil {
			t.Fatalf("RegisterNode(%q): %v", in, err)
		}
		if !strings.Contains(n.MAC, ":") {
			t.Errorf("RegisterNode(%q) stored non-canonical MAC %q", in, n.MAC)
		}
		if n.State != StateIdle {
			t.Errorf("new node state = %q, want IDLE", n.State)
		}
	}

	n := mustNode(t, s, "lab1", "de:ad:be:ef:00:01")
	if n.LabID != "lab1" || n.Hostname != "host-de" || n.TargetDevID != "serial-de" {
		t.Errorf("RegisterNode returned %+v", n)
	}

	got, err := s.GetNode(ctx, "DE-AD-BE-EF-00-01")
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if got.MAC != "de:ad:be:ef:00:01" {
		t.Errorf("GetNode MAC = %q", got.MAC)
	}

	if _, err := s.GetNode(ctx, "not-a-mac"); err == nil {
		t.Error("GetNode with malformed MAC accepted, want error")
	}
	if _, err := s.RegisterNode(ctx, "lab1", "zz:zz:zz:zz:zz:zz", "h", "d", ""); err == nil {
		t.Error("RegisterNode with invalid MAC accepted, want error")
	}
	if _, err := s.RegisterNode(ctx, "lab1", "de:ad:be:ef:00:02", "h", "d", "also-bad"); err == nil {
		t.Error("RegisterNode with invalid WoL MAC accepted, want error")
	}

	// WoL MAC normalization round-trips.
	wol, err := s.RegisterNode(ctx, "lab1", "de:ad:be:ef:00:03", "h", "d", "AA BB CC 00 99 99")
	if err != nil {
		t.Fatal(err)
	}
	if wol.WOLMAC != "aa:bb:cc:00:99:99" {
		t.Errorf("WOLMAC = %q, want aa:bb:cc:00:99:99", wol.WOLMAC)
	}

	nodes, err := s.ListNodes(ctx, "lab1")
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 7 {
		t.Errorf("ListNodes(lab1) = %d, want 7", len(nodes))
	}
	all, err := s.ListNodes(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 7 {
		t.Errorf("ListNodes(all) = %d, want 7", len(all))
	}
}

func TestNodeStateTransitions(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:01")

	for _, st := range []string{StateArmedCapture, StateStreaming, StateIdle, StateErrorHalt} {
		if err := s.UpdateNodeState(ctx, "DE:AD:BE:EF:00:01", st); err != nil {
			t.Fatalf("UpdateNodeState(%s): %v", st, err)
		}
		n, err := s.GetNode(ctx, "de:ad:be:ef:00:01")
		if err != nil {
			t.Fatal(err)
		}
		if n.State != st {
			t.Errorf("state = %q, want %q", n.State, st)
		}
	}

	if err := s.UpdateNodeState(ctx, "de:ad:be:ef:00:01", "BOGUS"); err == nil {
		t.Error("UpdateNodeState(BOGUS) accepted, want error")
	}
	if err := s.UpdateNodeState(ctx, "de:ad:be:ef:99:99", StateIdle); !errors.Is(err, ErrNotFound) {
		t.Errorf("UpdateNodeState unknown node err = %v, want ErrNotFound", err)
	}
}

func TestForeignKeyEnforcement(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)

	// Node referencing a nonexistent lab must fail.
	if _, err := s.RegisterNode(ctx, "ghost-lab", "de:ad:be:ef:00:01", "h", "d", ""); err == nil {
		t.Error("node with nonexistent lab accepted, want FK error")
	}

	mustLab(t, s, "lab1")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:01")

	// Lab with nodes cannot be deleted (ON DELETE RESTRICT).
	if err := s.DeleteLab(ctx, "lab1"); err == nil {
		t.Error("DeleteLab with attached nodes succeeded, want FK error")
	}

	// Revision referencing nonexistent node fails.
	if _, err := s.CreateRevision(ctx, "lab1", "de:ad:be:ef:99:99", "sha256:abc"); err == nil {
		t.Error("revision with nonexistent node accepted, want FK error")
	}

	// Lease referencing nonexistent lab fails.
	if _, err := s.CreateLease(ctx, "de:ad:be:ef:00:01", "ghost-lab", ModeCapture, "", time.Now().Add(time.Hour)); err == nil {
		t.Error("lease with nonexistent lab accepted, want FK error")
	}

	// Deleting a node cascades its revisions and leases.
	rev, err := s.CreateRevision(ctx, "lab1", "de:ad:be:ef:00:01", "sha256:abc")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateLease(ctx, "de:ad:be:ef:00:01", "lab1", ModeDeploy, rev.ID, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().ExecContext(ctx, `DELETE FROM nodes WHERE mac = ?`, "de:ad:be:ef:00:01"); err != nil {
		t.Fatal(err)
	}
	var count int
	s.DB().QueryRow("SELECT COUNT(*) FROM revisions").Scan(&count)
	if count != 0 {
		t.Errorf("revisions after node delete = %d, want 0 (cascade)", count)
	}
	s.DB().QueryRow("SELECT COUNT(*) FROM leases").Scan(&count)
	if count != 0 {
		t.Errorf("leases after node delete = %d, want 0 (cascade)", count)
	}
}

func TestSchemaCheckConstraints(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")

	// The nodes CHECK constraint rejects uppercase/short-form MACs even
	// when inserted as raw SQL (defense in depth beyond NormalizeMAC).
	_, err := s.DB().ExecContext(ctx,
		`INSERT INTO nodes (mac, lab_id, hostname, target_dev_id) VALUES ('DE:AD:BE:EF:00:01', 'lab1', 'h', 'd')`)
	if err == nil {
		t.Error("uppercase MAC inserted via raw SQL, want CHECK constraint error")
	}
	_, err = s.DB().ExecContext(ctx,
		`INSERT INTO nodes (mac, lab_id, hostname, target_dev_id) VALUES ('de:ad:be:ef:00:1', 'lab1', 'h', 'd')`)
	if err == nil {
		t.Error("short MAC inserted via raw SQL, want CHECK constraint error")
	}
	_, err = s.DB().ExecContext(ctx,
		`INSERT INTO nodes (mac, lab_id, hostname, target_dev_id, state) VALUES ('de:ad:be:ef:00:02', 'lab1', 'h', 'd', 'BOGUS')`)
	if err == nil {
		t.Error("bogus node state inserted, want CHECK constraint error")
	}
	if _, err := s.RegisterNode(ctx, "lab1", "de:ad:be:ef:00:02", "h", "d", ""); err != nil {
		t.Fatal(err)
	}
	_, err = s.DB().ExecContext(ctx,
		`INSERT INTO leases (token, node_mac, lab_id, mode, expires_at) VALUES ('t1', 'de:ad:be:ef:00:02', 'lab1', 'BOGUS', '2030-01-01 00:00:00')`)
	if err == nil {
		t.Error("bogus lease mode inserted, want CHECK constraint error")
	}
}

func TestRevisionSequence(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:01")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:02")

	// Seq is per-node and monotonic.
	var last *Revision
	for i := 1; i <= 3; i++ {
		r, err := s.CreateRevision(ctx, "lab1", "de:ad:be:ef:00:01", "sha256:x")
		if err != nil {
			t.Fatalf("CreateRevision #%d: %v", i, err)
		}
		if r.Seq != i {
			t.Errorf("revision %d seq = %d, want %d", i, r.Seq, i)
		}
		if r.ID == "" || len(r.ID) != 36 {
			t.Errorf("revision id %q is not a UUID", r.ID)
		}
		last = r
	}
	// Independent node has its own sequence.
	other, err := s.CreateRevision(ctx, "lab1", "de:ad:be:ef:00:02", "sha256:y")
	if err != nil {
		t.Fatal(err)
	}
	if other.Seq != 1 {
		t.Errorf("other node seq = %d, want 1", other.Seq)
	}

	latest, err := s.LatestRevision(ctx, "de:ad:be:ef:00:01")
	if err != nil {
		t.Fatal(err)
	}
	if latest.ID != last.ID {
		t.Errorf("LatestRevision = %s, want %s", latest.ID, last.ID)
	}

	revs, err := s.ListRevisions(ctx, "de:ad:be:ef:00:01")
	if err != nil {
		t.Fatal(err)
	}
	if len(revs) != 3 {
		t.Errorf("ListRevisions = %d, want 3", len(revs))
	}

	if _, err := s.LatestRevision(ctx, "de:ad:be:ef:00:99"); !errors.Is(err, ErrNotFound) {
		t.Errorf("LatestRevision(no revs) err = %v, want ErrNotFound", err)
	}
}
