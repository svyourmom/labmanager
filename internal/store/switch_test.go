package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestSwitchLabAtomicArm covers the happy path (US-007 AC1): every member
// node of the lab gets a fresh PENDING DEPLOY lease at its latest valid
// revision, all nodes flip to ARMED_DEPLOY, and pre-existing PENDING leases
// are expired — all in one transaction.
func TestSwitchLabAtomicArm(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	mustLab(t, s, "lab1")

	// Node A: an incomplete revision (empty manifest) followed by a valid
	// one. The switch must target the valid one, not the latest row.
	nodeA := mustNode(t, s, "lab1", "aa:bb:cc:dd:ee:01")
	if _, err := s.CreateRevision(ctx, "lab1", nodeA.MAC, ""); err != nil {
		t.Fatalf("create rev A1: %v", err)
	}
	revA2, err := s.CreateRevision(ctx, "lab1", nodeA.MAC, "sha256:aaa")
	if err != nil {
		t.Fatalf("create rev A2: %v", err)
	}

	// Node B: one valid revision.
	nodeB := mustNode(t, s, "lab1", "aa:bb:cc:dd:ee:02")
	revB1, err := s.CreateRevision(ctx, "lab1", nodeB.MAC, "sha256:bbb")
	if err != nil {
		t.Fatalf("create rev B1: %v", err)
	}

	// Pre-arm node A with a PENDING CAPTURE lease: the switch must expire it.
	stale, err := s.CreateLease(ctx, nodeA.MAC, "lab1", ModeCapture, "", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("create stale lease: %v", err)
	}
	if err := s.UpdateNodeState(ctx, nodeA.MAC, StateArmedCapture); err != nil {
		t.Fatalf("arm node A: %v", err)
	}

	now := time.Now().UTC()
	expiresAt := now.Add(30 * time.Minute)
	res, err := s.SwitchLab(ctx, "lab1", now, expiresAt)
	if err != nil {
		t.Fatalf("SwitchLab: %v", err)
	}

	if res.LabID != "lab1" || len(res.Nodes) != 2 || len(res.Leases) != 2 {
		t.Fatalf("SwitchLab result: %+v", res)
	}
	if res.Expired != 1 {
		t.Errorf("Expired = %d, want 1", res.Expired)
	}

	// Each node: ARMED_DEPLOY + one PENDING DEPLOY lease at the right rev.
	wantRev := map[string]string{nodeA.MAC: revA2.ID, nodeB.MAC: revB1.ID}
	for i, n := range res.Nodes {
		if n.State != StateArmedDeploy {
			t.Errorf("node %s state = %s, want ARMED_DEPLOY", n.MAC, n.State)
		}
		l := res.Leases[i]
		if l.NodeMAC != n.MAC {
			t.Fatalf("lease/node order mismatch: lease %s vs node %s", l.NodeMAC, n.MAC)
		}
		if l.Mode != ModeDeploy || l.State != LeasePending {
			t.Errorf("lease %s: mode=%s state=%s, want DEPLOY PENDING", l.Token, l.Mode, l.State)
		}
		if l.RevisionID != wantRev[n.MAC] {
			t.Errorf("lease %s revision = %s, want %s", l.Token, l.RevisionID, wantRev[n.MAC])
		}
		if !l.ExpiresAt.Equal(expiresAt) {
			t.Errorf("lease %s expires = %s, want %s", l.Token, l.ExpiresAt, expiresAt)
		}
		// The lease is discoverable through the normal query path.
		pending, err := s.LatestPendingLease(ctx, n.MAC)
		if err != nil || pending.Token != l.Token {
			t.Errorf("node %s: LatestPendingLease = %v, %v; want %s", n.MAC, pending, err, l.Token)
		}
		// Persisted node state agrees.
		got, err := s.GetNode(ctx, n.MAC)
		if err != nil || got.State != StateArmedDeploy {
			t.Errorf("node %s persisted state = %v, %v; want ARMED_DEPLOY", n.MAC, got, err)
		}
	}

	// The stale CAPTURE lease is EXPIRED, not PENDING anymore.
	staleRow, err := s.GetLease(ctx, stale.Token)
	if err != nil {
		t.Fatalf("reload stale lease: %v", err)
	}
	if staleRow.State != LeaseExpired {
		t.Errorf("stale lease state = %s, want EXPIRED", staleRow.State)
	}
}

// TestSwitchLabRollbackOnMissingRevision covers the fail-closed AC: a single
// member node without a valid revision aborts the WHOLE switch — earlier
// node arms and lease expiries are rolled back, and the error names the
// offending node.
func TestSwitchLabRollbackOnMissingRevision(t *testing.T) {
	for _, tc := range []struct {
		name string
		seed func(t *testing.T, s *Store, ctx context.Context, macB string)
	}{
		{"no revisions", func(t *testing.T, s *Store, ctx context.Context, macB string) {
			// Node B simply has no revisions at all.
		}},
		{"only incomplete revisions", func(t *testing.T, s *Store, ctx context.Context, macB string) {
			if _, err := s.CreateRevision(ctx, "lab1", macB, ""); err != nil {
				t.Fatalf("seed incomplete rev: %v", err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := testStore(t)
			ctx := context.Background()
			mustLab(t, s, "lab1")

			nodeA := mustNode(t, s, "lab1", "aa:bb:cc:dd:ee:01")
			if _, err := s.CreateRevision(ctx, "lab1", nodeA.MAC, "sha256:aaa"); err != nil {
				t.Fatalf("seed rev A: %v", err)
			}
			nodeB := mustNode(t, s, "lab1", "aa:bb:cc:dd:ee:02")
			tc.seed(t, s, ctx, nodeB.MAC)

			// Pre-arm node A with a PENDING lease so the rollback has
			// something to restore.
			if _, err := s.CreateLease(ctx, nodeA.MAC, "lab1", ModeCapture, "", time.Now().Add(time.Hour)); err != nil {
				t.Fatalf("create stale lease: %v", err)
			}
			if err := s.UpdateNodeState(ctx, nodeA.MAC, StateArmedCapture); err != nil {
				t.Fatalf("arm node A: %v", err)
			}

			_, err := s.SwitchLab(ctx, "lab1", time.Now().UTC(), time.Now().Add(time.Hour))
			if err == nil {
				t.Fatal("SwitchLab: exit 0, want error for node without valid revision")
			}
			if !strings.Contains(err.Error(), nodeB.MAC) {
				t.Errorf("error %q does not name offending node %s", err, nodeB.MAC)
			}

			// Rollback verified: node A keeps its pre-switch state and
			// lease; node B has no leases; nothing was armed.
			gotA, err := s.GetNode(ctx, nodeA.MAC)
			if err != nil || gotA.State != StateArmedCapture {
				t.Errorf("node A state = %v, %v; want ARMED_CAPTURE (rolled back)", gotA, err)
			}
			pending, err := s.LatestPendingLease(ctx, nodeA.MAC)
			if err != nil {
				t.Errorf("node A stale lease vanished: %v", err)
			} else if pending.Mode != ModeCapture {
				t.Errorf("node A lease mode = %s, want CAPTURE", pending.Mode)
			}
			if gotB, errB := s.LatestPendingLease(ctx, nodeB.MAC); !errors.Is(errB, ErrNotFound) {
				t.Errorf("node B pending lease = %v, %v; want none", gotB, errB)
			}
			revs, err := s.ListRevisions(ctx, nodeA.MAC)
			if err != nil || len(revs) != 1 {
				t.Errorf("node A revisions = %v, %v; want untouched", revs, err)
			}
		})
	}
}

// TestSwitchLabLeavesConsumedAlone documents the sharp edge: only PENDING
// leases are expired. A CONSUMED lease (a task in flight on a worker) is
// untouched by a lab switch.
func TestSwitchLabLeavesConsumedAlone(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	mustLab(t, s, "lab1")
	nodeA := mustNode(t, s, "lab1", "aa:bb:cc:dd:ee:01")
	if _, err := s.CreateRevision(ctx, "lab1", nodeA.MAC, "sha256:aaa"); err != nil {
		t.Fatalf("seed rev: %v", err)
	}
	inFlight, err := s.CreateLease(ctx, nodeA.MAC, "lab1", ModeDeploy, "", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("create lease: %v", err)
	}
	// VerifyLease is the real path to CONSUMED: it needs the node armed in
	// the lease's mode, which also sets up the STREAMING -> ARMED_DEPLOY
	// transition a real switch performs.
	if err := s.UpdateNodeState(ctx, nodeA.MAC, StateArmedDeploy); err != nil {
		t.Fatalf("arm node: %v", err)
	}
	if _, _, err := s.VerifyLease(ctx, inFlight.Token, time.Now().UTC()); err != nil {
		t.Fatalf("verify lease: %v", err)
	}

	res, err := s.SwitchLab(ctx, "lab1", time.Now().UTC(), time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("SwitchLab: %v", err)
	}
	if res.Expired != 0 {
		t.Errorf("Expired = %d, want 0 (CONSUMED is out of scope)", res.Expired)
	}
	got, err := s.GetLease(ctx, inFlight.Token)
	if err != nil {
		t.Fatalf("reload lease: %v", err)
	}
	if got.State != LeaseConsumed {
		t.Errorf("in-flight lease state = %s, want CONSUMED (untouched)", got.State)
	}
}

func TestSwitchLabUnknownLab(t *testing.T) {
	s := testStore(t)
	_, err := s.SwitchLab(context.Background(), "no-such-lab", time.Now().UTC(), time.Now().Add(time.Hour))
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("SwitchLab(unknown) = %v, want ErrNotFound", err)
	}
}

func TestSwitchLabEmptyLab(t *testing.T) {
	s := testStore(t)
	mustLab(t, s, "empty")
	_, err := s.SwitchLab(context.Background(), "empty", time.Now().UTC(), time.Now().Add(time.Hour))
	if err == nil || !strings.Contains(err.Error(), "no nodes") {
		t.Fatalf("SwitchLab(empty) = %v, want 'no nodes' error", err)
	}
}

func TestSwitchLabRejectsEmptyLabID(t *testing.T) {
	s := testStore(t)
	_, err := s.SwitchLab(context.Background(), "", time.Now().UTC(), time.Now().Add(time.Hour))
	if err == nil {
		t.Fatal("SwitchLab(\"\") = nil, want error")
	}
}
