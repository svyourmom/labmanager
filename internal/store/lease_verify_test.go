package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// armNode registers a node in a lab and transitions it to the given state.
func armNode(t *testing.T, s *Store, labID, rawMAC, state string) {
	t.Helper()
	mustNode(t, s, labID, rawMAC)
	if err := s.UpdateNodeState(context.Background(), rawMAC, state); err != nil {
		t.Fatalf("UpdateNodeState(%s -> %s): %v", rawMAC, state, err)
	}
}

// mustLease creates a lease or fails the test.
func mustLease(t *testing.T, s *Store, mac, labID, mode, revisionID string, expiresAt time.Time) *Lease {
	t.Helper()
	l, err := s.CreateLease(context.Background(), mac, labID, mode, revisionID, expiresAt)
	if err != nil {
		t.Fatalf("CreateLease: %v", err)
	}
	return l
}

// countRevisions returns the number of revision rows for a node.
func countRevisions(t *testing.T, s *Store, nodeMAC string) int {
	t.Helper()
	var n int
	if err := s.db.QueryRow(`SELECT COUNT(*) FROM revisions WHERE node_mac = ?`, nodeMAC).Scan(&n); err != nil {
		t.Fatalf("count revisions: %v", err)
	}
	return n
}

func TestVerifyLeaseConsumesAndStreams(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")
	armNode(t, s, "lab1", "de:ad:be:ef:00:01", StateArmedDeploy)

	l := mustLease(t, s, "de:ad:be:ef:00:01", "lab1", ModeDeploy, "", time.Now().Add(time.Hour))

	gl, gn, err := s.VerifyLease(ctx, l.Token, time.Now())
	if err != nil {
		t.Fatalf("VerifyLease: %v", err)
	}
	if gl.State != LeaseConsumed {
		t.Errorf("returned lease state = %q, want %q", gl.State, LeaseConsumed)
	}
	if !gl.ConsumedAt.Valid {
		t.Error("returned lease ConsumedAt not set")
	}
	if gn.State != StateStreaming {
		t.Errorf("returned node state = %q, want %q", gn.State, StateStreaming)
	}
	if gn.TargetDevID == "" {
		t.Error("returned node TargetDevID is empty")
	}

	// The transition must be durable, not just returned.
	dbLease, err := s.GetLease(ctx, l.Token)
	if err != nil {
		t.Fatalf("GetLease: %v", err)
	}
	if dbLease.State != LeaseConsumed || !dbLease.ConsumedAt.Valid {
		t.Errorf("persisted lease = state %q consumed_at %v, want CONSUMED with consumed_at set",
			dbLease.State, dbLease.ConsumedAt)
	}
	dbNode, err := s.GetNode(ctx, "de:ad:be:ef:00:01")
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if dbNode.State != StateStreaming {
		t.Errorf("persisted node state = %q, want %q", dbNode.State, StateStreaming)
	}
}

func TestVerifyLeaseRejections(t *testing.T) {
	ctx := context.Background()
	const mac = "de:ad:be:ef:00:01"

	// setup returns a store with lab1 + an armed node and a fresh lease.
	setup := func(t *testing.T, nodeState, mode string, expiresAt time.Time) (*Store, *Lease) {
		t.Helper()
		s := testStore(t)
		mustLab(t, s, "lab1")
		armNode(t, s, "lab1", mac, nodeState)
		return s, mustLease(t, s, mac, "lab1", mode, "", expiresAt)
	}

	t.Run("unknown token", func(t *testing.T) {
		s := testStore(t)
		if _, _, err := s.VerifyLease(ctx, "no-such-token", time.Now()); !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("expired lease", func(t *testing.T) {
		s, l := setup(t, StateArmedDeploy, ModeDeploy, time.Now().Add(-time.Hour))
		if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		// Expiry is read-only in VerifyLease: the PENDING -> EXPIRED
		// transition belongs to the sweeper, so nothing may mutate.
		dbLease, err := s.GetLease(ctx, l.Token)
		if err != nil {
			t.Fatalf("GetLease: %v", err)
		}
		if dbLease.State != LeasePending {
			t.Errorf("lease state = %q, want PENDING (verify must not mutate on expiry)", dbLease.State)
		}
	})

	t.Run("replayed lease", func(t *testing.T) {
		s, l := setup(t, StateArmedCapture, ModeCapture, time.Now().Add(time.Hour))
		if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); err != nil {
			t.Fatalf("first VerifyLease: %v", err)
		}
		if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Errorf("replay err = %v, want ErrNotFound", err)
		}
	})

	t.Run("node not armed", func(t *testing.T) {
		s := testStore(t)
		mustLab(t, s, "lab1")
		mustNode(t, s, "lab1", mac) // stays IDLE
		l := mustLease(t, s, mac, "lab1", ModeCapture, "", time.Now().Add(time.Hour))

		if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		// Rollback: neither the lease nor the node may move.
		dbLease, err := s.GetLease(ctx, l.Token)
		if err != nil || dbLease.State != LeasePending {
			t.Errorf("lease = %+v (err %v), want PENDING after rejected verify", dbLease, err)
		}
		dbNode, err := s.GetNode(ctx, mac)
		if err != nil || dbNode.State != StateIdle {
			t.Errorf("node = %+v (err %v), want IDLE after rejected verify", dbNode, err)
		}
	})

	t.Run("mode mismatch capture lease on deploy-armed node", func(t *testing.T) {
		s, l := setup(t, StateArmedDeploy, ModeCapture, time.Now().Add(time.Hour))
		if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
		dbLease, err := s.GetLease(ctx, l.Token)
		if err != nil || dbLease.State != LeasePending {
			t.Errorf("lease state = %q (err %v), want PENDING after mode mismatch", dbLease.State, err)
		}
	})

	t.Run("mode mismatch deploy lease on capture-armed node", func(t *testing.T) {
		s, l := setup(t, StateArmedCapture, ModeDeploy, time.Now().Add(time.Hour))
		if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("err = %v, want ErrNotFound", err)
		}
	})
}

func TestCompleteTaskCaptureCommitsRevision(t *testing.T) {
	ctx := context.Background()
	const mac = "de:ad:be:ef:00:01"
	s := testStore(t)
	mustLab(t, s, "lab1")
	armNode(t, s, "lab1", mac, StateArmedCapture)
	l := mustLease(t, s, mac, "lab1", ModeCapture, "", time.Now().Add(time.Hour))
	if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); err != nil {
		t.Fatalf("VerifyLease: %v", err)
	}

	res, err := s.CompleteTask(ctx, l.Token, true, time.Now())
	if err != nil {
		t.Fatalf("CompleteTask: %v", err)
	}
	if res.NodeState != StateIdle {
		t.Errorf("returned node state = %q, want %q", res.NodeState, StateIdle)
	}
	if res.RevisionID == "" || res.Seq != 1 {
		t.Errorf("revision = (%q, seq %d), want a fresh id with seq 1", res.RevisionID, res.Seq)
	}
	if res.LabID != "lab1" || res.NodeMAC != mac {
		t.Errorf("result identity = (%q, %q), want (lab1, %s)", res.LabID, res.NodeMAC, mac)
	}

	dbNode, err := s.GetNode(ctx, mac)
	if err != nil || dbNode.State != StateIdle {
		t.Errorf("persisted node = %+v (err %v), want IDLE", dbNode, err)
	}
	dbLease, err := s.GetLease(ctx, l.Token)
	if err != nil || dbLease.State != LeaseCompleted {
		t.Errorf("persisted lease = %+v (err %v), want COMPLETED", dbLease, err)
	}
	if n := countRevisions(t, s, mac); n != 1 {
		t.Errorf("revisions = %d, want 1", n)
	}
	var seq int
	var manifest string
	if err := s.db.QueryRow(`SELECT seq, sha256_manifest FROM revisions WHERE node_mac = ?`, mac).
		Scan(&seq, &manifest); err != nil {
		t.Fatalf("read revision: %v", err)
	}
	if seq != 1 {
		t.Errorf("revision seq = %d, want 1", seq)
	}
	// US-004: the manifest digest is server-computed at promotion time,
	// so the row starts empty and is filled via SetRevisionManifest.
	if manifest != "" {
		t.Errorf("sha256_manifest = %q, want empty before SetRevisionManifest", manifest)
	}

	// The promotion digest lands via SetRevisionManifest.
	if err := s.SetRevisionManifest(ctx, res.RevisionID, "sha256:abc123"); err != nil {
		t.Fatalf("SetRevisionManifest: %v", err)
	}
	rev, err := s.GetRevision(ctx, res.RevisionID)
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	if rev.SHA256Manifest != "sha256:abc123" {
		t.Errorf("sha256_manifest = %q, want %q", rev.SHA256Manifest, "sha256:abc123")
	}
	if err := s.SetRevisionManifest(ctx, "no-such-revision", "x"); !errors.Is(err, ErrNotFound) {
		t.Errorf("SetRevisionManifest(unknown) err = %v, want ErrNotFound", err)
	}
}

func TestCompleteTaskVariants(t *testing.T) {
	ctx := context.Background()
	const mac = "de:ad:be:ef:00:01"

	// verified returns a store whose node+lease are CONSUMED/STREAMING.
	verified := func(t *testing.T, mode string) (*Store, *Lease) {
		t.Helper()
		s := testStore(t)
		mustLab(t, s, "lab1")
		nodeState := StateArmedCapture
		if mode == ModeDeploy {
			nodeState = StateArmedDeploy
		}
		armNode(t, s, "lab1", mac, nodeState)
		l := mustLease(t, s, mac, "lab1", mode, "", time.Now().Add(time.Hour))
		if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); err != nil {
			t.Fatalf("VerifyLease: %v", err)
		}
		return s, l
	}

	t.Run("capture success always commits a revision", func(t *testing.T) {
		// US-004: every successful CAPTURE commits revision metadata;
		// the manifest digest follows at staging-promotion time.
		s, l := verified(t, ModeCapture)
		res, err := s.CompleteTask(ctx, l.Token, true, time.Now())
		if err != nil {
			t.Fatalf("CompleteTask: %v", err)
		}
		if res.NodeState != StateIdle {
			t.Errorf("node state = %q, want %q", res.NodeState, StateIdle)
		}
		if res.RevisionID == "" || res.Seq != 1 {
			t.Errorf("revision = (%q, seq %d), want a fresh id with seq 1", res.RevisionID, res.Seq)
		}
		if n := countRevisions(t, s, mac); n != 1 {
			t.Errorf("revisions = %d, want 1", n)
		}
	})

	t.Run("deploy commits no revision", func(t *testing.T) {
		s, l := verified(t, ModeDeploy)
		res, err := s.CompleteTask(ctx, l.Token, true, time.Now())
		if err != nil {
			t.Fatalf("CompleteTask: %v", err)
		}
		if res.RevisionID != "" || res.Seq != 0 {
			t.Errorf("revision = (%q, seq %d), want empty (DEPLOY captures nothing)", res.RevisionID, res.Seq)
		}
		if n := countRevisions(t, s, mac); n != 0 {
			t.Errorf("revisions = %d, want 0 (DEPLOY captures nothing)", n)
		}
	})

	t.Run("failure halts the node", func(t *testing.T) {
		s, l := verified(t, ModeCapture)
		res, err := s.CompleteTask(ctx, l.Token, false, time.Now())
		if err != nil {
			t.Fatalf("CompleteTask: %v", err)
		}
		if res.NodeState != StateErrorHalt {
			t.Errorf("returned node state = %q, want %q", res.NodeState, StateErrorHalt)
		}
		if res.RevisionID != "" {
			t.Errorf("revision id = %q, want empty on failure", res.RevisionID)
		}
		dbNode, err := s.GetNode(ctx, mac)
		if err != nil || dbNode.State != StateErrorHalt {
			t.Errorf("persisted node = %+v (err %v), want ERROR_HALT", dbNode, err)
		}
		dbLease, err := s.GetLease(ctx, l.Token)
		if err != nil || dbLease.State != LeaseFailed {
			t.Errorf("persisted lease = %+v (err %v), want FAILED", dbLease, err)
		}
	})

	t.Run("unverified token is rejected", func(t *testing.T) {
		s := testStore(t)
		mustLab(t, s, "lab1")
		armNode(t, s, "lab1", mac, StateArmedCapture)
		l := mustLease(t, s, mac, "lab1", ModeCapture, "", time.Now().Add(time.Hour))

		if _, err := s.CompleteTask(ctx, l.Token, true, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
		// Nothing may mutate: node still armed, lease still PENDING.
		dbNode, _ := s.GetNode(ctx, mac)
		if dbNode.State != StateArmedCapture {
			t.Errorf("node state = %q, want %q after rejected complete", dbNode.State, StateArmedCapture)
		}
	})

	t.Run("unknown token", func(t *testing.T) {
		s := testStore(t)
		if _, err := s.CompleteTask(ctx, "no-such-token", true, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Errorf("err = %v, want ErrNotFound", err)
		}
	})

	t.Run("double complete", func(t *testing.T) {
		s, l := verified(t, ModeCapture)
		if _, err := s.CompleteTask(ctx, l.Token, true, time.Now()); err != nil {
			t.Fatalf("first CompleteTask: %v", err)
		}
		if _, err := s.CompleteTask(ctx, l.Token, true, time.Now()); !errors.Is(err, ErrNotFound) {
			t.Errorf("second CompleteTask err = %v, want ErrNotFound", err)
		}
	})
}

func TestConcurrentVerifyLease(t *testing.T) {
	// The one-shot invariant under real SQLite contention: exactly one of
	// N goroutines verifying the same token may win. File-backed store so
	// writers genuinely queue on busy_timeout.
	ctx := context.Background()
	const mac = "de:ad:be:ef:00:01"
	s := testStore(t)
	mustLab(t, s, "lab1")
	armNode(t, s, "lab1", mac, StateArmedDeploy)
	l := mustLease(t, s, mac, "lab1", ModeDeploy, "", time.Now().Add(time.Hour))

	const racers = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := s.VerifyLease(ctx, l.Token, time.Now()); err == nil {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Errorf("VerifyLease succeeded %d times out of %d racers, want exactly 1", wins, racers)
	}

	// Final state must be consistent: lease CONSUMED, node STREAMING.
	dbLease, err := s.GetLease(ctx, l.Token)
	if err != nil || dbLease.State != LeaseConsumed {
		t.Errorf("lease = %+v (err %v), want CONSUMED", dbLease, err)
	}
	dbNode, err := s.GetNode(ctx, mac)
	if err != nil || dbNode.State != StateStreaming {
		t.Errorf("node = %+v (err %v), want STREAMING", dbNode, err)
	}
}
