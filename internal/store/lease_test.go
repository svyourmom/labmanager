package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestLeaseLifecycle(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:01")

	// Capture lease: no revision attached.
	l, err := s.CreateLease(ctx, "de:ad:be:ef:00:01", "lab1", ModeCapture, "", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatalf("CreateLease: %v", err)
	}
	if l.State != LeasePending {
		t.Errorf("lease state = %q, want PENDING", l.State)
	}
	if l.RevisionID != "" {
		t.Errorf("capture lease RevisionID = %q, want empty", l.RevisionID)
	}
	if len(l.Token) != 36 {
		t.Errorf("lease token %q is not a UUID", l.Token)
	}

	// Invalid mode rejected.
	if _, err := s.CreateLease(ctx, "de:ad:be:ef:00:01", "lab1", "SYNC", "", time.Now().Add(time.Hour)); err == nil {
		t.Error("CreateLease with bogus mode accepted, want error")
	}
	// Invalid MAC rejected.
	if _, err := s.CreateLease(ctx, "nope", "lab1", ModeCapture, "", time.Now().Add(time.Hour)); err == nil {
		t.Error("CreateLease with bogus MAC accepted, want error")
	}
	// Unknown token.
	if _, err := s.GetLease(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetLease(missing) err = %v, want ErrNotFound", err)
	}
}

func TestConsumeLeaseOneShot(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:01")
	now := time.Now().UTC().Truncate(time.Millisecond)

	l, err := s.CreateLease(ctx, "de:ad:be:ef:00:01", "lab1", ModeDeploy, "", now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}

	// First consumption succeeds: lease -> CONSUMED, node -> STREAMING.
	consumed, err := s.ConsumeLease(ctx, l.Token, now.Add(time.Second))
	if err != nil {
		t.Fatalf("ConsumeLease: %v", err)
	}
	if consumed.State != LeaseConsumed {
		t.Errorf("consumed state = %q, want CONSUMED", consumed.State)
	}
	if !consumed.ConsumedAt.Valid {
		t.Error("ConsumedAt not set")
	}
	n, err := s.GetNode(ctx, "de:ad:be:ef:00:01")
	if err != nil {
		t.Fatal(err)
	}
	if n.State != StateStreaming {
		t.Errorf("node state = %q, want STREAMING", n.State)
	}

	// Replay: second consumption of the same token fails.
	if _, err := s.ConsumeLease(ctx, l.Token, now.Add(2*time.Second)); err == nil {
		t.Error("replayed lease token consumed twice, want error")
	}

	// Terminal state transitions.
	if err := s.SetLeaseState(ctx, l.Token, LeaseCompleted); err != nil {
		t.Fatalf("SetLeaseState: %v", err)
	}
	got, err := s.GetLease(ctx, l.Token)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != LeaseCompleted {
		t.Errorf("lease state = %q, want COMPLETED", got.State)
	}
	if err := s.SetLeaseState(ctx, l.Token, "PENDING"); err == nil {
		t.Error("SetLeaseState back to PENDING accepted, want error")
	}
	if err := s.SetLeaseState(ctx, "missing", LeaseFailed); !errors.Is(err, ErrNotFound) {
		t.Errorf("SetLeaseState(missing) err = %v, want ErrNotFound", err)
	}
}

func TestConsumeLeaseExpired(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:01")

	past := time.Now().UTC().Add(-time.Hour)
	l, err := s.CreateLease(ctx, "de:ad:be:ef:00:01", "lab1", ModeCapture, "", past)
	if err != nil {
		t.Fatal(err)
	}
	// Store allows creating an already-expired lease (armers can't prevent
	// clock skew), but consumption must refuse it.
	if _, err := s.ConsumeLease(ctx, l.Token, time.Now()); err == nil {
		t.Error("expired lease consumed, want error")
	}
	// Node must not have been moved to STREAMING by the refused consumption.
	n, err := s.GetNode(ctx, "de:ad:be:ef:00:01")
	if err != nil {
		t.Fatal(err)
	}
	if n.State != StateIdle {
		t.Errorf("node state after expired consume = %q, want IDLE", n.State)
	}
}

func TestConcurrentWrites(t *testing.T) {
	// File-backed DB with busy_timeout: N goroutines writing distinct labs
	// and nodes concurrently must all succeed (writers queue, none is
	// dropped), and the final counts must be exact.
	s := testStore(t)
	ctx := context.Background()

	const workers = 8
	const perWorker = 5

	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				labID := "lab-" + string(rune('a'+w)) + "-" + string(rune('0'+i))
				if _, err := s.CreateLab(ctx, labID, "concurrent lab", ""); err != nil {
					errs <- err
					return
				}
				mac := fmt.Sprintf("02:00:00:00:%02x:%02x", w, i)
				if _, err := s.RegisterNode(ctx, labID, mac, "h", "d", ""); err != nil {
					errs <- err
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent write failed: %v", err)
	}

	labs, err := s.ListLabs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(labs) != workers*perWorker {
		t.Errorf("labs = %d, want %d", len(labs), workers*perWorker)
	}
	nodes, err := s.ListNodes(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != workers*perWorker {
		t.Errorf("nodes = %d, want %d", len(nodes), workers*perWorker)
	}
}

func TestConcurrentLeaseConsumption(t *testing.T) {
	// Exactly one of N concurrent consumers of the same token may win;
	// the rest must get an error (one-shot invariant under contention).
	ctx := context.Background()
	s := testStore(t)
	mustLab(t, s, "lab1")
	mustNode(t, s, "lab1", "de:ad:be:ef:00:01")

	l, err := s.CreateLease(ctx, "de:ad:be:ef:00:01", "lab1", ModeDeploy, "", time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}

	const racers = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.ConsumeLease(ctx, l.Token, time.Now()); err == nil {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Errorf("lease consumed %d times concurrently, want exactly 1", wins)
	}
}
