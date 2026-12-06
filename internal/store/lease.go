package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// nullableRevisionID maps the empty string to SQL NULL (FK semantics:
// CAPTURE leases have no revision).
func nullableRevisionID(revisionID string) any {
	if revisionID == "" {
		return nil
	}
	return revisionID
}

// CreateLease arms a one-shot task lease. mode must be CAPTURE or DEPLOY;
// revisionID may be empty (required for CAPTURE, expected for DEPLOY).
// expiresAt must be in the future to be usable.
func (s *Store) CreateLease(ctx context.Context, nodeMAC, labID, mode, revisionID string, expiresAt time.Time) (*Lease, error) {
	switch mode {
	case ModeCapture, ModeDeploy:
	default:
		return nil, fmt.Errorf("store: invalid lease mode %q", mode)
	}
	mac, err := NormalizeMAC(nodeMAC)
	if err != nil {
		return nil, err
	}
	token, err := newUUID()
	if err != nil {
		return nil, err
	}
	l := &Lease{
		Token:      token,
		NodeMAC:    mac,
		LabID:      labID,
		RevisionID: revisionID,
		Mode:       mode,
		State:      LeasePending,
		ExpiresAt:  expiresAt,
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO leases (token, node_mac, lab_id, revision_id, mode, state, expires_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		l.Token, l.NodeMAC, l.LabID, nullableRevisionID(l.RevisionID), l.Mode, l.State, l.ExpiresAt.UTC())
	if err != nil {
		return nil, fmt.Errorf("store: create lease: %w", err)
	}
	if err := s.getLease(ctx, l); err != nil {
		return nil, err
	}
	return l, nil
}

func (s *Store) getLease(ctx context.Context, l *Lease) error {
	err := s.db.QueryRowContext(ctx,
		`SELECT token, node_mac, lab_id, COALESCE(revision_id, ''), mode, state, consumed_at, expires_at, created_at
		 FROM leases WHERE token = ?`, l.Token).
		Scan(&l.Token, &l.NodeMAC, &l.LabID, &l.RevisionID, &l.Mode, &l.State, &l.ConsumedAt, &l.ExpiresAt, &l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: lease %s", ErrNotFound, l.Token)
	}
	return err
}

// GetLease returns the lease with the given token.
func (s *Store) GetLease(ctx context.Context, token string) (*Lease, error) {
	l := &Lease{Token: token}
	if err := s.getLease(ctx, l); err != nil {
		return nil, err
	}
	return l, nil
}

// ConsumeLease atomically consumes a PENDING lease: it flips the lease to
// CONSUMED (with a consumed_at timestamp) and the node to STREAMING in a
// single transaction, returning the lease as it was before consumption.
//
// This is the one-shot lease invariant (US-003): a replayed token can never
// observe state == PENDING twice, because the UPDATE is conditioned on
// state = 'PENDING' and runs under the write transaction.
func (s *Store) ConsumeLease(ctx context.Context, token string, now time.Time) (*Lease, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin consume tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback after commit is a no-op

	l := &Lease{Token: token}
	err = tx.QueryRowContext(ctx,
		`SELECT token, node_mac, lab_id, COALESCE(revision_id, ''), mode, state, consumed_at, expires_at, created_at
		 FROM leases WHERE token = ?`, token).
		Scan(&l.Token, &l.NodeMAC, &l.LabID, &l.RevisionID, &l.Mode, &l.State, &l.ConsumedAt, &l.ExpiresAt, &l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: lease %s", ErrNotFound, token)
	}
	if err != nil {
		return nil, fmt.Errorf("store: load lease: %w", err)
	}
	if l.State != LeasePending {
		return nil, fmt.Errorf("store: lease %s is %s, not PENDING", token, l.State)
	}
	if now.After(l.ExpiresAt) {
		return nil, fmt.Errorf("store: lease %s expired at %s", token, l.ExpiresAt.UTC().Format(time.RFC3339))
	}

	res, err := tx.ExecContext(ctx,
		`UPDATE leases SET state = ?, consumed_at = ? WHERE token = ? AND state = ?`,
		LeaseConsumed, now.UTC(), token, LeasePending)
	if err != nil {
		return nil, fmt.Errorf("store: consume lease: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, fmt.Errorf("store: lease %s was consumed concurrently", token)
	}
	_, err = tx.ExecContext(ctx,
		`UPDATE nodes SET state = ?, updated_at = ? WHERE mac = ?`,
		StateStreaming, now.UTC(), l.NodeMAC)
	if err != nil {
		return nil, fmt.Errorf("store: mark node streaming: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit consume: %w", err)
	}
	l.State = LeaseConsumed
	l.ConsumedAt = sql.NullTime{Time: now.UTC(), Valid: true}
	return l, nil
}

// LatestPendingLease returns the most recent PENDING, unexpired lease for the
// given node MAC. It is used by the iPXE endpoint (US-002) to decide whether
// a node in ARMED state should receive a boot script or a fail-closed body.
func (s *Store) LatestPendingLease(ctx context.Context, nodeMAC string) (*Lease, error) {
	mac, err := NormalizeMAC(nodeMAC)
	if err != nil {
		return nil, err
	}
	l := &Lease{NodeMAC: mac}
	err = s.db.QueryRowContext(ctx,
		`SELECT token, node_mac, lab_id, COALESCE(revision_id, ''), mode, state, consumed_at, expires_at, created_at
		 FROM leases WHERE node_mac = ? AND state = ? AND expires_at > datetime('now')
		 ORDER BY created_at DESC LIMIT 1`, mac, LeasePending).
		Scan(&l.Token, &l.NodeMAC, &l.LabID, &l.RevisionID, &l.Mode, &l.State, &l.ConsumedAt, &l.ExpiresAt, &l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: node %s", ErrNotFound, mac)
	}
	return l, err
}

// SetLeaseState moves a lease to a terminal state (COMPLETED / FAILED /
// EXPIRED) regardless of its current state, and is used by the task-complete
// pipeline in US-003.
func (s *Store) SetLeaseState(ctx context.Context, token, state string) error {
	switch state {
	case LeaseCompleted, LeaseFailed, LeaseExpired:
	default:
		return fmt.Errorf("store: invalid lease state %q", state)
	}
	res, err := s.db.ExecContext(ctx, `UPDATE leases SET state = ? WHERE token = ?`, state, token)
	if err != nil {
		return fmt.Errorf("store: set lease state: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: lease %s", ErrNotFound, token)
	}
	return nil
}

// VerifyLease atomically verifies a lease token and performs the one-shot
// consumption + node state transition in a single SQLite transaction:
//
//   - The lease must exist, be in state PENDING, and not yet expired.
//   - The lease is flipped to CONSUMED with a consumed_at timestamp.
//   - The node transitions from its current ARMED_* state to STREAMING.
//
// It returns the lease (with updated State/ConsumedAt) on success.
//
// Concurrency is safe: the UPDATE conditions on state = 'PENDING' ensure that
// only one concurrent goroutine wins, regardless of how many callers race on
// the same token. A replayed or already-consumed token returns ErrNotFound.
func (s *Store) VerifyLease(ctx context.Context, token string, now time.Time) (*Lease, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin verify tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback after commit is a no-op

	// Load the lease.
	l := &Lease{Token: token}
	err = tx.QueryRowContext(ctx,
		`SELECT token, node_mac, lab_id, COALESCE(revision_id, ''), mode, state, consumed_at, expires_at, created_at
		 FROM leases WHERE token = ?`, token).
		Scan(&l.Token, &l.NodeMAC, &l.LabID, &l.RevisionID, &l.Mode, &l.State, &l.ConsumedAt, &l.ExpiresAt, &l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: lease %s", ErrNotFound, token)
	}
	if err != nil {
		return nil, fmt.Errorf("store: load lease: %w", err)
	}

	// Reject replayed, consumed, or expired leases.
	if l.State == LeaseConsumed || l.State == LeaseCompleted || l.State == LeaseFailed {
		return nil, fmt.Errorf("%w: lease %s is %s", ErrNotFound, token, l.State)
	}
	if l.State != LeasePending {
		return nil, fmt.Errorf("%w: lease %s is %s", ErrNotFound, token, l.State)
	}
	if now.After(l.ExpiresAt) {
		// Mark expired in the DB so subsequent reads see it.
		_, err := tx.ExecContext(ctx,
			`UPDATE leases SET state = ? WHERE token = ?`, LeaseExpired, token)
		if err != nil {
			return nil, fmt.Errorf("store: mark lease expired: %w", err)
		}
		return nil, fmt.Errorf("%w: lease %s expired at %s", ErrNotFound, token, l.ExpiresAt.UTC().Format(time.RFC3339))
	}

	// Atomically consume the lease.
	res, err := tx.ExecContext(ctx,
		`UPDATE leases SET state = ?, consumed_at = ? WHERE token = ? AND state = ?`,
		LeaseConsumed, now.UTC(), token, LeasePending)
	if err != nil {
		return nil, fmt.Errorf("store: consume lease: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, fmt.Errorf("%w: lease %s was consumed concurrently", ErrNotFound, token)
	}

	// Transition the node to STREAMING.
	_, err = tx.ExecContext(ctx,
		`UPDATE nodes SET state = ?, updated_at = ? WHERE mac = ?`,
		StateStreaming, now.UTC(), l.NodeMAC)
	if err != nil {
		return nil, fmt.Errorf("store: mark node streaming: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit verify: %w", err)
	}
	l.State = LeaseConsumed
	l.ConsumedAt = sql.NullTime{Time: now.UTC(), Valid: true}
	return l, nil
}

// CompleteTask records the completion of a task. It handles:
//
//   - success=true: set lease to COMPLETED and node to IDLE. If the lease
//     mode is CAPTURE, also create a revision commit (sha256Manifest required).
//
//   - success=false: set lease to FAILED and node to ERROR_HALT.
//
// Returns an ErrNotFound if the token is unknown or was already consumed.
func (s *Store) CompleteTask(ctx context.Context, token string, success bool, now time.Time, sha256Manifest string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin complete tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback after commit is a no-op

	// Load the lease for its mode and node MAC.
	l := &Lease{Token: token}
	err = tx.QueryRowContext(ctx,
		`SELECT token, node_mac, lab_id, COALESCE(revision_id, ''), mode, state, consumed_at, expires_at, created_at
		 FROM leases WHERE token = ?`, token).
		Scan(&l.Token, &l.NodeMAC, &l.LabID, &l.RevisionID, &l.Mode, &l.State, &l.ConsumedAt, &l.ExpiresAt, &l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: lease %s", ErrNotFound, token)
	}
	if err != nil {
		return fmt.Errorf("store: load lease: %w", err)
	}

	// Only CONSUMED leases can be completed.
	if l.State != LeaseConsumed {
		return fmt.Errorf("%w: lease %s is %s, not CONSUMED", ErrNotFound, token, l.State)
	}

	var leaseState, nodeState string
	if success {
		leaseState = LeaseCompleted
		nodeState = StateIdle
	} else {
		leaseState = LeaseFailed
		nodeState = StateErrorHalt
	}

	// Update lease state.
	_, err = tx.ExecContext(ctx,
		`UPDATE leases SET state = ? WHERE token = ?`, leaseState, token)
	if err != nil {
		return fmt.Errorf("store: set lease state: %w", err)
	}

	// Update node state.
	_, err = tx.ExecContext(ctx,
		`UPDATE nodes SET state = ?, updated_at = ? WHERE mac = ?`,
		nodeState, now.UTC(), l.NodeMAC)
	if err != nil {
		return fmt.Errorf("store: update node state: %w", err)
	}

	// For CAPTURE leases with success=true, create a revision commit.
	if success && l.Mode == ModeCapture && sha256Manifest != "" {
		rev := &Revision{
			ID:             "", // will be generated inside CreateRevision
			LabID:          l.LabID,
			NodeMAC:        l.NodeMAC,
			SHA256Manifest: sha256Manifest,
		}
		err = s.createRevisionTx(tx, rev)
		if err != nil {
			return fmt.Errorf("store: create revision: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit complete: %w", err)
	}
	return nil
}

// createRevisionTx creates a revision inside the given transaction.
func (s *Store) createRevisionTx(tx *sql.Tx, rev *Revision) error {
	var seq int
	err := tx.QueryRowContext(context.Background(),
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM revisions WHERE node_mac = ?`, rev.NodeMAC).Scan(&seq)
	if err != nil {
		return fmt.Errorf("store: next revision seq: %w", err)
	}
	id, err := newUUID()
	if err != nil {
		return err
	}
	rev.ID = id
	_, err = tx.ExecContext(context.Background(),
		`INSERT INTO revisions (id, lab_id, node_mac, seq, sha256_manifest)
		 VALUES (?, ?, ?, ?, ?)`,
		rev.ID, rev.LabID, rev.NodeMAC, seq, rev.SHA256Manifest)
	if err != nil {
		return fmt.Errorf("store: insert revision: %w", err)
	}
	rev.CreatedAt = time.Now().UTC()
	return nil
}
