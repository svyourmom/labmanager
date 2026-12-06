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
// consumption plus the node state transition in a single SQLite transaction:
//
//   - The lease must exist, be in state PENDING, and not yet expired.
//   - The node must exist and be ARMED in the state matching the lease mode
//     (CAPTURE lease <-> ARMED_CAPTURE node, DEPLOY lease <-> ARMED_DEPLOY
//     node). A lease whose node is not armed — or is armed for the other
//     mode — is rejected and NOTHING is mutated (the transaction rolls back).
//   - The lease is flipped to CONSUMED with a consumed_at timestamp.
//   - The node transitions to STREAMING.
//
// It returns the lease (with updated State/ConsumedAt) and the node (with
// updated State) on success.
//
// Concurrency is safe: the consume UPDATE is conditioned on state =
// 'PENDING', so exactly one concurrent caller wins regardless of how many
// goroutines race on the same token. Unknown, replayed, expired, and
// mismatched tokens all return errors wrapping ErrNotFound. Expiry here is
// read-only: flipping PENDING leases to EXPIRED is the sweeper's job (a
// later story), not a side effect of a rejected verify.
func (s *Store) VerifyLease(ctx context.Context, token string, now time.Time) (*Lease, *Node, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("store: begin verify tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback after commit is a no-op

	// Load the lease.
	l := &Lease{Token: token}
	err = tx.QueryRowContext(ctx,
		`SELECT token, node_mac, lab_id, COALESCE(revision_id, ''), mode, state, consumed_at, expires_at, created_at
		 FROM leases WHERE token = ?`, token).
		Scan(&l.Token, &l.NodeMAC, &l.LabID, &l.RevisionID, &l.Mode, &l.State, &l.ConsumedAt, &l.ExpiresAt, &l.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, fmt.Errorf("%w: lease %s", ErrNotFound, token)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("store: load lease: %w", err)
	}

	// Only PENDING leases verify; anything else (CONSUMED, COMPLETED,
	// FAILED, EXPIRED) is a replay or a dead letter.
	if l.State != LeasePending {
		return nil, nil, fmt.Errorf("%w: lease %s is %s, not PENDING", ErrNotFound, token, l.State)
	}
	// Expired leases are rejected without mutation; the expiry sweeper
	// owns the PENDING -> EXPIRED transition.
	if now.After(l.ExpiresAt) {
		return nil, nil, fmt.Errorf("%w: lease %s expired at %s", ErrNotFound, token, l.ExpiresAt.UTC().Format(time.RFC3339))
	}

	// The node must exist and be armed for exactly this lease mode.
	n := &Node{MAC: l.NodeMAC}
	err = tx.QueryRowContext(ctx,
		`SELECT mac, lab_id, hostname, target_dev_id, COALESCE(wol_mac, ''), state, updated_at
		 FROM nodes WHERE mac = ?`, l.NodeMAC).
		Scan(&n.MAC, &n.LabID, &n.Hostname, &n.TargetDevID, &n.WOLMAC, &n.State, &n.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, fmt.Errorf("%w: node %s for lease %s", ErrNotFound, l.NodeMAC, token)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("store: load node: %w", err)
	}
	armedState := StateArmedDeploy
	if l.Mode == ModeCapture {
		armedState = StateArmedCapture
	}
	if n.State != armedState {
		return nil, nil, fmt.Errorf("%w: node %s is %s, want %s for %s lease",
			ErrNotFound, n.MAC, n.State, armedState, l.Mode)
	}

	// Atomically consume the lease. The state condition makes this a
	// one-shot: a concurrent loser sees RowsAffected == 0.
	res, err := tx.ExecContext(ctx,
		`UPDATE leases SET state = ?, consumed_at = ? WHERE token = ? AND state = ?`,
		LeaseConsumed, now.UTC(), token, LeasePending)
	if err != nil {
		return nil, nil, fmt.Errorf("store: consume lease: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, nil, fmt.Errorf("%w: lease %s was consumed concurrently", ErrNotFound, token)
	}

	// Transition the node to STREAMING.
	_, err = tx.ExecContext(ctx,
		`UPDATE nodes SET state = ?, updated_at = ? WHERE mac = ?`,
		StateStreaming, now.UTC(), l.NodeMAC)
	if err != nil {
		return nil, nil, fmt.Errorf("store: mark node streaming: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, nil, fmt.Errorf("store: commit verify: %w", err)
	}
	l.State = LeaseConsumed
	l.ConsumedAt = sql.NullTime{Time: now.UTC(), Valid: true}
	n.State = StateStreaming
	return l, n, nil
}

// CompleteResult is the outcome of CompleteTask.
type CompleteResult struct {
	// NodeState is the node state after the transition (IDLE on success,
	// ERROR_HALT on failure).
	NodeState string
	// LabID and NodeMAC identify the lease's target (needed by the HTTP
	// layer to drive staging promotion without re-querying).
	LabID   string
	NodeMAC string
	// RevisionID and Seq describe the revision row committed for a
	// successful CAPTURE task; both are zero/empty otherwise.
	RevisionID string
	Seq        int
}

// CompleteTask records the outcome of a verified task in a single
// transaction. Only CONSUMED leases (i.e. leases that passed
// VerifyLease) can be completed:
//
//   - success=true: lease -> COMPLETED, node -> IDLE. A successful CAPTURE
//     always commits a revision row in the same transaction (US-004: the
//     manifest is server-computed at staging-promotion time, so the row's
//     sha256_manifest starts empty and is filled via SetRevisionManifest).
//   - success=false: lease -> FAILED, node -> ERROR_HALT.
//
// It returns the resulting node state plus revision metadata. Unknown
// tokens, leases that were never verified, and double completions return
// errors wrapping ErrNotFound; the lease UPDATE is conditioned on state =
// 'CONSUMED', so concurrent completers cannot both win.
//
// Staging promotion is deliberately NOT performed here: the store stays
// free of any imaging dependency, and the HTTP layer orchestrates
// promote-after-commit using the returned RevisionID/Seq.
func (s *Store) CompleteTask(ctx context.Context, token string, success bool, now time.Time) (*CompleteResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin complete tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback after commit is a no-op

	// Load the lease for its mode and node MAC.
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

	// Only CONSUMED leases can be completed.
	if l.State != LeaseConsumed {
		return nil, fmt.Errorf("%w: lease %s is %s, not CONSUMED", ErrNotFound, token, l.State)
	}

	var leaseState, nodeState string
	if success {
		leaseState = LeaseCompleted
		nodeState = StateIdle
	} else {
		leaseState = LeaseFailed
		nodeState = StateErrorHalt
	}

	// Update lease state, conditioned on CONSUMED so a concurrent
	// double-complete cannot win twice.
	res, err := tx.ExecContext(ctx,
		`UPDATE leases SET state = ? WHERE token = ? AND state = ?`, leaseState, token, LeaseConsumed)
	if err != nil {
		return nil, fmt.Errorf("store: set lease state: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, fmt.Errorf("%w: lease %s was completed concurrently", ErrNotFound, token)
	}

	// Update node state.
	_, err = tx.ExecContext(ctx,
		`UPDATE nodes SET state = ?, updated_at = ? WHERE mac = ?`,
		nodeState, now.UTC(), l.NodeMAC)
	if err != nil {
		return nil, fmt.Errorf("store: update node state: %w", err)
	}

	out := &CompleteResult{NodeState: nodeState, LabID: l.LabID, NodeMAC: l.NodeMAC}

	// A successful CAPTURE always commits revision metadata in the same
	// transaction; the HTTP layer promotes the staged blobs afterwards.
	if success && l.Mode == ModeCapture {
		rev := &Revision{
			LabID:   l.LabID,
			NodeMAC: l.NodeMAC,
		}
		if err := s.createRevisionTx(ctx, tx, rev); err != nil {
			return nil, fmt.Errorf("store: create revision: %w", err)
		}
		out.RevisionID = rev.ID
		out.Seq = rev.Seq
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit complete: %w", err)
	}
	return out, nil
}

// createRevisionTx creates a revision inside the given transaction. Seq is
// assigned as max(seq)+1 for the node; the id is a fresh UUID v4.
func (s *Store) createRevisionTx(ctx context.Context, tx *sql.Tx, rev *Revision) error {
	var seq int
	err := tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM revisions WHERE node_mac = ?`, rev.NodeMAC).Scan(&seq)
	if err != nil {
		return fmt.Errorf("store: next revision seq: %w", err)
	}
	id, err := newUUID()
	if err != nil {
		return err
	}
	rev.ID = id
	rev.Seq = seq
	_, err = tx.ExecContext(ctx,
		`INSERT INTO revisions (id, lab_id, node_mac, seq, sha256_manifest)
		 VALUES (?, ?, ?, ?, ?)`,
		rev.ID, rev.LabID, rev.NodeMAC, seq, rev.SHA256Manifest)
	if err != nil {
		return fmt.Errorf("store: insert revision: %w", err)
	}
	rev.CreatedAt = time.Now().UTC()
	return nil
}
