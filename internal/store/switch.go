package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// SwitchResult is the outcome of a lab switch (US-007).
type SwitchResult struct {
	// LabID is the lab that was switched.
	LabID string
	// Nodes are the lab's member nodes, all transitioned to ARMED_DEPLOY
	// (ordered by MAC).
	Nodes []*Node
	// Leases are the freshly armed DEPLOY leases, one per node, ordered to
	// match Nodes.
	Leases []*Lease
	// Expired is the number of previously PENDING leases that were expired
	// by the switch.
	Expired int
}

// SwitchLab atomically switches a lab over to DEPLOY mode in a single
// transaction (US-007):
//
//  1. Every PENDING lease belonging to a member node of labID is expired.
//     Leases in other states (CONSUMED and beyond — i.e. tasks already in
//     flight on a node) are deliberately NOT touched: a running worker
//     must not have its lease yanked out from under it. That is a documented
//     sharp edge, not an oversight.
//  2. Each member node is armed with a fresh PENDING DEPLOY lease targeting
//     that node's latest *valid* revision — the highest seq whose
//     sha256_manifest is non-empty. An empty manifest means the image was
//     never fully promoted (US-004 fills it at promotion time), so it is
//     treated as absent.
//  3. Each member node transitions to ARMED_DEPLOY.
//
// Fail-closed: if the lab is unknown or empty, or if ANY member node lacks
// a valid revision, the whole switch rolls back and the error names the
// offending node — a half-switched lab is worse than a refused switch.
//
// now is used for node updated_at stamps; expiresAt is the expiry written
// onto every freshly armed lease (callers own TTL policy).
func (s *Store) SwitchLab(ctx context.Context, labID string, now, expiresAt time.Time) (*SwitchResult, error) {
	if labID == "" {
		return nil, errors.New("store: switch: lab id is required")
	}
	if _, err := s.GetLab(ctx, labID); err != nil {
		return nil, err
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin switch tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback after commit is a no-op

	// The lab must have members: switching an empty lab is an operator
	// mistake, not a no-op.
	rows, err := tx.QueryContext(ctx,
		`SELECT mac FROM nodes WHERE lab_id = ? ORDER BY mac`, labID)
	if err != nil {
		return nil, fmt.Errorf("store: switch: list nodes: %w", err)
	}
	var memberMACs []string
	for rows.Next() {
		var mac string
		if err := rows.Scan(&mac); err != nil {
			rows.Close()
			return nil, fmt.Errorf("store: switch: scan node: %w", err)
		}
		memberMACs = append(memberMACs, mac)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("store: switch: list nodes: %w", err)
	}
	rows.Close()
	if len(memberMACs) == 0 {
		return nil, fmt.Errorf("store: switch: lab %s has no nodes", labID)
	}

	// 1. Expire every PENDING lease of the lab's members. CONSUMED (in
	// flight) and terminal leases are left alone.
	res, err := tx.ExecContext(ctx,
		`UPDATE leases SET state = ?
		 WHERE state = ? AND node_mac IN (SELECT mac FROM nodes WHERE lab_id = ?)`,
		LeaseExpired, LeasePending, labID)
	if err != nil {
		return nil, fmt.Errorf("store: switch: expire pending leases: %w", err)
	}
	expired, _ := res.RowsAffected()

	out := &SwitchResult{LabID: labID, Expired: int(expired)}

	// 2+3. Arm each node and flip it to ARMED_DEPLOY. A node without a
	// valid revision aborts the whole switch before any lease is committed
	// (the deferred rollback undoes the expiries and earlier arms).
	var plan []*Node
	var leases []*Lease
	for _, mac := range memberMACs {
		var revID string
		err := tx.QueryRowContext(ctx,
			`SELECT id FROM revisions
			 WHERE node_mac = ? AND sha256_manifest != ''
			 ORDER BY seq DESC LIMIT 1`, mac).Scan(&revID)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf(
				"store: switch: node %s has no valid revision (capture incomplete or manifest missing); lab %s not switched",
				mac, labID)
		}
		if err != nil {
			return nil, fmt.Errorf("store: switch: latest revision for %s: %w", mac, err)
		}

		token, err := newUUID()
		if err != nil {
			return nil, err
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO leases (token, node_mac, lab_id, revision_id, mode, state, expires_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			token, mac, labID, revID, ModeDeploy, LeasePending, expiresAt.UTC()); err != nil {
			return nil, fmt.Errorf("store: switch: arm lease for %s: %w", mac, err)
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE nodes SET state = ?, updated_at = ? WHERE mac = ?`,
			StateArmedDeploy, now.UTC(), mac); err != nil {
			return nil, fmt.Errorf("store: switch: arm node %s: %w", mac, err)
		}

		// Reload both rows through the transaction so the returned
		// entities carry every persisted column (hostname, created_at,
		// …), not just what the INSERT knew about.
		n := &Node{MAC: mac}
		if err := s.getNodeTx(ctx, tx, n); err != nil {
			return nil, fmt.Errorf("store: switch: reload node %s: %w", mac, err)
		}
		l := &Lease{Token: token}
		if err := s.getLeaseTx(ctx, tx, l); err != nil {
			return nil, fmt.Errorf("store: switch: reload lease %s: %w", token, err)
		}
		plan = append(plan, n)
		leases = append(leases, l)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit switch: %w", err)
	}
	out.Nodes = plan
	out.Leases = leases
	return out, nil
}

// getNodeTx loads a node inside an open transaction.
func (s *Store) getNodeTx(ctx context.Context, tx *sql.Tx, n *Node) error {
	return tx.QueryRowContext(ctx,
		`SELECT mac, lab_id, hostname, target_dev_id, COALESCE(wol_mac, ''), state, updated_at
		 FROM nodes WHERE mac = ?`, n.MAC).
		Scan(&n.MAC, &n.LabID, &n.Hostname, &n.TargetDevID, &n.WOLMAC, &n.State, &n.UpdatedAt)
}

// getLeaseTx loads a lease inside an open transaction.
func (s *Store) getLeaseTx(ctx context.Context, tx *sql.Tx, l *Lease) error {
	return tx.QueryRowContext(ctx,
		`SELECT token, node_mac, lab_id, COALESCE(revision_id, ''), mode, state, consumed_at, expires_at, created_at
		 FROM leases WHERE token = ?`, l.Token).
		Scan(&l.Token, &l.NodeMAC, &l.LabID, &l.RevisionID, &l.Mode, &l.State, &l.ConsumedAt, &l.ExpiresAt, &l.CreatedAt)
}
