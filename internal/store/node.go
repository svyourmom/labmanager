package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// RegisterNode inserts a node. The MAC is normalized (and validated) before
// persistence; wolMac may be empty. Initial state is always IDLE — arming is
// a separate, explicit state transition.
func (s *Store) RegisterNode(ctx context.Context, labID, rawMAC, hostname, targetDevID, wolMAC string) (*Node, error) {
	mac, err := NormalizeMAC(rawMAC)
	if err != nil {
		return nil, err
	}
	n := &Node{
		MAC:         mac,
		LabID:       labID,
		Hostname:    hostname,
		TargetDevID: targetDevID,
		WOLMAC:      wolMAC,
		State:       StateIdle,
	}
	if wolMAC != "" {
		if n.WOLMAC, err = NormalizeMAC(wolMAC); err != nil {
			return nil, fmt.Errorf("store: invalid WoL MAC: %w", err)
		}
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO nodes (mac, lab_id, hostname, target_dev_id, wol_mac, state)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		n.MAC, n.LabID, n.Hostname, n.TargetDevID, n.WOLMAC, n.State)
	if err != nil {
		return nil, fmt.Errorf("store: register node: %w", err)
	}
	if err := s.getNode(ctx, n); err != nil {
		return nil, err
	}
	return n, nil
}

func (s *Store) getNode(ctx context.Context, n *Node) error {
	err := s.db.QueryRowContext(ctx,
		`SELECT mac, lab_id, hostname, target_dev_id, COALESCE(wol_mac, ''), state, updated_at
		 FROM nodes WHERE mac = ?`, n.MAC).
		Scan(&n.MAC, &n.LabID, &n.Hostname, &n.TargetDevID, &n.WOLMAC, &n.State, &n.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: node %s", ErrNotFound, n.MAC)
	}
	return err
}

// GetNode returns the node with the given MAC. The MAC is normalized before
// lookup.
func (s *Store) GetNode(ctx context.Context, rawMAC string) (*Node, error) {
	mac, err := NormalizeMAC(rawMAC)
	if err != nil {
		return nil, err
	}
	n := &Node{MAC: mac}
	if err := s.getNode(ctx, n); err != nil {
		return nil, err
	}
	return n, nil
}

// ListNodes returns nodes in a lab (labID == "" means all labs), ordered by
// MAC.
func (s *Store) ListNodes(ctx context.Context, labID string) ([]*Node, error) {
	q := `SELECT mac, lab_id, hostname, target_dev_id, COALESCE(wol_mac, ''), state, updated_at FROM nodes`
	var args []any
	if labID != "" {
		q += ` WHERE lab_id = ?`
		args = append(args, labID)
	}
	q += ` ORDER BY mac`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("store: list nodes: %w", err)
	}
	defer rows.Close()
	var nodes []*Node
	for rows.Next() {
		n := &Node{}
		if err := rows.Scan(&n.MAC, &n.LabID, &n.Hostname, &n.TargetDevID, &n.WOLMAC, &n.State, &n.UpdatedAt); err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
	return nodes, rows.Err()
}

// validNodeState guards against typos bypassing the SQL CHECK constraint.
func validNodeState(state string) bool {
	switch state {
	case StateIdle, StateArmedCapture, StateArmedDeploy, StateStreaming, StateErrorHalt:
		return true
	}
	return false
}

// UpdateNodeState transitions a node's state. Unknown target states are
// rejected before hitting the database.
func (s *Store) UpdateNodeState(ctx context.Context, rawMAC, state string) error {
	if !validNodeState(state) {
		return fmt.Errorf("store: invalid node state %q", state)
	}
	mac, err := NormalizeMAC(rawMAC)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE nodes SET state = ?, updated_at = CURRENT_TIMESTAMP WHERE mac = ?`,
		state, mac)
	if err != nil {
		return fmt.Errorf("store: update node state: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: node %s", ErrNotFound, mac)
	}
	return nil
}
