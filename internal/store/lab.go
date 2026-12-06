package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Node states (nodes.state CHECK constraint).
const (
	StateIdle         = "IDLE"
	StateArmedCapture = "ARMED_CAPTURE"
	StateArmedDeploy  = "ARMED_DEPLOY"
	StateStreaming    = "STREAMING"
	StateErrorHalt    = "ERROR_HALT"
)

// Lease modes and states (leases.mode / leases.state CHECK constraints).
const (
	ModeCapture = "CAPTURE"
	ModeDeploy  = "DEPLOY"

	LeasePending   = "PENDING"
	LeaseConsumed  = "CONSUMED"
	LeaseCompleted = "COMPLETED"
	LeaseExpired   = "EXPIRED"
	LeaseFailed    = "FAILED"
)

// Lab is a declarative group of nodes.
type Lab struct {
	ID          string
	Name        string
	Description string
	CreatedAt   time.Time
}

// Node is a registered physical host, keyed 1:1 by normalized MAC.
type Node struct {
	MAC         string
	LabID       string
	Hostname    string
	TargetDevID string
	WOLMAC      string // may be empty
	State       string
	UpdatedAt   time.Time
}

// Revision is an immutable per-node disk image snapshot.
type Revision struct {
	ID             string
	LabID          string
	NodeMAC        string
	Seq            int
	SHA256Manifest string
	CreatedAt      time.Time
}

// Lease is a single-use task token (invariant: one-shot consumption).
type Lease struct {
	Token      string
	NodeMAC    string
	LabID      string
	RevisionID string // may be empty for CAPTURE leases
	Mode       string
	State      string
	ConsumedAt sql.NullTime
	ExpiresAt  time.Time
	CreatedAt  time.Time
}

// CreateLab inserts a lab and returns it.
func (s *Store) CreateLab(ctx context.Context, id, name, description string) (*Lab, error) {
	lab := &Lab{ID: id, Name: name, Description: description}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO labs (id, name, description) VALUES (?, ?, ?)`,
		id, name, description)
	if err != nil {
		return nil, fmt.Errorf("store: create lab: %w", err)
	}
	if err := s.getLab(ctx, lab); err != nil {
		return nil, err
	}
	return lab, nil
}

func (s *Store) getLab(ctx context.Context, lab *Lab) error {
	err := s.db.QueryRowContext(ctx,
		`SELECT id, name, description, created_at FROM labs WHERE id = ?`, lab.ID).
		Scan(&lab.ID, &lab.Name, &lab.Description, &lab.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: lab %s", ErrNotFound, lab.ID)
	}
	return err
}

// GetLab returns the lab with the given id.
func (s *Store) GetLab(ctx context.Context, id string) (*Lab, error) {
	lab := &Lab{ID: id}
	if err := s.getLab(ctx, lab); err != nil {
		return nil, err
	}
	return lab, nil
}

// ListLabs returns all labs ordered by id.
func (s *Store) ListLabs(ctx context.Context) ([]*Lab, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name, description, created_at FROM labs ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("store: list labs: %w", err)
	}
	defer rows.Close()
	var labs []*Lab
	for rows.Next() {
		l := &Lab{}
		if err := rows.Scan(&l.ID, &l.Name, &l.Description, &l.CreatedAt); err != nil {
			return nil, err
		}
		labs = append(labs, l)
	}
	return labs, rows.Err()
}

// DeleteLab removes a lab. It fails if any node or revision still references
// it (FK ON DELETE RESTRICT).
func (s *Store) DeleteLab(ctx context.Context, id string) error {
	res, err := s.db.ExecContext(ctx, `DELETE FROM labs WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("store: delete lab: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: lab %s", ErrNotFound, id)
	}
	return nil
}
