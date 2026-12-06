package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// CreateRevision records a new immutable revision for a node. Seq is
// assigned as max(seq)+1 for that node inside the same transaction, so
// callers never compute it. The revision id is a fresh UUID v4.
func (s *Store) CreateRevision(ctx context.Context, labID, nodeMAC, sha256Manifest string) (*Revision, error) {
	mac, err := NormalizeMAC(nodeMAC)
	if err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("store: begin revision tx: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // rollback after commit is a no-op

	var seq int
	err = tx.QueryRowContext(ctx,
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM revisions WHERE node_mac = ?`, mac).Scan(&seq)
	if err != nil {
		return nil, fmt.Errorf("store: next revision seq: %w", err)
	}
	id, err := newUUID()
	if err != nil {
		return nil, err
	}
	r := &Revision{ID: id, LabID: labID, NodeMAC: mac, Seq: seq, SHA256Manifest: sha256Manifest}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO revisions (id, lab_id, node_mac, seq, sha256_manifest) VALUES (?, ?, ?, ?, ?)`,
		r.ID, r.LabID, r.NodeMAC, r.Seq, r.SHA256Manifest)
	if err != nil {
		return nil, fmt.Errorf("store: insert revision: %w", err)
	}
	if err := tx.QueryRowContext(ctx,
		`SELECT created_at FROM revisions WHERE id = ?`, r.ID).Scan(&r.CreatedAt); err != nil {
		return nil, fmt.Errorf("store: read back revision: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("store: commit revision: %w", err)
	}
	return r, nil
}

// GetRevision returns a revision by id.
func (s *Store) GetRevision(ctx context.Context, id string) (*Revision, error) {
	r := &Revision{ID: id}
	err := s.db.QueryRowContext(ctx,
		`SELECT id, lab_id, node_mac, seq, sha256_manifest, created_at FROM revisions WHERE id = ?`, id).
		Scan(&r.ID, &r.LabID, &r.NodeMAC, &r.Seq, &r.SHA256Manifest, &r.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: revision %s", ErrNotFound, id)
	}
	return r, err
}

// LatestRevision returns the newest revision for a node (highest seq), or
// ErrNotFound if the node has no revisions.
func (s *Store) LatestRevision(ctx context.Context, rawMAC string) (*Revision, error) {
	mac, err := NormalizeMAC(rawMAC)
	if err != nil {
		return nil, err
	}
	r := &Revision{}
	err = s.db.QueryRowContext(ctx,
		`SELECT id, lab_id, node_mac, seq, sha256_manifest, created_at
		 FROM revisions WHERE node_mac = ? ORDER BY seq DESC LIMIT 1`, mac).
		Scan(&r.ID, &r.LabID, &r.NodeMAC, &r.Seq, &r.SHA256Manifest, &r.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: revisions for node %s", ErrNotFound, mac)
	}
	return r, err
}

// ListRevisions returns revisions for a node ordered by seq ascending.
func (s *Store) ListRevisions(ctx context.Context, rawMAC string) ([]*Revision, error) {
	mac, err := NormalizeMAC(rawMAC)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, lab_id, node_mac, seq, sha256_manifest, created_at
		 FROM revisions WHERE node_mac = ? ORDER BY seq ASC`, mac)
	if err != nil {
		return nil, fmt.Errorf("store: list revisions: %w", err)
	}
	defer rows.Close()
	var revs []*Revision
	for rows.Next() {
		r := &Revision{}
		if err := rows.Scan(&r.ID, &r.LabID, &r.NodeMAC, &r.Seq, &r.SHA256Manifest, &r.CreatedAt); err != nil {
			return nil, err
		}
		revs = append(revs, r)
	}
	return revs, rows.Err()
}

// SetRevisionManifest records the SHA-256 digest of a revision's
// manifest.json on the revision row. US-004: the digest is server-computed
// at staging-promotion time, after the revision row is committed, so this
// is a separate update. Returns ErrNotFound for an unknown revision id.
func (s *Store) SetRevisionManifest(ctx context.Context, revisionID, sha256 string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE revisions SET sha256_manifest = ? WHERE id = ?`, sha256, revisionID)
	if err != nil {
		return fmt.Errorf("store: set revision manifest: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: revision %s", ErrNotFound, revisionID)
	}
	return nil
}
