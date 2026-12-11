// Package imaging provides the file-system-based revision storage engine
// for labmanager. Artifact blobs arrive through the streaming HTTP API and
// land in a per-task staging directory first; they are promoted into the
// immutable revision tree only when the task completes successfully.
//
// On-disk layout under the store root:
//
//	<root>/staging/<token>/            in-flight CAPTURE blobs (one dir per lease token)
//	<root>/staging/<token>/.files.json per-task file index (name, sha256, size)
//	<root>/staging/<token>/.chunks.json per-task 4 MiB chunk index (US-010,
//	                                  written while a .zst artifact streams in)
//	<root>/labs/<lab_id>/<mac_clean>/rev_<seq>/
//	                                  promoted, immutable revision directories
//
// mac_clean is the node MAC in lowercase, colon-free form (e.g.
// "de:ad:be:ef:00:01" -> "deadbeef0001").
//
// Promotion is rename-only: staging and the revision tree live under the
// same root, so every os.Rename is atomic within one filesystem. A revision
// is complete exactly when its manifest.json is present; the manifest is
// renamed into place last.
package imaging

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/svyourmom/labmanager/internal/delta"
)

const (
	// ManifestFile is the name of the manifest JSON file inside a revision
	// directory. Its presence marks a revision as fully promoted.
	ManifestFile = "manifest.json"

	// metaFile is the hidden per-task index inside a staging directory.
	// It records one FileInfo entry per successfully streamed artifact.
	metaFile = ".files.json"

	// maxNameLen bounds path components derived from client input.
	maxNameLen = 255
)

// Manifest records the files and their SHA-256 digests for a single
// revision on the imaging store. It is written atomically (as the final
// rename) at promotion time. It never contains the lease token: the file
// is served unauthenticated to LAN clients.
type Manifest struct {
	RevisionID string     `json:"revision_id"`
	NodeMAC    string     `json:"node_mac"`
	Seq        int        `json:"seq"`
	Files      []FileInfo `json:"files"`

	// Chunk indexing (US-010): fixed 4 MiB SHA-256 hashes of the
	// decompressed whole-disk image, enabling differential sync without
	// re-transferring unchanged chunks. Present only for revisions whose
	// capture (or rebuild) streamed a zstandard artifact through the
	// chunk accumulator; legacy manifests omit all three fields and delta
	// operations on them fail closed. The fields are omitempty so the
	// worker's manifest parser (which skips objects without a "name" key)
	// is unaffected.
	ChunkSize int           `json:"chunk_size,omitempty"`
	RawSize   int64         `json:"raw_size,omitempty"`
	Chunks    []delta.Chunk `json:"chunks,omitempty"`
}

// FileInfo holds the name, digest and size of a single artifact blob.
type FileInfo struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// PromotionResult is returned by Promote on success.
type PromotionResult struct {
	Manifest *Manifest
	// ManifestSHA256 is the hex SHA-256 digest of the exact manifest.json
	// bytes written to disk. Callers record it on the revision row.
	ManifestSHA256 string
}

// Store is the file-system imaging store. It is safe for concurrent use.
type Store struct {
	root string
	mu   sync.Mutex // serializes staging-directory mutations
}

// New creates a new imaging Store rooted at root, initializing the staging
// and labs directories if needed. root must be on local storage (project
// invariant 6 applies to the database; keeping images local as well avoids
// cross-filesystem renames during promotion).
func New(root string) (*Store, error) {
	if strings.TrimSpace(root) == "" {
		return nil, fmt.Errorf("imaging: empty root")
	}
	s := &Store{root: root}
	for _, dir := range []string{filepath.Join(root, "staging"), filepath.Join(root, "labs")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("imaging: create %s: %w", dir, err)
		}
	}
	return s, nil
}

// Root returns the store root directory.
func (s *Store) Root() string { return s.root }

// CleanMAC converts a MAC address in any common format (colon, hyphen, dot
// or space separated, or bare hex) to the colon-free lowercase form used in
// filesystem paths. It requires exactly 12 hex digits, mirroring the store
// package's normalization rule: anything else is rejected, never coerced.
func CleanMAC(raw string) (string, error) {
	var b strings.Builder
	b.Grow(12)
	for _, r := range strings.ToLower(strings.TrimSpace(raw)) {
		switch {
		case r >= '0' && r <= '9', r >= 'a' && r <= 'f':
			b.WriteRune(r)
		case r == ':', r == '-', r == '.', r == ' ':
			// separator: ignored
		default:
			return "", fmt.Errorf("imaging: invalid MAC %q", raw)
		}
	}
	hexDigits := b.String()
	if len(hexDigits) != 12 {
		return "", fmt.Errorf("imaging: invalid MAC %q: got %d hex digits, want 12", raw, len(hexDigits))
	}
	return hexDigits, nil
}

// validToken reports whether tok is safe to use as a staging directory
// name. Lease tokens are UUIDs; this is defense in depth for the header
// supplied value (the store lookup already rejects unknown tokens).
func validToken(tok string) bool {
	if tok == "" || len(tok) > maxNameLen {
		return false
	}
	for _, r := range tok {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9',
			r == '-', r == '_':
		default:
			return false
		}
	}
	return true
}

// validName reports whether name is safe as a staging/revision file name:
// a single path component, not hidden, not reserved. The reserved set
// protects the revision index (manifest.json) and the staging meta file
// from being overwritten by a staged artifact blob.
func validName(name string) bool {
	if name == "" || len(name) > maxNameLen {
		return false
	}
	if name[0] == '.' { // blocks "." , ".." and the hidden meta file
		return false
	}
	if strings.ContainsAny(name, `/\`) || strings.ContainsRune(name, 0) {
		return false
	}
	switch name {
	case ManifestFile, "files.json":
		return false
	}
	return true
}

// serveName validates a file name requested through the artifact API. It
// blocks traversal and hidden files but deliberately allows manifest.json:
// the revision index must be servable even though staging may never write
// a blob under that name.
func serveName(name string) bool {
	if name == "" || len(name) > maxNameLen {
		return false
	}
	if name[0] == '.' || name == "." || name == ".." {
		return false
	}
	return !strings.ContainsAny(name, `/\`) && !strings.ContainsRune(name, 0)
}

// validComponent reports whether s is safe as a lab id or revision path
// component sourced from the database.
func validComponent(s string) bool {
	if s == "" || len(s) > maxNameLen || s == "." || s == ".." {
		return false
	}
	return !strings.ContainsAny(s, `/\`) && !strings.ContainsRune(s, 0)
}

func (s *Store) stagingDir(token string) string {
	return filepath.Join(s.root, "staging", token)
}

func (s *Store) metaPath(token string) string {
	return filepath.Join(s.stagingDir(token), metaFile)
}

// RevisionDir returns the promotion target directory for a revision. All
// inputs are validated; the result is guaranteed to stay under <root>/labs.
func (s *Store) RevisionDir(labID, nodeMAC string, seq int) (string, error) {
	if !validComponent(labID) {
		return "", fmt.Errorf("imaging: invalid lab id %q", labID)
	}
	if seq < 1 {
		return "", fmt.Errorf("imaging: invalid revision seq %d", seq)
	}
	macClean, err := CleanMAC(nodeMAC)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.root, "labs", labID, macClean, fmt.Sprintf("rev_%d", seq)), nil
}

// RecordStream appends (or replaces, by name) one FileInfo entry in the
// staging token's .files.json index. The index is rewritten atomically
// (temp file + rename) so a crash never leaves a half-written index.
func (s *Store) RecordStream(token string, info FileInfo) error {
	if !validToken(token) {
		return fmt.Errorf("imaging: invalid token")
	}
	if !validName(info.Name) {
		return fmt.Errorf("imaging: invalid artifact name %q", info.Name)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	files, err := s.readMetaLocked(token)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	replaced := false
	for i := range files {
		if files[i].Name == info.Name {
			files[i] = info
			replaced = true
			break
		}
	}
	if !replaced {
		files = append(files, info)
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })

	data, err := json.MarshalIndent(files, "", "  ")
	if err != nil {
		return fmt.Errorf("imaging: marshal file index: %w", err)
	}
	dir := s.stagingDir(token)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("imaging: create staging dir: %w", err)
	}
	tmp := s.metaPath(token) + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("imaging: write file index: %w", err)
	}
	if err := os.Rename(tmp, s.metaPath(token)); err != nil {
		return fmt.Errorf("imaging: rename file index: %w", err)
	}
	return nil
}

// Files returns the staged file index for a token. It returns an error
// wrapping os.ErrNotExist when the token has no staging area (or no
// successful stream yet).
func (s *Store) Files(token string) ([]FileInfo, error) {
	if !validToken(token) {
		return nil, fmt.Errorf("imaging: invalid token")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.readMetaLocked(token)
}

// readMetaLocked reads and parses .files.json. Callers must hold s.mu.
func (s *Store) readMetaLocked(token string) ([]FileInfo, error) {
	data, err := os.ReadFile(s.metaPath(token))
	if err != nil {
		return nil, err
	}
	var files []FileInfo
	if err := json.Unmarshal(data, &files); err != nil {
		return nil, fmt.Errorf("imaging: parse file index: %w", err)
	}
	return files, nil
}

// PurgeStaging removes the entire staging directory for a token. It is a
// no-op when the token has no staging area. Any stream failure (checksum
// mismatch, premature disconnect, index error) purges the whole token:
// the worker must re-stream every artifact, which keeps the fail-closed
// invariant simple — a revision is promoted only from a fully re-streamed
// staging set.
func (s *Store) PurgeStaging(token string) error {
	if !validToken(token) {
		return fmt.Errorf("imaging: invalid token")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.RemoveAll(s.stagingDir(token)); err != nil {
		return fmt.Errorf("imaging: purge staging: %w", err)
	}
	return nil
}

// StagingPath returns the staging file path for an artifact blob. The
// caller owns the file lifecycle; the path is validated to stay inside
// <root>/staging/<token>/.
func (s *Store) StagingPath(token, name string) (string, error) {
	if !validToken(token) {
		return "", fmt.Errorf("imaging: invalid token")
	}
	if !validName(name) {
		return "", fmt.Errorf("imaging: invalid artifact name %q", name)
	}
	return filepath.Join(s.stagingDir(token), name), nil
}

// Promote finalizes a completed CAPTURE task: every file in the token's
// index is renamed from the staging directory into
// <root>/labs/<lab>/<mac_clean>/rev_<seq>/, then manifest.json (listing
// the server-computed SHA-256 digest and size of each file) is written and
// renamed into place last, and the staging directory is removed. When the
// staging directory carries a chunk sidecar (US-010, written by the stream
// handler for .zst artifacts), its validated chunk map is embedded in the
// manifest before the manifest digest is computed.
//
// Promotion is atomic per file (same-filesystem rename). On any failure the
// staging directory is preserved for forensics and a partially populated
// revision directory is removed, so a revision is either fully promoted or
// absent. The manifest never contains the lease token.
func (s *Store) Promote(token, revisionID, labID, nodeMAC string, seq int) (*PromotionResult, error) {
	if !validToken(token) {
		return nil, fmt.Errorf("imaging: invalid token")
	}
	if revisionID == "" {
		return nil, fmt.Errorf("imaging: empty revision id")
	}
	destDir, err := s.RevisionDir(labID, nodeMAC, seq)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	files, err := s.readMetaLocked(token)
	if err != nil {
		return nil, fmt.Errorf("imaging: no staged files for token: %w", err)
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("imaging: no staged files for token")
	}

	// US-010: if the stream handler recorded a chunk index for this token
	// (it does for every .zst artifact), load and validate it now — before
	// any mutation — and embed it in the manifest. A corrupt sidecar fails
	// the promotion closed rather than sealing a revision whose chunk map
	// cannot be trusted. The sidecar is hidden, so it is never renamed into
	// the revision directory; staging removal consumes it.
	staging := s.stagingDir(token)
	sidecar, err := delta.ReadSidecar(staging)
	if err != nil {
		return nil, fmt.Errorf("imaging: %w", err)
	}
	if sidecar != nil {
		if err := sidecar.Validate(); err != nil {
			return nil, fmt.Errorf("imaging: %w", err)
		}
	}

	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return nil, fmt.Errorf("imaging: create revision dir: %w", err)
	}

	// Rename data files first; the manifest goes last so its presence is
	// the completion marker for readers.
	for _, fi := range files {
		src := filepath.Join(staging, fi.Name)
		if _, err := os.Stat(src); err != nil {
			s.rollbackPromotion(destDir)
			return nil, fmt.Errorf("imaging: staged file %q missing: %w", fi.Name, err)
		}
		dst := filepath.Join(destDir, fi.Name)
		if err := os.Rename(src, dst); err != nil {
			s.rollbackPromotion(destDir)
			return nil, fmt.Errorf("imaging: promote %q: %w", fi.Name, err)
		}
	}

	manifest := Manifest{
		RevisionID: revisionID,
		NodeMAC:    nodeMAC,
		Seq:        seq,
		Files:      files,
	}
	if sidecar != nil {
		manifest.ChunkSize = sidecar.ChunkSize
		manifest.RawSize = sidecar.RawSize
		manifest.Chunks = sidecar.Chunks
	}
	manifestData, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		s.rollbackPromotion(destDir)
		return nil, fmt.Errorf("imaging: marshal manifest: %w", err)
	}
	manifestData = append(manifestData, '\n')

	tmp := filepath.Join(staging, ManifestFile+".tmp")
	if err := os.WriteFile(tmp, manifestData, 0o644); err != nil {
		s.rollbackPromotion(destDir)
		return nil, fmt.Errorf("imaging: write manifest: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(destDir, ManifestFile)); err != nil {
		s.rollbackPromotion(destDir)
		return nil, fmt.Errorf("imaging: promote manifest: %w", err)
	}

	// Best-effort durability: flush the revision directory entry.
	fsyncDir(destDir)

	// Staging is fully consumed; drop it.
	if err := os.RemoveAll(staging); err != nil {
		return nil, fmt.Errorf("imaging: remove staging: %w", err)
	}

	sum := sha256.Sum256(manifestData)
	return &PromotionResult{
		Manifest:       &manifest,
		ManifestSHA256: hex.EncodeToString(sum[:]),
	}, nil
}

// rollbackPromotion removes a partially populated revision directory after
// a failed promotion. Staging is deliberately preserved for forensics.
func (s *Store) rollbackPromotion(destDir string) {
	_ = os.RemoveAll(destDir)
	fsyncDir(filepath.Dir(destDir))
}

// fsyncDir flushes a directory's entries; failures (unsupported on some
// filesystems) are ignored — renames are already atomic without it.
func fsyncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

// ReadManifest parses the manifest.json of a promoted revision directory.
func ReadManifest(revDir string) (*Manifest, error) {
	data, err := os.ReadFile(filepath.Join(revDir, ManifestFile))
	if err != nil {
		return nil, fmt.Errorf("imaging: read manifest: %w", err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("imaging: parse manifest: %w", err)
	}
	return &m, nil
}
