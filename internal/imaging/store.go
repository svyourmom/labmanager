// Package imaging provides the file-system-based revision storage engine
// for labmanager. Partition blobs are written to an atomic staging directory
// first, then promoted into a revision path when all files are received and
// a manifest is committed.
package imaging

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// ManifestFile is the name of the manifest JSON file on disk.
const ManifestFile = "manifest.json"

// Manifest records the files and their SHA-256 digests for a single
// revision on the imaging store. It is written atomically at promotion
// time.
type Manifest struct {
	RevisionID string     `json:"revision_id"`
	NodeMAC    string     `json:"node_mac"`
	Seq        int        `json:"seq"`
	Files      []FileInfo `json:"files"`
}

// FileInfo holds the name, digest and size of a single partition blob.
type FileInfo struct {
	Name   string `json:"name"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// Writer is the interface for pushing a partition blob into an active
// staging directory during a CAPTURE task.
type Writer interface {
	// OpenStaging creates (if needed) and returns a Writer for a file
	// inside the staging area identified by token. The caller writes the
	// partition blob and then calls Close.
	OpenStaging(token, fileName string) (FileWriter, error)
}

// FileWriter is the write-end of a staging file. The caller writes the
// partition bytes and then calls Close to finalise the file.
type FileWriter interface {
	io.Writer
	// Hash returns the running SHA-256 digest accumulated during writes.
	Hash() hash.Hash
	// FilePath returns the absolute path on disk of the staging file.
	FilePath() string
	Close() error
}

// Store is the file-system imaging store. It manages two top-level
// directories under a root path:
//
//	<root>/staging/<token>/  — atomic write buffer (one per active task)
//	<root>/labs/<lab>/<mac_clean>/rev_<seq>/  — promotion target
//
// mac_clean is the colon-free representation of the node's MAC address.
type Store struct {
	root string
	mu   sync.Mutex // protects all filesystem mutations
}

// New creates a new imaging Store rooted at root. It initialises the
// staging and labs directories if they do not exist and returns a valid
// store. The root must be on local storage.
func New(root string) (*Store, error) {
	s := &Store{
		root: root,
	}
	if err := os.MkdirAll(filepath.Join(root, "staging"), 0755); err != nil {
		return nil, fmt.Errorf("imaging: create staging dir: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "labs"), 0755); err != nil {
		return nil, fmt.Errorf("imaging: create labs dir: %w", err)
	}
	return s, nil
}

func (s *Store) stagingDir(token string) string {
	return filepath.Join(s.root, "staging", token)
}

func (s *Store) servingDir(token string) string {
	return filepath.Join(s.stagingDir(token), "files")
}

func (s *Store) stagingFile(token, fileName string) string {
	return filepath.Join(s.servingDir(token), fileName)
}

func (s *Store) revDir(labID, nodeMAC, macClean string, seq int) string {
	return filepath.Join(s.root, "labs", labID, macClean, fmt.Sprintf("rev_%d", seq))
}

// RevDir returns the promotion path for a revision (exported for
// HTTP handler use).
func (s *Store) RevDir(labID, nodeMAC, macClean string, seq int) string {
	return s.revDir(labID, nodeMAC, macClean, seq)
}

// OpenStaging creates (if needed) and returns a FileWriter for a file
// inside the staging area identified by token. The caller writes the
// partition blob and then calls Close.
func (s *Store) OpenStaging(token, fileName string) (FileWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !isValidFileName(fileName) {
		return nil, fmt.Errorf("imaging: invalid file name %q", fileName)
	}

	dir := s.servingDir(token)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("imaging: create staging file dir: %w", err)
	}

	fullPath := s.stagingFile(token, fileName)
	fh, err := os.OpenFile(fullPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	if err != nil {
		return nil, fmt.Errorf("imaging: open staging file: %w", err)
	}

	h := sha256.New()

	return &stagedFile{
		file:   fh,
		hash:   h,
		path:   fullPath,
		name:   fileName,
		token:  token,
		stager: s,
	}, nil
}

// stagedFile is the FileWriter implementation for a staging file.
type stagedFile struct {
	file   *os.File
	hash   hash.Hash
	path   string
	name   string
	token  string
	stager *Store
}

func (f *stagedFile) Write(p []byte) (int, error) {
	return f.file.Write(p)
}

func (f *stagedFile) Hash() hash.Hash {
	return f.hash
}

func (f *stagedFile) FilePath() string {
	return f.path
}

func (f *stagedFile) Close() error {
	return f.file.Close()
}

// isValidFileName checks that a file name is safe for the imaging store:
// non-empty, no path separators, no leading dot, and reasonable length.
func isValidFileName(name string) bool {
	if name == "" || len(name) > 255 {
		return false
	}
	if name[0] == '.' {
		return false
	}
	if strings.Contains(name, "/") || strings.Contains(name, "\\") {
		return false
	}
	return true
}

// NormaliseMAC returns the colon-free form of a MAC address for use in
// filesystem paths.
func NormaliseMAC(mac string) string {
	return strings.ReplaceAll(mac, ":", "")
}

// revisionSeq returns the next sequence number for a node by scanning
// existing rev_ prefixes in the mac_clean directory. Returns 1 if none
// exist.
func (s *Store) revisionSeq(labID, macClean string) (int, error) {
	base := filepath.Join(s.root, "labs", labID, macClean)
	entries, err := os.ReadDir(base)
	if err != nil && !os.IsNotExist(err) {
		return 0, fmt.Errorf("imaging: read revision dir: %w", err)
	}
	maxSeq := 0
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		if !strings.HasPrefix(e.Name(), "rev_") {
			continue
		}
		var seq int
		if n, err := fmt.Sscanf(e.Name(), "rev_%d", &seq); err == nil && n == 1 && seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq + 1, nil
}

// PromotionResult holds the metadata of a successfully promoted revision.
type PromotionResult struct {
	RevisionID string
	Seq        int
	Manifest   *Manifest
}

// CompleteTask finalises a staging directory: validates all files against
// the supplied manifest (if any), computes SHA-256 digests, promotes the
// files to the revision directory, writes manifest.json, and cleans up
// the staging area. If sha256Manifest is non-empty it is used to validate
// the set of file digests: if the computed combined digest disagrees,
// staging is cleaned and an error is returned.
func (s *Store) CompleteTask(token string, labID, nodeMAC string, seq int, sha256Manifest string) (*PromotionResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	stagingDir := s.stagingDir(token)
	filesDir := s.servingDir(token)

	// Gather all staged files.
	entries, err := os.ReadDir(filesDir)
	if err != nil {
		return nil, fmt.Errorf("imaging: read staged files: %w", err)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("imaging: no files staged for token %s", token)
	}

	manifest := Manifest{
		RevisionID: token,
		NodeMAC:    nodeMAC,
		Seq:        seq,
	}

	macClean := NormaliseMAC(nodeMAC)
	destDir := s.revDir(labID, nodeMAC, macClean, seq)

	// Process each file: compute SHA-256, collect manifest info.
	manifestFiles := make([]FileInfo, 0, len(entries))
	combined := sha256.New()

	for _, e := range entries {
		if e.IsDir() || e.Name() == ManifestFile {
			continue
		}
		filePath := filepath.Join(filesDir, e.Name())
		data, err := os.ReadFile(filePath)
		if err != nil {
			return nil, fmt.Errorf("imaging: read staged file %s: %w", e.Name(), err)
		}

		h := sha256.Sum256(data)
		digest := h[:]
		combined.Write(digest)

		manifestFiles = append(manifestFiles, FileInfo{
			Name:   e.Name(),
			SHA256: hex.EncodeToString(digest),
			Size:   int64(len(data)),
		})

		// Move file to destination (atomic rename).
		destPath := filepath.Join(destDir, e.Name())
		if err := os.MkdirAll(filepath.Dir(destPath), 0755); err != nil {
			_ = removeStaging(stagingDir)
			return nil, fmt.Errorf("imaging: create dest dir: %w", err)
		}
		if err := os.Rename(filePath, destPath); err != nil {
			_ = removeStaging(stagingDir)
			return nil, fmt.Errorf("imaging: promote file %s: %w", e.Name(), err)
		}
	}

	// Sort manifest files by name for deterministic ordering.
	sort.Slice(manifestFiles, func(i, j int) bool {
		return manifestFiles[i].Name < manifestFiles[j].Name
	})
	manifest.Files = manifestFiles

	// Validate the sha256Manifest if provided.
	if sha256Manifest != "" {
		computed := hex.EncodeToString(combined.Sum(nil))
		if computed != sha256Manifest {
			// Digest mismatch — clean staging and reject.
			_ = removeStaging(stagingDir)
			return nil, fmt.Errorf(
				"imaging: manifest digest mismatch: got %s, want %s",
				computed, sha256Manifest,
			)
		}
	}

	// Write manifest.json atomically (write + rename).
	manifestData, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		_ = removeStaging(stagingDir)
		return nil, fmt.Errorf("imaging: marshal manifest: %w", err)
	}

	manifestPath := filepath.Join(destDir, ManifestFile)
	tmpManifest := manifestPath + ".tmp"
	if err := os.WriteFile(tmpManifest, manifestData, 0644); err != nil {
		_ = removeStaging(stagingDir)
		return nil, fmt.Errorf("imaging: write manifest tmp: %w", err)
	}
	if err := os.Rename(tmpManifest, manifestPath); err != nil {
		_ = removeStaging(stagingDir)
		return nil, fmt.Errorf("imaging: promote manifest: %w", err)
	}

	// Clean up staging directory.
	_ = removeStaging(stagingDir)

	return &PromotionResult{
		RevisionID: token,
		Seq:        seq,
		Manifest:   &manifest,
	}, nil
}

// RemoveStaging removes the staging directory for a token, cleaning up
// in-progress writes on task failure.
func (s *Store) RemoveStaging(token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return removeStaging(s.stagingDir(token))
}

func removeStaging(path string) error {
	if path == "" {
		return nil
	}
	return os.RemoveAll(path)
}

// ServeManifest reads and returns the manifest.json for a revision directory.
func (s *Store) ServeManifest(revDir string) (*Manifest, error) {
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

// ServeFile opens a file from a revision directory for streaming.
func (s *Store) ServeFile(revDir, fileName string) (io.ReadCloser, error) {
	if !isValidFileName(fileName) {
		return nil, fmt.Errorf("imaging: invalid file name %q", fileName)
	}
	path := filepath.Join(revDir, fileName)
	return os.Open(path)
}

// RevisionSeq returns the next sequence number for a node, scanning
// existing rev_ prefixes in the mac_clean directory. Returns 1 if none
// exist. Exported for use by the store layer.
func (s *Store) RevisionSeq(labID, macClean string) (int, error) {
	return s.revisionSeq(labID, macClean)
}

// Now returns the current time — overridden in tests for determinism.
var Now = time.Now

// now returns the current UTC time.
func now() time.Time { return Now().UTC() }
