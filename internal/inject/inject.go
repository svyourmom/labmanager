// Package inject implements offline image patching (US-009): an operator
// hands labmanagerd a local file plus a destination path inside a node's
// disk image, and labmanagerd clones the node's latest revision into a
// staging workspace, mounts the disk image, copies the file to the
// destination preserving the source file's permission bits, unmounts,
// recomputes the artifact digest, writes a fresh manifest.json, and seals
// the result as a new immutable revision rev_<seq+1>.
//
// The pipeline is backend-agnostic through the Mounter/View interfaces:
// production uses real kernel loop mounts (LoopMounter), while tests and
// offline harnesses without /dev/loop* use the userspace FixtureMounter
// backed by go-diskfs (PRD.json US-009 AC5).
//
// Fail-closed rules:
//
//   - The source revision must carry a manifest.json that lists the
//     whole-disk artifact; pre-manifest revisions are rejected.
//   - The source artifact digest is verified against the manifest before
//     anything is mutated.
//   - The destination must be an absolute in-image path with no ".."
//     component, and its parent directory must already exist (no silent
//     mkdir).
//   - Any failure before the revision row is created leaves no trace; a
//     failure after it leaves the row non-deployable (empty
//     sha256_manifest), never half-deployable.
package inject

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/svyourmom/labmanager/internal/delta"
	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/store"
)

// ArtifactFile is the name of the whole-disk artifact inside every revision
// directory (worker/SPEC.md: a revision is a single disk.img.zst).
const ArtifactFile = "disk.img.zst"

// rawImageName is the staging name of the decompressed whole-disk image.
const rawImageName = "disk.img"

// Store is the narrow set of database methods Inject needs. The concrete
// *store.Store satisfies it.
type Store interface {
	GetNode(ctx context.Context, rawMAC string) (*store.Node, error)
	LatestRevision(ctx context.Context, rawMAC string) (*store.Revision, error)
	CreateRevision(ctx context.Context, labID, nodeMAC, sha256Manifest string) (*store.Revision, error)
	SetRevisionManifest(ctx context.Context, revisionID, sha256 string) error
}

// View is a writable view of the filesystem inside a mounted disk image,
// rooted at the filesystem's "/". Names are absolute slash paths
// (e.g. "/etc/hosts"). The pipeline uses a view in the order Stat, then
// WriteFile, then Close.
type View interface {
	// Stat returns file information for name.
	Stat(name string) (fs.FileInfo, error)
	// WriteFile streams r into name, creating or replacing it, and sets the
	// file's permission bits to perm. It returns the number of bytes written.
	WriteFile(name string, r io.Reader, perm fs.FileMode) (int64, error)
	// Close flushes pending writes and detaches the view. It is idempotent.
	Close() error
}

// Mounter attaches a whole-disk image file and returns a writable View of
// its first mountable filesystem.
type Mounter interface {
	Mount(ctx context.Context, diskImg string) (View, error)
}

// Request describes one offline injection.
type Request struct {
	LabID   string      // lab the node belongs to
	MAC     string      // node MAC (any common format)
	Dest    string      // absolute destination path inside the mounted filesystem
	Src     io.Reader   // the file content to inject (streamed)
	SrcMode fs.FileMode // permission bits to set on Dest (the source file's mode)
}

// Result describes the revision produced by Inject. It doubles as the wire
// shape of POST /api/v1/admin/inject.
type Result struct {
	LabID          string           `json:"lab_id"`
	NodeMAC        string           `json:"node_mac"`
	RevisionID     string           `json:"revision_id"`
	RevisionSeq    int              `json:"revision_seq"`
	Dest           string           `json:"dest"`
	Artifact       imaging.FileInfo `json:"artifact"`
	ManifestSHA256 string           `json:"manifest_sha256"`
}

// Service performs injections. A single mutex serializes the whole
// pipeline: two concurrent injections of the same node would otherwise race
// on seq assignment (store.CreateRevision computes max(seq)+1, which is
// only sequential under serialization).
type Service struct {
	img     *imaging.Store
	db      Store
	mounter Mounter
	mu      sync.Mutex
}

// New creates an injection Service. img is the imaging store root, db the
// database facade, mounter the filesystem backend (LoopMounter in
// production, FixtureMounter in harnesses).
func New(img *imaging.Store, db Store, mounter Mounter) *Service {
	return &Service{img: img, db: db, mounter: mounter}
}

// Inject clones the node's latest revision, patches the file into it, and
// seals the patched disk as revision seq+1. On success the staging area is
// gone and the new revision is fully promoted (manifest present, digest
// recorded). See the package doc for the fail-closed rules.
func (svc *Service) Inject(ctx context.Context, req Request) (*Result, error) {
	svc.mu.Lock()
	defer svc.mu.Unlock()

	dest, err := validateDest(req.Dest)
	if err != nil {
		return nil, err
	}

	node, err := svc.db.GetNode(ctx, req.MAC)
	if err != nil {
		return nil, fmt.Errorf("inject: %w", err)
	}
	if node.LabID != req.LabID {
		return nil, fmt.Errorf("inject: node %s belongs to lab %q, not %q", node.MAC, node.LabID, req.LabID)
	}

	rev, err := svc.db.LatestRevision(ctx, node.MAC)
	if err != nil {
		return nil, fmt.Errorf("inject: %w", err)
	}
	if rev.LabID != req.LabID {
		return nil, fmt.Errorf("inject: latest revision of %s belongs to lab %q, not %q", node.MAC, rev.LabID, req.LabID)
	}

	// The source revision must be a fully promoted, manifest-listed disk.
	srcDir, err := svc.img.RevisionDir(rev.LabID, rev.NodeMAC, rev.Seq)
	if err != nil {
		return nil, err
	}
	srcManifest, err := imaging.ReadManifest(srcDir)
	if err != nil {
		return nil, fmt.Errorf("inject: source revision rev_%d has no usable manifest: %w", rev.Seq, err)
	}
	var wantSHA string
	haveArtifact := false
	for _, fi := range srcManifest.Files {
		if fi.Name == ArtifactFile {
			wantSHA = fi.SHA256
			haveArtifact = true
		}
	}
	if !haveArtifact {
		return nil, fmt.Errorf("inject: source revision manifest lists no %s", ArtifactFile)
	}

	// Staging workspace under the imaging store's staging root: same
	// filesystem as the revision tree, so the final promote is rename-only.
	token, err := newToken()
	if err != nil {
		return nil, err
	}
	stagingZst, err := svc.img.StagingPath(token, ArtifactFile)
	if err != nil {
		return nil, err
	}
	stagingDir := filepath.Dir(stagingZst)
	stagingImg := filepath.Join(stagingDir, rawImageName)
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return nil, fmt.Errorf("inject: create staging: %w", err)
	}
	// purge runs on every failure path before the revision row exists;
	// after Promote it is a no-op (Promote consumed staging itself).
	purge := func() { _ = svc.img.PurgeStaging(token) }

	// Clone the source artifact, verifying its digest against the source
	// manifest while copying.
	if err := copyFileVerified(filepath.Join(srcDir, ArtifactFile), stagingZst, wantSHA); err != nil {
		purge()
		return nil, err
	}

	// Decompress into the raw whole-disk image.
	if err := decompressFile(stagingZst, stagingImg); err != nil {
		purge()
		return nil, fmt.Errorf("inject: decompress source: %w", err)
	}

	// Mount, validate the destination's parent chain, copy the file with
	// the source's permission bits, then flush and detach.
	view, err := svc.mounter.Mount(ctx, stagingImg)
	if err != nil {
		purge()
		return nil, fmt.Errorf("inject: mount: %w", err)
	}
	pErr := patchInView(view, dest, req)
	cErr := view.Close()
	if pErr == nil && cErr != nil {
		pErr = fmt.Errorf("inject: flush disk image: %w", cErr)
	}
	if pErr != nil {
		purge()
		return nil, pErr
	}

	// Recompress the patched image over the cloned artifact slot and hash
	// the exact bytes that will be promoted. The raw bytes are tee-decoded
	// into the 4 MiB chunk accumulator in the same pass (US-010), so every
	// injected revision carries a chunk map even when its source revision
	// predates chunk indexing.
	acc := delta.NewAccumulator()
	artifactSHA, artifactSize, err := compressFile(stagingImg, stagingZst, acc)
	if err != nil {
		purge()
		return nil, fmt.Errorf("inject: recompress: %w", err)
	}
	// The raw image is no longer needed; Promote would remove it with the
	// staging directory anyway, but dropping it early halves peak usage.
	_ = os.Remove(stagingImg)
	rawSize, chunks := acc.Result()
	if err := delta.WriteSidecar(stagingDir, rawSize, chunks); err != nil {
		purge()
		return nil, fmt.Errorf("inject: write chunk index: %w", err)
	}

	// Seal the new revision. From here on the revision row exists; a later
	// failure leaves it non-deployable (empty sha256_manifest), never
	// half-deployable.
	newRev, err := svc.db.CreateRevision(ctx, rev.LabID, node.MAC, "")
	if err != nil {
		purge()
		return nil, fmt.Errorf("inject: create revision: %w", err)
	}
	if err := svc.img.RecordStream(token, imaging.FileInfo{
		Name:   ArtifactFile,
		SHA256: artifactSHA,
		Size:   artifactSize,
	}); err != nil {
		purge()
		return nil, fmt.Errorf("inject: record artifact: %w", err)
	}
	prom, err := svc.img.Promote(token, newRev.ID, rev.LabID, node.MAC, newRev.Seq)
	if err != nil {
		// Staging is deliberately preserved for forensics (capture
		// semantics); the revision row stays non-deployable.
		return nil, fmt.Errorf("inject: promote: %w", err)
	}
	if err := svc.db.SetRevisionManifest(ctx, newRev.ID, prom.ManifestSHA256); err != nil {
		return nil, fmt.Errorf("inject: record manifest digest: %w", err)
	}

	return &Result{
		LabID:          newRev.LabID,
		NodeMAC:        newRev.NodeMAC,
		RevisionID:     newRev.ID,
		RevisionSeq:    newRev.Seq,
		Dest:           dest,
		Artifact:       imaging.FileInfo{Name: ArtifactFile, SHA256: artifactSHA, Size: artifactSize},
		ManifestSHA256: prom.ManifestSHA256,
	}, nil
}

// patchInView validates the destination's parent chain inside the view and
// writes the request's file content to it.
func patchInView(v View, dest string, req Request) error {
	if err := parentExists(v, dest); err != nil {
		return err
	}
	perm := req.SrcMode & fs.FileMode(0o7777)
	if _, err := v.WriteFile(dest, req.Src, perm); err != nil {
		return fmt.Errorf("inject: write %q: %w", dest, err)
	}
	return nil
}

// validateDest normalizes an in-image destination path and rejects anything
// that could escape the mounted filesystem or collide with the filesystem
// root: absolute only, no ".." component, never "/".
func validateDest(dest string) (string, error) {
	dest = strings.TrimSpace(dest)
	if dest == "" {
		return "", errors.New("inject: dest is required")
	}
	if !strings.HasPrefix(dest, "/") {
		return "", fmt.Errorf("inject: dest %q must be an absolute path", dest)
	}
	if strings.ContainsRune(dest, 0) {
		return "", fmt.Errorf("inject: invalid dest %q", dest)
	}
	for _, comp := range strings.Split(dest, "/") {
		if comp == ".." {
			return "", fmt.Errorf("inject: dest %q must not contain ..", dest)
		}
	}
	clean := path.Clean(dest)
	if clean == "/" {
		return "", errors.New("inject: dest must name a file, not /")
	}
	return clean, nil
}

// parentExists walks dest's ancestor directories bottom-up and requires
// each to exist inside the view. Injection never creates directories: a
// missing parent is an operator error, reported fail-closed.
func parentExists(v View, dest string) error {
	dir := path.Dir(dest)
	for {
		if _, err := v.Stat(dir); err != nil {
			return fmt.Errorf("inject: destination directory %q does not exist in the disk image: %w", dir, err)
		}
		if dir == "/" {
			return nil
		}
		parent := path.Dir(dir)
		if parent == dir {
			return nil
		}
		dir = parent
	}
}

// newToken mints a staging token ("inject-<16 hex chars>") that satisfies
// the imaging store's token rules.
func newToken() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("inject: staging token: %w", err)
	}
	return "inject-" + hex.EncodeToString(b), nil
}

// copyFileVerified copies src to dst while hashing the copy, and fails when
// the digest does not match wantSHA.
func copyFileVerified(src, dst, wantSHA string) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("inject: open source artifact: %w", err)
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("inject: create staging artifact: %w", err)
	}
	h := sha256.New()
	_, err = io.Copy(out, io.TeeReader(in, h))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return fmt.Errorf("inject: copy source artifact: %w", err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != wantSHA {
		return fmt.Errorf("inject: source artifact digest mismatch: manifest says %s, file is %s", wantSHA, got)
	}
	return nil
}

// decompressFile streams src (zstandard) into dst (a plain file).
func decompressFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	zr, err := zstd.NewReader(in)
	if err != nil {
		return err
	}
	defer zr.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, zr); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// compressFile streams src (a plain file) into dst (zstandard) while
// tee-ing the raw bytes into acc (US-010 chunk indexing), returning the
// SHA-256 digest and size of the exact compressed bytes written.
func compressFile(src, dst string, acc *delta.Accumulator) (string, int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return "", 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return "", 0, err
	}
	h := sha256.New()
	cw := &countingWriter{w: io.MultiWriter(out, h)}
	zw, err := zstd.NewWriter(cw)
	if err != nil {
		out.Close()
		return "", 0, err
	}
	if _, err := io.Copy(zw, io.TeeReader(in, acc)); err != nil {
		zw.Close()
		out.Close()
		return "", 0, err
	}
	if err := zw.Close(); err != nil { // flushes the final frame
		out.Close()
		return "", 0, err
	}
	if err := out.Close(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), cw.n, nil
}

// countingWriter counts the bytes written through it.
type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}
