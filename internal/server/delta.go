// Differential sync (US-010): POST /api/v1/admin/delta/generate compares
// the 4 MiB chunk maps of two revisions of a node and returns a zstd
// --patch-from payload that reconstructs the target image from the base
// without transferring unchanged chunks. POST /api/v1/admin/delta/rebuild
// applies such a payload server-side against the base revision and seals
// the reconstructed image as a new revision — but only after the
// reconstructed raw image's SHA-256 matches the client-supplied
// expected_sha256 (fail-closed: a wrong base or corrupt patch never creates
// a revision row).
//
// The service lives in the server package (not internal/delta) because it
// needs the imaging store and the database; internal/delta stays a pure
// mechanism package with no internal imports.
package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
	"github.com/svyourmom/labmanager/internal/delta"
	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/inject"
	"github.com/svyourmom/labmanager/internal/store"
)

// DeltaService generates and applies differential payloads between
// revisions. A single mutex serializes Generate and Rebuild: two concurrent
// rebuilds would otherwise race on seq assignment (store.CreateRevision
// computes max(seq)+1, which is only sequential under serialization).
type DeltaService struct {
	img *imaging.Store
	st  nodeStore
	mu  sync.Mutex
}

// NewDeltaService creates the differential sync service. img is the imaging
// store holding revision artifacts; st is the database facade.
func NewDeltaService(img *imaging.Store, st nodeStore) *DeltaService {
	return &DeltaService{img: img, st: st}
}

// GenerateRequest asks for the differential payload between two revisions
// of one node.
type GenerateRequest struct {
	LabID  string
	MAC    string
	Base   int // revision seq
	Target int // revision seq
}

// GenerateResult describes a generated patch. PatchPath points into the
// staging area; Cleanup must be called (typically by the handler after
// streaming the patch to the client) to purge the staging directory.
type GenerateResult struct {
	PatchPath       string
	PatchSHA256     string
	PatchSize       int64
	BaseRawSHA256   string
	TargetRawSHA256 string
	TargetRawSize   int64
	BaseSeq         int
	TargetSeq       int
	ChangedChunks   int
	ChangedBytes    int64
	TotalChunks     int
	Cleanup         func()
}

// Generate validates both revisions, compares their chunk maps, and writes
// a zstd --patch-from payload reconstructing target from base. Both
// revisions must carry chunk maps (revisions captured or rebuilt through
// the chunk-indexed pipeline); pre-US-010 revisions are rejected fail-closed.
// Byte-identical revisions are rejected (zstd cannot patch a file against
// itself; see delta.ErrNoPatchNeeded).
func (svc *DeltaService) Generate(ctx context.Context, req GenerateRequest) (*GenerateResult, error) {
	svc.mu.Lock()
	defer svc.mu.Unlock()

	if req.Base < 1 || req.Target < 1 {
		return nil, errors.New("delta: base and target must be revision seqs >= 1")
	}
	node, err := svc.st.GetNode(ctx, req.MAC)
	if err != nil {
		return nil, err
	}
	if node.LabID != req.LabID {
		return nil, fmt.Errorf("delta: node %s belongs to lab %q, not %q", node.MAC, node.LabID, req.LabID)
	}
	baseRev, targetRev, err := svc.resolveSeqs(ctx, node.MAC, req.Base, req.Target)
	if err != nil {
		return nil, err
	}

	baseManifest, baseArt, baseDir, err := svc.loadArtifact(baseRev, true)
	if err != nil {
		return nil, err
	}
	targetManifest, targetArt, targetDir, err := svc.loadArtifact(targetRev, true)
	if err != nil {
		return nil, err
	}

	diff, err := delta.Compare(baseManifest.Chunks, targetManifest.Chunks)
	if err != nil {
		return nil, err
	}
	if diff.Identical {
		return nil, delta.ErrNoPatchNeeded
	}

	// Staging workspace under the imaging store's staging root: same
	// filesystem as the revision tree, and PurgeStaging cleans everything
	// the handler leaves behind.
	token, err := newDeltaToken()
	if err != nil {
		return nil, err
	}
	stagingDir := filepath.Join(svc.img.Root(), "staging", token)
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return nil, fmt.Errorf("delta: create staging: %w", err)
	}
	cleanup := func() { _ = svc.img.PurgeStaging(token) }
	baseZst := filepath.Join(stagingDir, "base.img.zst")
	baseRaw := filepath.Join(stagingDir, "base.img")
	targetZst := filepath.Join(stagingDir, "target.img.zst")
	targetRaw := filepath.Join(stagingDir, "target.img")
	patchOut := filepath.Join(stagingDir, "delta.patch")

	// Clone both artifacts with digest verification, then decompress with
	// raw-size verification against the manifests' chunk indexing.
	if err := copyVerified(filepath.Join(baseDir, baseArt.Name), baseZst, baseArt.SHA256); err != nil {
		cleanup()
		return nil, err
	}
	baseRawSHA, err := decompressVerified(baseZst, baseRaw, baseManifest.RawSize)
	if err != nil {
		cleanup()
		return nil, err
	}
	if err := copyVerified(filepath.Join(targetDir, targetArt.Name), targetZst, targetArt.SHA256); err != nil {
		cleanup()
		return nil, err
	}
	targetRawSHA, err := decompressVerified(targetZst, targetRaw, targetManifest.RawSize)
	if err != nil {
		cleanup()
		return nil, err
	}

	if err := delta.Patch(ctx, baseRaw, targetRaw, patchOut); err != nil {
		cleanup()
		return nil, err
	}
	patchSHA, patchSize, err := hashFile(patchOut)
	if err != nil {
		cleanup()
		return nil, err
	}

	return &GenerateResult{
		PatchPath:       patchOut,
		PatchSHA256:     patchSHA,
		PatchSize:       patchSize,
		BaseRawSHA256:   baseRawSHA,
		TargetRawSHA256: targetRawSHA,
		TargetRawSize:   targetManifest.RawSize,
		BaseSeq:         baseRev.Seq,
		TargetSeq:       targetRev.Seq,
		ChangedChunks:   len(diff.ChangedChunks),
		ChangedBytes:    diff.ChangedBytes,
		TotalChunks:     diff.TargetChunks,
		Cleanup:         cleanup,
	}, nil
}

// RebuildRequest asks the server to reconstruct a target image from a base
// revision plus a differential payload.
type RebuildRequest struct {
	LabID       string
	MAC         string
	BaseSeq     int
	Patch       io.Reader // the zstd --patch-from payload
	PatchSHA256 string    // optional; verified when non-empty
	ExpectedSHA string    // required: SHA-256 of the reconstructed raw image
}

// RebuildResult describes the revision produced by Rebuild. It doubles as
// the wire shape of POST /api/v1/admin/delta/rebuild.
type RebuildResult struct {
	LabID          string           `json:"lab_id"`
	NodeMAC        string           `json:"node_mac"`
	RevisionID     string           `json:"revision_id"`
	RevisionSeq    int              `json:"revision_seq"`
	BaseSeq        int              `json:"base_seq"`
	Artifact       imaging.FileInfo `json:"artifact"`
	ManifestSHA256 string           `json:"manifest_sha256"`
	RawSHA256      string           `json:"raw_sha256"`
	RawSize        int64            `json:"raw_size"`
}

// Rebuild applies a differential payload to the base revision and seals the
// reconstructed image as a new revision. The reconstruction is verified
// against ExpectedSHA before the revision row is created, so a wrong base
// or corrupt patch fails closed with no trace. The new revision carries a
// fresh chunk map, keeping it delta-eligible.
func (svc *DeltaService) Rebuild(ctx context.Context, req RebuildRequest) (*RebuildResult, error) {
	svc.mu.Lock()
	defer svc.mu.Unlock()

	if req.BaseSeq < 1 {
		return nil, errors.New("delta: base must be a revision seq >= 1")
	}
	expected := strings.ToLower(strings.TrimSpace(req.ExpectedSHA))
	if !isSHA256Hex(expected) {
		return nil, errors.New("delta: expected_sha256 is required and must be 64 hex characters")
	}
	patchSHAWant := strings.ToLower(strings.TrimSpace(req.PatchSHA256))
	if patchSHAWant != "" && !isSHA256Hex(patchSHAWant) {
		return nil, errors.New("delta: patch_sha256 must be 64 hex characters")
	}

	node, err := svc.st.GetNode(ctx, req.MAC)
	if err != nil {
		return nil, err
	}
	if node.LabID != req.LabID {
		return nil, fmt.Errorf("delta: node %s belongs to lab %q, not %q", node.MAC, node.LabID, req.LabID)
	}
	baseRev, err := svc.resolveSeq(ctx, node.MAC, req.BaseSeq)
	if err != nil {
		return nil, err
	}
	baseManifest, baseArt, baseDir, err := svc.loadArtifact(baseRev, false)
	if err != nil {
		return nil, err
	}

	// Staging workspace: the uploaded patch, the cloned base, the raw
	// reconstruction, and the final artifact all live here until Promote
	// renames the indexed artifact out.
	token, err := newDeltaToken()
	if err != nil {
		return nil, err
	}
	stagingDir := filepath.Join(svc.img.Root(), "staging", token)
	if err := os.MkdirAll(stagingDir, 0o755); err != nil {
		return nil, fmt.Errorf("delta: create staging: %w", err)
	}
	purge := func() { _ = svc.img.PurgeStaging(token) }
	patchPath := filepath.Join(stagingDir, "patch.zst")
	baseZst := filepath.Join(stagingDir, "base.img.zst")
	baseRaw := filepath.Join(stagingDir, "base.img")
	targetRaw := filepath.Join(stagingDir, "target.img")
	artifactZst := filepath.Join(stagingDir, inject.ArtifactFile)

	// Store the uploaded patch, optionally verifying its digest.
	_, patchSize, err := saveVerified(req.Patch, patchPath, patchSHAWant)
	if err != nil {
		purge()
		return nil, err
	}
	if patchSize == 0 {
		purge()
		return nil, errors.New("delta: patch file is empty")
	}

	// Clone the base artifact with digest verification and decompress it.
	if err := copyVerified(filepath.Join(baseDir, baseArt.Name), baseZst, baseArt.SHA256); err != nil {
		purge()
		return nil, err
	}
	if _, err := decompressVerified(baseZst, baseRaw, baseManifest.RawSize); err != nil {
		purge()
		return nil, err
	}

	// Reconstruct the target image. A corrupt patch or a base that does not
	// match the patch's reference fails here, before any mutation.
	if err := delta.ApplyPatch(ctx, baseRaw, patchPath, targetRaw); err != nil {
		purge()
		return nil, err
	}

	// Verify the reconstruction against the client's expected digest BEFORE
	// creating the revision row: a mismatch means the wrong base or a
	// corrupt patch, and must leave no trace.
	rawSHA, rawSize, err := hashFile(targetRaw)
	if err != nil {
		purge()
		return nil, err
	}
	if rawSHA != expected {
		purge()
		return nil, fmt.Errorf("delta: reconstructed image digest %s does not match expected_sha256 %s (wrong base revision or corrupt patch)", rawSHA, expected)
	}

	// Recompress over the artifact slot, tee-ing the raw bytes into the
	// chunk accumulator so the new revision carries a fresh chunk map.
	acc := delta.NewAccumulator()
	artifactSHA, artifactSize, err := compressArtifact(targetRaw, artifactZst, acc)
	if err != nil {
		purge()
		return nil, fmt.Errorf("delta: recompress: %w", err)
	}
	// Drop the intermediate raw images; Promote removes the rest of the
	// staging directory anyway.
	_ = os.Remove(targetRaw)
	_ = os.Remove(baseRaw)
	rawSizeOut, chunks := acc.Result()
	if err := delta.WriteSidecar(stagingDir, rawSizeOut, chunks); err != nil {
		purge()
		return nil, fmt.Errorf("delta: write chunk index: %w", err)
	}

	// Seal the new revision. From here on the row exists; a later failure
	// leaves it non-deployable (empty sha256_manifest), never half-deployable.
	newRev, err := svc.st.CreateRevision(ctx, baseRev.LabID, node.MAC, "")
	if err != nil {
		purge()
		return nil, fmt.Errorf("delta: create revision: %w", err)
	}
	if err := svc.img.RecordStream(token, imaging.FileInfo{
		Name:   inject.ArtifactFile,
		SHA256: artifactSHA,
		Size:   artifactSize,
	}); err != nil {
		purge()
		return nil, fmt.Errorf("delta: record artifact: %w", err)
	}
	prom, err := svc.img.Promote(token, newRev.ID, baseRev.LabID, node.MAC, newRev.Seq)
	if err != nil {
		// Staging is deliberately preserved for forensics (capture
		// semantics); the revision row stays non-deployable.
		return nil, fmt.Errorf("delta: promote: %w", err)
	}
	if err := svc.st.SetRevisionManifest(ctx, newRev.ID, prom.ManifestSHA256); err != nil {
		return nil, fmt.Errorf("delta: record manifest digest: %w", err)
	}

	return &RebuildResult{
		LabID:          newRev.LabID,
		NodeMAC:        newRev.NodeMAC,
		RevisionID:     newRev.ID,
		RevisionSeq:    newRev.Seq,
		BaseSeq:        baseRev.Seq,
		Artifact:       imaging.FileInfo{Name: inject.ArtifactFile, SHA256: artifactSHA, Size: artifactSize},
		ManifestSHA256: prom.ManifestSHA256,
		RawSHA256:      rawSHA,
		RawSize:        rawSize,
	}, nil
}

// resolveSeqs finds two revisions of one node by seq.
func (svc *DeltaService) resolveSeqs(ctx context.Context, mac string, base, target int) (*store.Revision, *store.Revision, error) {
	baseRev, err := svc.resolveSeq(ctx, mac, base)
	if err != nil {
		return nil, nil, err
	}
	targetRev, err := svc.resolveSeq(ctx, mac, target)
	if err != nil {
		return nil, nil, err
	}
	return baseRev, targetRev, nil
}

// resolveSeq finds one revision of a node by seq.
func (svc *DeltaService) resolveSeq(ctx context.Context, mac string, seq int) (*store.Revision, error) {
	revs, err := svc.st.ListRevisions(ctx, mac)
	if err != nil {
		return nil, err
	}
	for _, rev := range revs {
		if rev.Seq == seq {
			return rev, nil
		}
	}
	return nil, fmt.Errorf("%w: node %s has no revision seq %d", store.ErrNotFound, mac, seq)
}

// loadArtifact locates the whole-disk artifact in a revision's manifest and
// returns it together with the manifest and the revision's on-disk
// directory. When requireChunks is set, the manifest must also carry a
// valid 4 MiB chunk map (revisions captured or rebuilt through the
// chunk-indexed pipeline); pre-US-010 revisions are rejected fail-closed.
func (svc *DeltaService) loadArtifact(rev *store.Revision, requireChunks bool) (*imaging.Manifest, imaging.FileInfo, string, error) {
	revDir, err := svc.img.RevisionDir(rev.LabID, rev.NodeMAC, rev.Seq)
	if err != nil {
		return nil, imaging.FileInfo{}, "", err
	}
	manifest, err := imaging.ReadManifest(revDir)
	if err != nil {
		return nil, imaging.FileInfo{}, "", fmt.Errorf("delta: revision rev_%d has no usable manifest: %w", rev.Seq, err)
	}
	var art imaging.FileInfo
	found := 0
	for _, fi := range manifest.Files {
		if strings.HasSuffix(strings.ToLower(fi.Name), ".zst") {
			art, found = fi, found+1
		}
	}
	if found != 1 {
		return nil, imaging.FileInfo{}, "", fmt.Errorf("delta: revision rev_%d manifest lists %d zstd artifacts, want exactly 1", rev.Seq, found)
	}
	if requireChunks {
		if manifest.ChunkSize != delta.ChunkSize || len(manifest.Chunks) == 0 || manifest.RawSize <= 0 {
			return nil, imaging.FileInfo{}, "", fmt.Errorf("delta: revision rev_%d predates chunk indexing (US-010); recapture or inject it to produce a delta-eligible revision", rev.Seq)
		}
	}
	return manifest, art, revDir, nil
}

// adminDeltaGenerate handles POST /api/v1/admin/delta/generate
// (application/json):
//
//	{ "lab_id": "...", "mac": "...", "base": <seq>, "target": <seq> }
//
// On success the response is 200 with the raw patch bytes as the body
// (Content-Type: application/zstd) and the patch metadata in X-* headers.
func (s *Server) adminDeltaGenerate(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.deltaSvc == nil {
		writeAdminJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "imaging not configured on this labmanagerd",
		})
		return
	}
	var req struct {
		LabID  string `json:"lab_id"`
		MAC    string `json:"mac"`
		Base   int    `json:"base"`
		Target int    `json:"target"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	req.LabID = strings.TrimSpace(req.LabID)
	req.MAC = strings.TrimSpace(req.MAC)
	if req.LabID == "" || req.MAC == "" {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": "lab_id and mac are required",
		})
		return
	}

	res, err := s.deltaSvc.Generate(r.Context(), GenerateRequest{
		LabID:  req.LabID,
		MAC:    req.MAC,
		Base:   req.Base,
		Target: req.Target,
	})
	if err != nil {
		adminError(w, err)
		return
	}
	defer func() {
		if res.Cleanup != nil {
			res.Cleanup()
		}
	}()

	f, err := os.Open(res.PatchPath)
	if err != nil {
		writeAdminJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "open patch: " + err.Error(),
		})
		return
	}
	defer f.Close()

	w.Header().Set("Content-Type", "application/zstd")
	w.Header().Set("X-Patch-Sha256", res.PatchSHA256)
	w.Header().Set("X-Patch-Size", strconv.FormatInt(res.PatchSize, 10))
	w.Header().Set("X-Base-Raw-Sha256", res.BaseRawSHA256)
	w.Header().Set("X-Target-Raw-Sha256", res.TargetRawSHA256)
	w.Header().Set("X-Target-Raw-Size", strconv.FormatInt(res.TargetRawSize, 10))
	w.Header().Set("X-Changed-Chunks", strconv.Itoa(res.ChangedChunks))
	w.Header().Set("X-Changed-Bytes", strconv.FormatInt(res.ChangedBytes, 10))
	w.Header().Set("X-Total-Chunks", strconv.Itoa(res.TotalChunks))
	w.Header().Set("X-Base-Seq", strconv.Itoa(res.BaseSeq))
	w.Header().Set("X-Target-Seq", strconv.Itoa(res.TargetSeq))
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, f); err != nil {
		// The response is already committed; a client disconnect mid-stream
		// is not an error the server can act on.
		log.Printf("labmanagerd: delta generate stream to client: %v", err)
	}
}

// adminDeltaRebuild handles POST /api/v1/admin/delta/rebuild
// (multipart/form-data):
//
//	file           the zstd --patch-from payload (required)
//	lab_id         target lab (required)
//	mac            target node (required)
//	base           base revision seq (required)
//	expected_sha256 SHA-256 of the reconstructed raw image (required)
//	patch_sha256   SHA-256 of the patch file (optional; verified when given)
//
// On success the response is 201 with the new revision's identifiers.
func (s *Server) adminDeltaRebuild(w http.ResponseWriter, r *http.Request) {
	if !s.requireAdmin(w, r) {
		return
	}
	if s.deltaSvc == nil {
		writeAdminJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "imaging not configured on this labmanagerd",
		})
		return
	}
	if err := r.ParseMultipartForm(maxInjectMemory); err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid multipart form: " + err.Error(),
		})
		return
	}
	if r.MultipartForm != nil {
		defer r.MultipartForm.RemoveAll()
	}

	labID := strings.TrimSpace(r.FormValue("lab_id"))
	mac := strings.TrimSpace(r.FormValue("mac"))
	expected := strings.TrimSpace(r.FormValue("expected_sha256"))
	baseStr := strings.TrimSpace(r.FormValue("base"))
	if labID == "" || mac == "" || expected == "" || baseStr == "" {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": "lab_id, mac, base, and expected_sha256 are required",
		})
		return
	}
	baseSeq, err := strconv.Atoi(baseStr)
	if err != nil || baseSeq < 1 {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": "base must be a revision seq >= 1",
		})
		return
	}

	fh, _, err := r.FormFile("file")
	if err != nil {
		writeAdminJSON(w, http.StatusBadRequest, map[string]string{
			"error": `missing "file" part`,
		})
		return
	}
	defer fh.Close()

	res, err := s.deltaSvc.Rebuild(r.Context(), RebuildRequest{
		LabID:       labID,
		MAC:         mac,
		BaseSeq:     baseSeq,
		Patch:       fh,
		PatchSHA256: strings.TrimSpace(r.FormValue("patch_sha256")),
		ExpectedSHA: expected,
	})
	if err != nil {
		adminError(w, err)
		return
	}
	writeAdminJSON(w, http.StatusCreated, res)
}

// newDeltaToken mints a staging token ("delta-<16 hex chars>") that
// satisfies the imaging store's token rules.
func newDeltaToken() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("delta: staging token: %w", err)
	}
	return "delta-" + hex.EncodeToString(b), nil
}

// isSHA256Hex reports whether s is exactly 64 hexadecimal characters.
func isSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	_, err := hex.DecodeString(s)
	return err == nil
}

// hashFile SHA-256s a file streaming-style, returning the digest and size
// of the exact bytes on disk.
func hashFile(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// copyVerified copies src to dst while hashing the copy, failing when the
// digest does not match wantSHA.
func copyVerified(src, dst, wantSHA string) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("delta: open source artifact: %w", err)
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("delta: create staging file: %w", err)
	}
	h := sha256.New()
	if _, err := io.Copy(out, io.TeeReader(in, h)); err != nil {
		out.Close()
		return fmt.Errorf("delta: copy source artifact: %w", err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("delta: close staging file: %w", err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != wantSHA {
		return fmt.Errorf("delta: source artifact digest mismatch: manifest says %s, file is %s", wantSHA, got)
	}
	return nil
}

// decompressVerified streams src (zstandard) into dst (a plain file) while
// hashing the raw output. When wantRawSize > 0 the reconstructed size must
// match it exactly. It returns the raw image's SHA-256.
func decompressVerified(src, dst string, wantRawSize int64) (string, error) {
	in, err := os.Open(src)
	if err != nil {
		return "", fmt.Errorf("delta: open artifact: %w", err)
	}
	defer in.Close()
	zr, err := zstd.NewReader(in)
	if err != nil {
		return "", fmt.Errorf("delta: zstd decoder: %w", err)
	}
	defer zr.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", fmt.Errorf("delta: create staging file: %w", err)
	}
	h := sha256.New()
	n, err := io.Copy(out, io.TeeReader(zr, h))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", fmt.Errorf("delta: decompress artifact: %w", err)
	}
	if wantRawSize > 0 && n != wantRawSize {
		return "", fmt.Errorf("delta: decompressed artifact is %d bytes, manifest says %d", n, wantRawSize)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// compressArtifact streams src (a plain file) into dst (zstandard) while
// tee-ing the raw bytes into acc (US-010 chunk indexing), returning the
// SHA-256 digest and size of the exact compressed bytes written.
func compressArtifact(src, dst string, acc *delta.Accumulator) (string, int64, error) {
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

// saveVerified streams r into a new file at path while hashing it; when
// wantSHA is non-empty the digest must match. It returns the digest and
// size of the stored file.
func saveVerified(r io.Reader, path, wantSHA string) (string, int64, error) {
	out, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", 0, fmt.Errorf("delta: create staging file: %w", err)
	}
	h := sha256.New()
	n, err := io.Copy(out, io.TeeReader(r, h))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return "", 0, fmt.Errorf("delta: store patch: %w", err)
	}
	got := hex.EncodeToString(h.Sum(nil))
	if wantSHA != "" && got != wantSHA {
		return "", 0, fmt.Errorf("delta: patch digest mismatch: client says %s, upload is %s", wantSHA, got)
	}
	return got, n, nil
}
