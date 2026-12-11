package server

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/svyourmom/labmanager/internal/delta"
	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/inject"
	"github.com/svyourmom/labmanager/internal/store"
)

// --- US-010 server tests: the HTTP surface of the delta endpoints. The
// chunk/patch mechanism itself is covered by internal/delta's tests; here
// the focus is auth, validation, the wire contract, and the fail-closed
// guarantees (no revision row unless the reconstruction verifies).

const (
	deltaLab = "delta-lab"
	deltaMac = "aa:bb:cc:dd:ee:0b"

	testDeltaToken = "delta-test-token"
)

// deltaFixture creates the lab, node, and a server with admin enabled. The
// delta service is auto-wired by New whenever an imaging store is present.
func deltaFixture(t *testing.T) (*store.Store, *imaging.Store, *Server) {
	t.Helper()
	st := testStore(t)
	mustCreateLab(t, st, deltaLab)
	mustRegisterNode(t, st, deltaLab, deltaMac, store.StateIdle)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	srv := New(st, img, ":0", "")
	srv.EnableAdmin(testDeltaToken)
	return st, img, srv
}

// seedDeltaRevision promotes one revision of the fixture node: raw is
// zstd-compressed into the artifact slot and, when withChunks is set, a
// chunk sidecar is written so Promote embeds the 4 MiB chunk map into the
// manifest (the capture pipeline's US-010 behavior).
func seedDeltaRevision(t *testing.T, img *imaging.Store, st *store.Store, raw []byte, withChunks bool, tok string) *store.Revision {
	t.Helper()
	var zbuf bytes.Buffer
	zw, err := zstd.NewWriter(&zbuf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write(raw); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	sum := sha256.Sum256(zbuf.Bytes())
	sp, err := img.StagingPath(tok, inject.ArtifactFile)
	if err != nil {
		t.Fatalf("StagingPath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(sp), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sp, zbuf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
	if withChunks {
		acc := delta.NewAccumulator()
		acc.Write(raw)
		rawSize, chunks := acc.Result()
		if err := delta.WriteSidecar(filepath.Dir(sp), rawSize, chunks); err != nil {
			t.Fatalf("WriteSidecar: %v", err)
		}
	}
	if err := img.RecordStream(tok, imaging.FileInfo{
		Name:   inject.ArtifactFile,
		SHA256: hex.EncodeToString(sum[:]),
		Size:   int64(zbuf.Len()),
	}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	rev, err := st.CreateRevision(context.Background(), deltaLab, deltaMac, "")
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	prom, err := img.Promote(tok, rev.ID, deltaLab, deltaMac, rev.Seq)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := st.SetRevisionManifest(context.Background(), rev.ID, prom.ManifestSHA256); err != nil {
		t.Fatalf("SetRevisionManifest: %v", err)
	}
	return rev
}

// deltaImages returns two whole-disk images of two chunks each (4 MiB +
// 128 KiB): target differs from base in a 128 KiB region straddling the
// chunk boundary, so exactly both chunks report as changed.
func deltaImages(t *testing.T) (base, target []byte) {
	t.Helper()
	const size = (4 << 20) + (128 << 10)
	base = make([]byte, size)
	if _, err := cryptorand.Read(base); err != nil {
		t.Fatal(err)
	}
	target = make([]byte, size)
	copy(target, base)
	const span = 64 << 10
	start := (4 << 20) - span
	if _, err := cryptorand.Read(target[start : start+2*span]); err != nil {
		t.Fatal(err)
	}
	return base, target
}

// requireZstdCLI skips the test when the zstd CLI (a hard dependency of
// differential sync) is not available.
func requireZstdCLI(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("zstd"); err != nil {
		t.Skipf("zstd CLI not available: %v", err)
	}
}

// sha256Hex returns the hex-encoded SHA-256 of b.
func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func postDeltaGenerate(t *testing.T, srv *Server, token, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/delta/generate", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func postDeltaRebuild(t *testing.T, srv *Server, token string, fields map[string]string, patch []byte) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			t.Fatalf("WriteField: %v", err)
		}
	}
	if patch != nil {
		fw, err := mw.CreateFormFile("file", "delta.patch")
		if err != nil {
			t.Fatalf("CreateFormFile: %v", err)
		}
		if _, err := fw.Write(patch); err != nil {
			t.Fatalf("write patch part: %v", err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close multipart: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/delta/rebuild", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// generateBody is the JSON request shape of POST /api/v1/admin/delta/generate.
func generateBody(base, target int) string {
	return `{"lab_id":"` + deltaLab + `","mac":"` + deltaMac + `","base":` +
		strconv.Itoa(base) + `,"target":` + strconv.Itoa(target) + `}`
}

func TestAdminDeltaUnauthorized(t *testing.T) {
	_, _, srv := deltaFixture(t)
	rec := postDeltaGenerate(t, srv, "", generateBody(1, 2))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("generate without token: status = %d, want 401", rec.Code)
	}
	rec = postDeltaRebuild(t, srv, "", map[string]string{
		"lab_id": deltaLab, "mac": deltaMac, "base": "1",
		"expected_sha256": strings.Repeat("0", 64),
	}, []byte("patch"))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("rebuild without token: status = %d, want 401", rec.Code)
	}
}

func TestAdminDeltaNoImagingStore(t *testing.T) {
	st := testStore(t)
	srv := New(st, nil, ":0", "")
	srv.EnableAdmin(testDeltaToken)
	rec := postDeltaGenerate(t, srv, testDeltaToken, generateBody(1, 2))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (body %q)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "imaging not configured") {
		t.Errorf("body = %q, want imaging-not-configured error", rec.Body.String())
	}
}

func TestAdminDeltaGenerate(t *testing.T) {
	requireZstdCLI(t)
	st, img, srv := deltaFixture(t)
	base, target := deltaImages(t)
	seedDeltaRevision(t, img, st, base, true, "delta-gen-base")
	seedDeltaRevision(t, img, st, target, true, "delta-gen-target")

	rec := postDeltaGenerate(t, srv, testDeltaToken, generateBody(1, 2))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/zstd" {
		t.Errorf("Content-Type = %q, want application/zstd", ct)
	}
	patch := rec.Body.Bytes()
	if got := rec.Header().Get("X-Patch-Sha256"); got != sha256Hex(patch) {
		t.Errorf("X-Patch-Sha256 = %q, want sha256 of body %q", got, sha256Hex(patch))
	}
	if got := rec.Header().Get("X-Patch-Size"); got != strconv.Itoa(len(patch)) {
		t.Errorf("X-Patch-Size = %q, want %d", got, len(patch))
	}
	// The 128 KiB changed region must keep the patch far below the full image.
	if len(patch) >= len(target)/4 {
		t.Errorf("patch is %d bytes, target %d: no delta reduction", len(patch), len(target))
	}
	if got := rec.Header().Get("X-Base-Seq"); got != "1" {
		t.Errorf("X-Base-Seq = %q, want 1", got)
	}
	if got := rec.Header().Get("X-Target-Seq"); got != "2" {
		t.Errorf("X-Target-Seq = %q, want 2", got)
	}
	if got := rec.Header().Get("X-Target-Raw-Sha256"); got != sha256Hex(target) {
		t.Errorf("X-Target-Raw-Sha256 = %q, want %q", got, sha256Hex(target))
	}
	if got := rec.Header().Get("X-Target-Raw-Size"); got != strconv.Itoa(len(target)) {
		t.Errorf("X-Target-Raw-Size = %q, want %d", got, len(target))
	}
	// The change straddles the chunk boundary: both chunks changed.
	if got := rec.Header().Get("X-Changed-Chunks"); got != "2" {
		t.Errorf("X-Changed-Chunks = %q, want 2", got)
	}
	if got := rec.Header().Get("X-Total-Chunks"); got != "2" {
		t.Errorf("X-Total-Chunks = %q, want 2", got)
	}

	// The patch must reconstruct the target from the base byte-for-byte
	// (the server-side proof of the differential contract).
	dir := t.TempDir()
	basePath := filepath.Join(dir, "base.img")
	patchPath := filepath.Join(dir, "delta.patch")
	outPath := filepath.Join(dir, "out.img")
	if err := os.WriteFile(basePath, base, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(patchPath, patch, 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("zstd", "-q", "-f", "-d", "--patch-from="+basePath, patchPath, "-o", outPath)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("zstd apply: %v: %s", err, out)
	}
	got, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read reconstruction: %v", err)
	}
	if sha256Hex(got) != sha256Hex(target) {
		t.Fatal("patch reconstruction does not match the target image")
	}
}

func TestAdminDeltaGenerateLegacyRejected(t *testing.T) {
	st, img, srv := deltaFixture(t)
	base, target := deltaImages(t)
	// Revision 1 predates chunk indexing (no sidecar, no chunk map);
	// revision 2 is delta-eligible. Generate must fail closed on the base.
	seedDeltaRevision(t, img, st, base, false, "delta-legacy")
	seedDeltaRevision(t, img, st, target, true, "delta-legacy-target")

	rec := postDeltaGenerate(t, srv, testDeltaToken, generateBody(1, 2))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "predates chunk indexing") {
		t.Errorf("body = %q, want the pre-US-010 rejection", rec.Body.String())
	}
}

func TestAdminDeltaGenerateIdentical(t *testing.T) {
	st, img, srv := deltaFixture(t)
	base, _ := deltaImages(t)
	seedDeltaRevision(t, img, st, base, true, "delta-id-a")
	seedDeltaRevision(t, img, st, base, true, "delta-id-b")

	rec := postDeltaGenerate(t, srv, testDeltaToken, generateBody(1, 2))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "byte-identical") {
		t.Errorf("body = %q, want the no-patch-needed error", rec.Body.String())
	}
}

func TestAdminDeltaGenerateUnknownSeq(t *testing.T) {
	st, img, srv := deltaFixture(t)
	base, target := deltaImages(t)
	seedDeltaRevision(t, img, st, base, true, "delta-unk-base")
	seedDeltaRevision(t, img, st, target, true, "delta-unk-target")

	rec := postDeltaGenerate(t, srv, testDeltaToken, generateBody(1, 99))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404 (body %q)", rec.Code, rec.Body.String())
	}
}

func TestAdminDeltaGenerateMissingFields(t *testing.T) {
	_, _, srv := deltaFixture(t)
	rec := postDeltaGenerate(t, srv, testDeltaToken, `{"lab_id":"`+deltaLab+`"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
}

func TestAdminDeltaRebuild(t *testing.T) {
	requireZstdCLI(t)
	st, img, srv := deltaFixture(t)
	base, target := deltaImages(t)
	seedDeltaRevision(t, img, st, base, true, "delta-rb-base")
	seedDeltaRevision(t, img, st, target, true, "delta-rb-target")

	// Produce the patch with the same mechanism the service uses, so the
	// rebuild consumes exactly the bytes delta-patch would ship to a client.
	patch, err := os.ReadFile(generatePatchFile(t, base, target))
	if err != nil {
		t.Fatalf("read generated patch: %v", err)
	}

	rec := postDeltaRebuild(t, srv, testDeltaToken, map[string]string{
		"lab_id":          deltaLab,
		"mac":             deltaMac,
		"base":            "1",
		"expected_sha256": sha256Hex(target),
	}, patch)
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body %q)", rec.Code, rec.Body.String())
	}
	var res RebuildResult
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode rebuild result: %v", err)
	}
	if res.RevisionSeq != 3 {
		t.Errorf("revision_seq = %d, want 3", res.RevisionSeq)
	}
	if res.BaseSeq != 1 {
		t.Errorf("base_seq = %d, want 1", res.BaseSeq)
	}
	if res.RawSHA256 != sha256Hex(target) {
		t.Errorf("raw_sha256 = %q, want %q", res.RawSHA256, sha256Hex(target))
	}
	if res.RawSize != int64(len(target)) {
		t.Errorf("raw_size = %d, want %d", res.RawSize, len(target))
	}
	if res.Artifact.Name != inject.ArtifactFile || res.Artifact.SHA256 == "" {
		t.Errorf("artifact = %+v, want a hashed %s", res.Artifact, inject.ArtifactFile)
	}
	if res.ManifestSHA256 == "" {
		t.Error("manifest_sha256 is empty")
	}

	// The revision row exists and carries a fresh chunk map.
	revs, err := st.ListRevisions(context.Background(), deltaMac)
	if err != nil {
		t.Fatalf("ListRevisions: %v", err)
	}
	if len(revs) != 3 {
		t.Fatalf("revision count = %d, want 3", len(revs))
	}
	revDir, err := img.RevisionDir(deltaLab, deltaMac, 3)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	manifest, err := imaging.ReadManifest(revDir)
	if err != nil {
		t.Fatalf("ReadManifest: %v", err)
	}
	if manifest.ChunkSize != delta.ChunkSize || len(manifest.Chunks) != 2 || manifest.RawSize != int64(len(target)) {
		t.Errorf("new manifest = %+v, want chunk_size %d, 2 chunks, raw_size %d",
			manifest, delta.ChunkSize, len(target))
	}

	// The sealed artifact decompresses to exactly the target image.
	artPath := filepath.Join(revDir, manifest.Files[0].Name)
	f, err := os.Open(artPath)
	if err != nil {
		t.Fatalf("open artifact: %v", err)
	}
	defer f.Close()
	zr, err := zstd.NewReader(f)
	if err != nil {
		t.Fatalf("zstd reader: %v", err)
	}
	defer zr.Close()
	got, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("decompress artifact: %v", err)
	}
	if sha256Hex(got) != sha256Hex(target) {
		t.Fatal("rebuilt artifact does not decompress to the target image")
	}
}

func TestAdminDeltaRebuildWrongExpectedSHA(t *testing.T) {
	requireZstdCLI(t)
	st, img, srv := deltaFixture(t)
	base, target := deltaImages(t)
	seedDeltaRevision(t, img, st, base, true, "delta-rb-bad-base")
	seedDeltaRevision(t, img, st, target, true, "delta-rb-bad-target")
	patchPath := generatePatchFile(t, base, target)
	patch, err := os.ReadFile(patchPath)
	if err != nil {
		t.Fatalf("read generated patch: %v", err)
	}

	wrong := sha256Hex([]byte("not the target image"))
	rec := postDeltaRebuild(t, srv, testDeltaToken, map[string]string{
		"lab_id":          deltaLab,
		"mac":             deltaMac,
		"base":            "1",
		"expected_sha256": wrong,
	}, patch)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "does not match expected_sha256") {
		t.Errorf("body = %q, want the digest-mismatch error", rec.Body.String())
	}
	// Fail closed: no revision row, nothing half-deployable.
	revs, err := st.ListRevisions(context.Background(), deltaMac)
	if err != nil {
		t.Fatalf("ListRevisions: %v", err)
	}
	if len(revs) != 2 {
		t.Errorf("revision count = %d, want 2 (failed rebuild must leave no row)", len(revs))
	}
}

func TestAdminDeltaRebuildMissingFields(t *testing.T) {
	_, _, srv := deltaFixture(t)
	rec := postDeltaRebuild(t, srv, testDeltaToken, map[string]string{
		"lab_id": deltaLab, "mac": deltaMac, "base": "1",
		// expected_sha256 deliberately missing
	}, []byte("patch"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "required") {
		t.Errorf("body = %q, want the required-fields error", rec.Body.String())
	}
}

// generatePatchFile produces a patch between the base and target images
// with the same zstd --patch-from mechanism the service uses, and returns
// its path.
func generatePatchFile(t *testing.T, base, target []byte) string {
	t.Helper()
	dir := t.TempDir()
	basePath := filepath.Join(dir, "base.img")
	targetPath := filepath.Join(dir, "target.img")
	patchPath := filepath.Join(dir, "delta.patch")
	if err := os.WriteFile(basePath, base, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetPath, target, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := delta.Patch(context.Background(), basePath, targetPath, patchPath); err != nil {
		t.Fatalf("delta.Patch: %v", err)
	}
	return patchPath
}
