package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/svyourmom/labmanager/internal/delta"
	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/store"
)

// --- US-004 integration tests: capture streaming, promotion, artifact serving.
// These run the real store and the real imaging store end to end.

const (
	imgLab = "img-lab"
	imgMac = "aa:bb:cc:dd:ee:ff"
)

// imgFixture creates a lab, an armed node, and a lease of the given mode.
func imgFixture(t *testing.T, mode string) (*store.Store, *imaging.Store, *Server, *store.Lease) {
	t.Helper()
	s := testStore(t)
	mustCreateLab(t, s, imgLab)
	nodeState := store.StateArmedCapture
	if mode == store.ModeDeploy {
		nodeState = store.StateArmedDeploy
	}
	mustRegisterNode(t, s, imgLab, imgMac, nodeState)

	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}

	var lease *store.Lease
	expiresAt := time.Now().Add(time.Hour)
	if mode == store.ModeDeploy {
		// DEPLOY leases reference a revision (FK-enforced).
		rev, err := s.CreateRevision(context.Background(), imgLab, imgMac, "")
		if err != nil {
			t.Fatalf("CreateRevision: %v", err)
		}
		lease = mustCreateLease(t, s, imgMac, imgLab, mode, rev.ID, expiresAt)
	} else {
		lease = mustCreateLease(t, s, imgMac, imgLab, mode, "", expiresAt)
	}
	return s, img, New(s, img, ":0", ""), lease
}

// verifyToken POSTs /api/v1/tasks/verify and fails the test on anything
// but 200.
func verifyToken(t *testing.T, srv *Server, token string) map[string]any {
	t.Helper()
	rec := postJSON(t, srv, "/api/v1/tasks/verify", `{"token":"`+token+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("verify status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode verify response: %v", err)
	}
	return resp
}

// streamArtifact streams one artifact blob for a token and returns the
// response recorder.
func streamArtifact(t *testing.T, srv *Server, token, name string, data []byte) *httptest.ResponseRecorder {
	t.Helper()
	sum := sha256.Sum256(data)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/images/stream", strings.NewReader(string(data)))
	req.Header.Set("X-Lease-Token", token)
	req.Header.Set("X-Artifact-Name", name)
	req.Header.Set("X-SHA256", hex.EncodeToString(sum[:]))
	req.Header.Set("X-Size", fmt.Sprint(len(data)))
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

// zstdBytes compresses data with zstandard (the worker's capture format).
func zstdBytes(t *testing.T, data []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write(data); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	return buf.Bytes()
}

func TestCaptureFlowIntegration(t *testing.T) {
	// The full CAPTURE lifecycle over the real HTTP surface:
	// verify → stream the whole-disk artifact → complete. Afterward the
	// revision must exist on disk with its manifest, the revision row must
	// carry the manifest digest, the node must be IDLE, and the manifest
	// must never contain the lease token (it is served unauthenticated).
	// The .zst artifact is real zstandard data: the stream handler
	// tee-decodes it into the 4 MiB chunk accumulator (US-010), so the
	// promoted manifest must carry the chunk map of the raw image.
	s, img, srv, lease := imgFixture(t, store.ModeCapture)

	verifyToken(t, srv, lease.Token)

	diskRaw := []byte("whole-disk-image-data")
	diskImg := zstdBytes(t, diskRaw)
	rec := streamArtifact(t, srv, lease.Token, "disk.img.zst", diskImg)
	if rec.Code != http.StatusOK {
		t.Fatalf("stream disk.img.zst status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}

	rec = postJSON(t, srv, "/api/v1/tasks/complete", `{"token":"`+lease.Token+`","success":true}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}
	if want := "{\"node_state\":\"IDLE\",\"status\":\"ok\"}\n"; rec.Body.String() != want {
		t.Errorf("complete body = %q, want %q", rec.Body.String(), want)
	}

	// Node IDLE, lease COMPLETED.
	ctx := context.Background()
	n, err := s.GetNode(ctx, imgMac)
	if err != nil || n.State != store.StateIdle {
		t.Errorf("node = %+v (err %v), want IDLE", n, err)
	}
	gl, err := s.GetLease(ctx, lease.Token)
	if err != nil || gl.State != store.LeaseCompleted {
		t.Errorf("lease = %+v (err %v), want COMPLETED", gl, err)
	}

	// The promoted revision exists on disk at the canonical location.
	revs, err := s.ListRevisions(ctx, imgMac)
	if err != nil || len(revs) != 1 {
		t.Fatalf("ListRevisions = %+v (err %v), want 1 revision", revs, err)
	}
	rev := revs[0]
	revDir, err := img.RevisionDir(imgLab, imgMac, rev.Seq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	for name, want := range map[string][]byte{"disk.img.zst": diskImg} {
		got, rerr := os.ReadFile(filepath.Join(revDir, name))
		if rerr != nil || string(got) != string(want) {
			t.Errorf("revision file %s = (%q, %v), want %q", name, got, rerr, want)
		}
	}

	// The manifest is present, indexes the whole-disk artifact, and
	// carries no secret.
	m, err := imaging.ReadManifest(revDir)
	if err != nil {
		t.Fatalf("ReadManifest: %v", err)
	}
	if m.RevisionID != rev.ID || m.NodeMAC != imgMac || m.Seq != rev.Seq {
		t.Errorf("manifest identity = %+v, want revision %+v", m, rev)
	}
	if len(m.Files) != 1 {
		t.Errorf("manifest files = %d, want 1", len(m.Files))
	}
	// US-010: the streamed .zst artifact was chunk-indexed while it
	// streamed in; the manifest must carry that map, covering the raw
	// image exactly.
	if m.ChunkSize != delta.ChunkSize || m.RawSize != int64(len(diskRaw)) || len(m.Chunks) != 1 {
		t.Errorf("manifest chunk indexing = (%d, %d, %d chunks), want (%d, %d, 1)",
			m.ChunkSize, m.RawSize, len(m.Chunks), delta.ChunkSize, len(diskRaw))
	} else {
		rawSum := sha256.Sum256(diskRaw)
		if m.Chunks[0].SHA256 != hex.EncodeToString(rawSum[:]) || m.Chunks[0].Size != int64(len(diskRaw)) {
			t.Errorf("manifest chunk[0] = %+v, want digest of the raw image", m.Chunks[0])
		}
	}
	rawManifest, err := os.ReadFile(filepath.Join(revDir, imaging.ManifestFile))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if strings.Contains(string(rawManifest), lease.Token) {
		t.Error("manifest.json contains the lease token (token-replay hole)")
	}

	// The revision row records the digest of the exact manifest bytes.
	if rev.SHA256Manifest == "" {
		t.Error("revision row sha256_manifest is empty, want the promotion digest")
	}
	diskSum := sha256.Sum256(rawManifest)
	if rev.SHA256Manifest != hex.EncodeToString(diskSum[:]) {
		t.Errorf("revision sha256_manifest = %s, want %s", rev.SHA256Manifest, hex.EncodeToString(diskSum[:]))
	}

	// Staging is fully consumed.
	if _, err := os.Stat(filepath.Join(img.Root(), "staging", lease.Token)); !os.IsNotExist(err) {
		t.Errorf("staging dir survived promotion: %v", err)
	}
}

func TestStreamBeforeVerifyRejected(t *testing.T) {
	// Regression (state-inversion): streaming requires a lease that is
	// already CONSUMED by /tasks/verify. A PENDING token — including one
	// whose auth handler would "helpfully" consume it — must be rejected
	// with the generic 403 and must leave the lease untouched.
	s, _, srv, lease := imgFixture(t, store.ModeCapture)

	rec := streamArtifact(t, srv, lease.Token, "sda1.img", []byte("data"))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("stream with PENDING lease status = %d, want 403 (body %q)", rec.Code, rec.Body.String())
	}
	if want := "{\"error\":\"forbidden\"}\n"; rec.Body.String() != want {
		t.Errorf("body = %q, want %q", rec.Body.String(), want)
	}

	gl, err := s.GetLease(context.Background(), lease.Token)
	if err != nil || gl.State != store.LeasePending {
		t.Errorf("lease = %+v (err %v), want still PENDING after rejected stream", gl, err)
	}
}

func TestStreamExpiredConsumedRejected(t *testing.T) {
	// A lease that was verified but has since expired must not stream.
	s, _, srv, lease := imgFixture(t, store.ModeCapture)
	verifyToken(t, srv, lease.Token)

	if _, err := s.DB().ExecContext(context.Background(),
		`UPDATE leases SET expires_at = datetime('now', '-1 hour') WHERE token = ?`, lease.Token); err != nil {
		t.Fatalf("expire lease: %v", err)
	}

	rec := streamArtifact(t, srv, lease.Token, "sda1.img", []byte("data"))
	if rec.Code != http.StatusForbidden {
		t.Errorf("stream with expired lease status = %d, want 403", rec.Code)
	}
}

func TestStreamDeployTokenRejected(t *testing.T) {
	// DEPLOY tokens never stream (captures only).
	_, _, srv, lease := imgFixture(t, store.ModeDeploy)
	verifyToken(t, srv, lease.Token)

	rec := streamArtifact(t, srv, lease.Token, "sda1.img", []byte("data"))
	if rec.Code != http.StatusForbidden {
		t.Errorf("stream with DEPLOY lease status = %d, want 403", rec.Code)
	}
}

func TestCompleteCaptureWithoutStagingRejected(t *testing.T) {
	// A capture of nothing is not a capture: complete succeeds only when
	// at least one artifact was staged, and the rejection mutates nothing.
	s, _, srv, lease := imgFixture(t, store.ModeCapture)
	verifyToken(t, srv, lease.Token)

	rec := postJSON(t, srv, "/api/v1/tasks/complete", `{"token":"`+lease.Token+`","success":true}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("complete without staging status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}

	ctx := context.Background()
	gl, err := s.GetLease(ctx, lease.Token)
	if err != nil || gl.State != store.LeaseConsumed {
		t.Errorf("lease = %+v (err %v), want still CONSUMED", gl, err)
	}
	n, err := s.GetNode(ctx, imgMac)
	if err != nil || n.State != store.StateStreaming {
		t.Errorf("node = %+v (err %v), want still STREAMING", n, err)
	}
}

func TestCompleteFailurePurgesStaging(t *testing.T) {
	// A failed capture drops its staged blobs.
	s, img, srv, lease := imgFixture(t, store.ModeCapture)
	verifyToken(t, srv, lease.Token)
	if rec := streamArtifact(t, srv, lease.Token, "sda1.img", []byte("data")); rec.Code != http.StatusOK {
		t.Fatalf("stream status = %d, want 200", rec.Code)
	}

	rec := postJSON(t, srv, "/api/v1/tasks/complete", `{"token":"`+lease.Token+`","success":false}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("complete(failure) status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(img.Root(), "staging", lease.Token)); !os.IsNotExist(err) {
		t.Errorf("staging dir survived failed-task purge: %v", err)
	}
	n, err := s.GetNode(context.Background(), imgMac)
	if err != nil || n.State != store.StateErrorHalt {
		t.Errorf("node = %+v (err %v), want ERROR_HALT", n, err)
	}
}

func TestDeployArtifactServingViaVerifyURL(t *testing.T) {
	// The artifact URL emitted by the verify response for a DEPLOY lease
	// must serve the promoted revision's manifest — same lab/mac/UUID
	// shape, resolved through the store, no token anywhere in the response.
	s, img, srv, lease := imgFixture(t, store.ModeDeploy)

	// Fabricate a promoted revision on disk at the canonical location.
	revs, err := s.ListRevisions(context.Background(), imgMac)
	if err != nil || len(revs) != 1 {
		t.Fatalf("ListRevisions = %+v (err %v), want the fixture revision", revs, err)
	}
	rev := revs[0]
	revDir, err := img.RevisionDir(imgLab, imgMac, rev.Seq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	if err := os.MkdirAll(revDir, 0o755); err != nil {
		t.Fatalf("mkdir rev dir: %v", err)
	}
	manifest := imaging.Manifest{RevisionID: rev.ID, NodeMAC: imgMac, Seq: rev.Seq}
	manifestJSON, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	manifestJSON = append(manifestJSON, '\n')
	if err := os.WriteFile(filepath.Join(revDir, imaging.ManifestFile), manifestJSON, 0o644); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(revDir, "disk.img.zst"), []byte("deploy-blob"), 0o644); err != nil {
		t.Fatalf("write blob: %v", err)
	}

	resp := verifyToken(t, srv, lease.Token)
	artifacts, ok := resp["artifacts"].(map[string]any)
	if !ok || artifacts["manifest"] == nil {
		t.Fatalf("verify response artifacts = %v, want a manifest URL", resp["artifacts"])
	}
	url, _ := artifacts["manifest"].(string)
	if url == "" {
		t.Fatalf("manifest URL empty")
	}

	rec := httptest.NewRequest(http.MethodGet, url, nil)
	resRec := httptest.NewRecorder()
	srv.ServeHTTP(resRec, rec)
	if resRec.Code != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200 (body %q)", url, resRec.Code, resRec.Body.String())
	}
	if resRec.Body.String() != string(manifestJSON) {
		t.Errorf("GET %s body = %q, want %q", url, resRec.Body.String(), manifestJSON)
	}
	if strings.Contains(resRec.Body.String(), lease.Token) {
		t.Error("artifact response contains the lease token")
	}

	// The whole-disk artifact under the same prefix serves too.
	blobURL := strings.TrimSuffix(url, "/"+imaging.ManifestFile) + "/disk.img.zst"
	rec2 := httptest.NewRequest(http.MethodGet, blobURL, nil)
	resRec2 := httptest.NewRecorder()
	srv.ServeHTTP(resRec2, rec2)
	if resRec2.Code != http.StatusOK || resRec2.Body.String() != "deploy-blob" {
		t.Errorf("GET %s = (%d, %q), want (200, deploy-blob)", blobURL, resRec2.Code, resRec2.Body.String())
	}
}
