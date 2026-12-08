package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"io/fs"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/inject"
	"github.com/svyourmom/labmanager/internal/store"
)

// --- US-009 server tests: the HTTP surface of POST /api/v1/admin/inject.
// The pipeline itself is covered by internal/inject's tests; here a stub
// mounter keeps the focus on auth, validation, and the wire contract.

const (
	injLab = "inj-lab"
	injMac = "aa:bb:cc:dd:ee:0a"

	testInjectToken = "inject-test-token"
)

// stubMounter is a minimal inject.Mounter for HTTP-layer tests.
type stubMounter struct{}

func (stubMounter) Mount(_ context.Context, _ string) (inject.View, error) {
	return &stubView{}, nil
}

type stubView struct{}

func (v *stubView) Stat(string) (fs.FileInfo, error) { return stubFileInfo{}, nil }

func (v *stubView) WriteFile(_ string, r io.Reader, _ fs.FileMode) (int64, error) {
	n, err := io.Copy(io.Discard, r)
	return n, err
}

func (v *stubView) Close() error { return nil }

type stubFileInfo struct{}

func (stubFileInfo) Name() string       { return "stub" }
func (stubFileInfo) Size() int64        { return 0 }
func (stubFileInfo) Mode() fs.FileMode  { return 0o644 }
func (stubFileInfo) ModTime() time.Time { return time.Time{} }
func (stubFileInfo) IsDir() bool        { return false }
func (stubFileInfo) Sys() any           { return nil }

// injFixture creates the lab, node, and one promoted source revision whose
// artifact is arbitrary bytes, plus a server with admin + injector wired.
func injFixture(t *testing.T, withInjector bool) (*store.Store, *imaging.Store, *Server) {
	t.Helper()
	st := testStore(t)
	mustCreateLab(t, st, injLab)
	mustRegisterNode(t, st, injLab, injMac, store.StateIdle)

	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}

	// Seed revision 1: compress a fake whole-disk image and promote it the
	// same way the capture flow does.
	raw := []byte("fake-whole-disk-image")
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
	tok := "inj-seed-token"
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
	if err := img.RecordStream(tok, imaging.FileInfo{
		Name:   inject.ArtifactFile,
		SHA256: hex.EncodeToString(sum[:]),
		Size:   int64(zbuf.Len()),
	}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	rev, err := st.CreateRevision(context.Background(), injLab, injMac, "")
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	prom, err := img.Promote(tok, rev.ID, injLab, injMac, rev.Seq)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := st.SetRevisionManifest(context.Background(), rev.ID, prom.ManifestSHA256); err != nil {
		t.Fatalf("SetRevisionManifest: %v", err)
	}

	srv := New(st, img, ":0", "")
	srv.EnableAdmin(testInjectToken)
	if withInjector {
		srv.SetInjector(inject.New(img, st, stubMounter{}))
	}
	return st, img, srv
}

// postInject POSTs a multipart inject request. A nil fileContent omits the
// file part entirely.
func postInject(t *testing.T, srv *Server, token string, fields map[string]string, fileContent []byte) *httptest.ResponseRecorder {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for k, v := range fields {
		if err := mw.WriteField(k, v); err != nil {
			t.Fatalf("WriteField: %v", err)
		}
	}
	if fileContent != nil {
		fw, err := mw.CreateFormFile("file", "payload.bin")
		if err != nil {
			t.Fatalf("CreateFormFile: %v", err)
		}
		if _, err := fw.Write(fileContent); err != nil {
			t.Fatalf("write file part: %v", err)
		}
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("close multipart: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/inject", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	return rec
}

func injectFields() map[string]string {
	return map[string]string{
		"lab_id": injLab,
		"mac":    injMac,
		"dest":   "/etc/patched.conf",
	}
}

func TestAdminInjectUnauthorized(t *testing.T) {
	_, _, srv := injFixture(t, true)
	rec := postInject(t, srv, "", injectFields(), []byte("payload"))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401 (body %q)", rec.Code, rec.Body.String())
	}
}

func TestAdminInjectNoInjector(t *testing.T) {
	_, _, srv := injFixture(t, false)
	rec := postInject(t, srv, testInjectToken, injectFields(), []byte("payload"))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503 (body %q)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "imaging not configured") {
		t.Errorf("body = %q, want imaging-not-configured error", rec.Body.String())
	}
}

func TestAdminInjectMissingFields(t *testing.T) {
	_, _, srv := injFixture(t, true)
	fields := injectFields()
	delete(fields, "lab_id")
	rec := postInject(t, srv, testInjectToken, fields, []byte("payload"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
}

func TestAdminInjectMissingFile(t *testing.T) {
	_, _, srv := injFixture(t, true)
	rec := postInject(t, srv, testInjectToken, injectFields(), nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "file") {
		t.Errorf("body = %q, want missing-file error", rec.Body.String())
	}
}

func TestAdminInjectBadSrcMode(t *testing.T) {
	_, _, srv := injFixture(t, true)
	fields := injectFields()
	fields["src_mode"] = "not-octal"
	rec := postInject(t, srv, testInjectToken, fields, []byte("payload"))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
}

func TestAdminInjectUnknownLab(t *testing.T) {
	_, _, srv := injFixture(t, true)
	fields := injectFields()
	fields["lab_id"] = "no-such-lab"
	rec := postInject(t, srv, testInjectToken, fields, []byte("payload"))
	if rec.Code == http.StatusCreated {
		t.Fatalf("status = 201, want failure (body %q)", rec.Body.String())
	}
}

func TestAdminInjectHappyPath(t *testing.T) {
	st, img, srv := injFixture(t, true)
	rec := postInject(t, srv, testInjectToken, injectFields(), []byte("patched payload\n"))
	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, want 201 (body %q)", rec.Code, rec.Body.String())
	}

	var res inject.Result
	if err := json.Unmarshal(rec.Body.Bytes(), &res); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if res.RevisionSeq != 2 {
		t.Errorf("revision_seq = %d, want 2", res.RevisionSeq)
	}
	if res.Dest != "/etc/patched.conf" {
		t.Errorf("dest = %q, want /etc/patched.conf", res.Dest)
	}
	if res.Artifact.Name != inject.ArtifactFile || res.Artifact.SHA256 == "" || res.Artifact.Size <= 0 {
		t.Errorf("artifact = %+v, want a hashed %s", res.Artifact, inject.ArtifactFile)
	}
	if res.ManifestSHA256 == "" {
		t.Error("manifest_sha256 is empty")
	}

	// The new revision is on disk with a manifest that matches the artifact.
	revDir, err := img.RevisionDir(injLab, injMac, res.RevisionSeq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	art, err := os.ReadFile(filepath.Join(revDir, inject.ArtifactFile))
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	sum := sha256.Sum256(art)
	if hex.EncodeToString(sum[:]) != res.Artifact.SHA256 {
		t.Errorf("artifact sha on disk = %x, want %s", sum, res.Artifact.SHA256)
	}
	man, err := imaging.ReadManifest(revDir)
	if err != nil {
		t.Fatalf("ReadManifest: %v", err)
	}
	if len(man.Files) != 1 || man.Files[0].SHA256 != res.Artifact.SHA256 {
		t.Errorf("manifest = %+v, want one entry matching the artifact", man.Files)
	}

	// The database agrees.
	latest, err := st.LatestRevision(context.Background(), injMac)
	if err != nil {
		t.Fatalf("LatestRevision: %v", err)
	}
	if latest.ID != res.RevisionID || latest.SHA256Manifest != res.ManifestSHA256 {
		t.Errorf("latest = %+v, want id %s manifest %s", latest, res.RevisionID, res.ManifestSHA256)
	}
}
