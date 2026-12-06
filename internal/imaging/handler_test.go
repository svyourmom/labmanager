package imaging

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// errorReader is a request body that fails mid-stream, simulating a
// premature client disconnect.
type errorReader struct {
	data []byte
	err  error
}

func (e *errorReader) Read(p []byte) (int, error) {
	if len(e.data) == 0 {
		return 0, e.err
	}
	n := copy(p, e.data)
	e.data = e.data[n:]
	return n, nil
}

// allowAllValidator accepts any token; tests that need rejection supply
// their own ValidateToken closure.
func allowAllValidator(_ string) (string, string, error) {
	return "lab1", "de:ad:be:ef:00:01", nil
}

func newStreamHandler(s *Store, validate func(string) (string, string, error)) *StreamHandler {
	if validate == nil {
		validate = allowAllValidator
	}
	return &StreamHandler{Store: s, ValidateToken: validate}
}

func streamReq(t *testing.T, token, partition string, body io.Reader, sum, size string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/api/v1/images/stream", body)
	if token != "" {
		r.Header.Set("X-Lease-Token", token)
	}
	if partition != "" {
		r.Header.Set("X-Partition-Name", partition)
	}
	if sum != "" {
		r.Header.Set("X-SHA256", sum)
	}
	if size != "" {
		r.Header.Set("X-Size", size)
	}
	return r
}

func shaOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestStreamHandlerHappyPath(t *testing.T) {
	s := testStore(t)
	const tok = "550e8400-e29b-41d4-a716-446655440000"
	body := []byte("partition-image-bytes")

	h := newStreamHandler(s, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, streamReq(t, tok, "sda1.img", strings.NewReader(string(body)), shaOf(body), fmt.Sprint(len(body))))

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp["sha256"] != shaOf(body) {
		t.Errorf("response sha256 = %v, want %s", resp["sha256"], shaOf(body))
	}
	if rec.Header().Get("X-SHA256") != shaOf(body) {
		t.Errorf("X-SHA256 header = %q, want %s", rec.Header().Get("X-SHA256"), shaOf(body))
	}

	// The file index recorded the streaming digest and size.
	files, err := s.Files(tok)
	if err != nil || len(files) != 1 {
		t.Fatalf("Files = %+v (err %v), want 1 entry", files, err)
	}
	if files[0].Name != "sda1.img" || files[0].SHA256 != shaOf(body) || files[0].Size != int64(len(body)) {
		t.Errorf("index entry = %+v, want sda1.img/%s/%d", files[0], shaOf(body), len(body))
	}

	// The staged blob is byte-identical to what was streamed.
	p, err := s.StagingPath(tok, "sda1.img")
	if err != nil {
		t.Fatalf("StagingPath: %v", err)
	}
	got, err := os.ReadFile(p)
	if err != nil || string(got) != string(body) {
		t.Errorf("staged blob = (%q, %v), want %q", got, err, body)
	}
}

func TestStreamHandlerMethodNotAllowed(t *testing.T) {
	s := testStore(t)
	h := newStreamHandler(s, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/images/stream", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("GET status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}

func TestStreamHandlerAuth(t *testing.T) {
	const wantForbidden = "{\"error\":\"forbidden\"}\n"
	s := testStore(t)

	t.Run("missing token header", func(t *testing.T) {
		h := newStreamHandler(s, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, streamReq(t, "", "sda1.img", strings.NewReader("x"), shaOf([]byte("x")), "1"))
		if rec.Code != http.StatusForbidden {
			t.Errorf("status = %d, want %d", rec.Code, http.StatusForbidden)
		}
		if rec.Body.String() != wantForbidden {
			t.Errorf("body = %q, want %q", rec.Body.String(), wantForbidden)
		}
	})

	t.Run("unverified (PENDING) lease rejected", func(t *testing.T) {
		// Regression: stream auth must NOT consume or accept PENDING
		// leases — only tokens already consumed by /tasks/verify may
		// stream. The validator mirrors the server's state check.
		reject := func(string) (string, string, error) {
			return "", "", errors.New("lease is PENDING, not CONSUMED")
		}
		h := newStreamHandler(s, reject)
		rec := httptest.NewRecorder()
		body := strings.NewReader("x")
		h.ServeHTTP(rec, streamReq(t, "tok-pending", "sda1.img", body, shaOf([]byte("x")), "1"))
		if rec.Code != http.StatusForbidden {
			t.Errorf("status = %d, want %d", rec.Code, http.StatusForbidden)
		}
		if rec.Body.String() != wantForbidden {
			t.Errorf("body = %q, want %q", rec.Body.String(), wantForbidden)
		}
		// Nothing may be staged for the rejected token.
		if _, err := s.Files("tok-pending"); err == nil {
			t.Error("staging created for unverified token")
		}
	})

	t.Run("DEPLOY mode token rejected", func(t *testing.T) {
		reject := func(string) (string, string, error) {
			return "", "", errors.New("mode DEPLOY, want CAPTURE")
		}
		h := newStreamHandler(s, reject)
		rec := httptest.NewRecorder()
		body := strings.NewReader("x")
		h.ServeHTTP(rec, streamReq(t, "tok-deploy", "sda1.img", body, shaOf([]byte("x")), "1"))
		if rec.Code != http.StatusForbidden {
			t.Errorf("status = %d, want %d", rec.Code, http.StatusForbidden)
		}
	})
}

func TestStreamHandlerBadInputs(t *testing.T) {
	s := testStore(t)
	const tok = "tok-bad"

	tests := []struct {
		name      string
		partition string
		body      string
		sum       string
		size      string
	}{
		{"traversal name", "../evil", "x", shaOf([]byte("x")), "1"},
		{"absolute name", "/etc/passwd", "x", shaOf([]byte("x")), "1"},
		{"reserved manifest name", ManifestFile, "x", shaOf([]byte("x")), "1"},
		{"empty name", "", "x", shaOf([]byte("x")), "1"},
		{"malformed sha", "sda1.img", "x", "not-a-sha", "1"},
		{"short sha", "sda1.img", "x", "abcd", "1"},
		{"malformed size", "sda1.img", "x", shaOf([]byte("x")), "lots"},
		{"negative size", "sda1.img", "x", shaOf([]byte("x")), "-5"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newStreamHandler(s, nil)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, streamReq(t, tok, tt.partition, strings.NewReader(tt.body), tt.sum, tt.size))
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want %d (body %q)", rec.Code, http.StatusBadRequest, rec.Body.String())
			}
		})
	}
}

func TestStreamHandlerChecksumMismatchPurges(t *testing.T) {
	s := testStore(t)
	const tok = "tok-mismatch"
	body := []byte("real-bytes")

	// Stream two partitions; the second one lies about its digest.
	h := newStreamHandler(s, nil)
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, streamReq(t, tok, "sda1.img", strings.NewReader(string(body)), shaOf(body), fmt.Sprint(len(body))))
	if rec1.Code != http.StatusOK {
		t.Fatalf("first stream status = %d, want 200", rec1.Code)
	}

	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, streamReq(t, tok, "sda2.img", strings.NewReader(string(body)), shaOf([]byte("different")), fmt.Sprint(len(body))))
	if rec2.Code != http.StatusBadRequest {
		t.Fatalf("mismatch status = %d, want 400 (body %q)", rec2.Code, rec2.Body.String())
	}

	// AC4: the whole token staging area is purged — a revision may only be
	// promoted from a fully re-streamed set.
	if _, err := os.Stat(filepath.Join(s.Root(), "staging", tok)); !os.IsNotExist(err) {
		t.Errorf("staging dir survived checksum-mismatch purge: %v", err)
	}
}

func TestStreamHandlerDisconnectPurges(t *testing.T) {
	s := testStore(t)
	const tok = "tok-disconnect"

	h := newStreamHandler(s, nil)
	rec := httptest.NewRecorder()
	r := streamReq(t, tok, "sda1.img", &errorReader{data: []byte("partial"), err: io.ErrUnexpectedEOF}, shaOf([]byte("whatever")), "999")
	h.ServeHTTP(rec, r)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
	if _, err := os.Stat(filepath.Join(s.Root(), "staging", tok)); !os.IsNotExist(err) {
		t.Errorf("staging dir survived disconnect purge: %v", err)
	}
}

func TestStreamHandlerEmptyBody(t *testing.T) {
	s := testStore(t)
	const tok = "tok-empty"

	h := newStreamHandler(s, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, streamReq(t, tok, "sda1.img", strings.NewReader(""), shaOf(nil), "0"))
	if rec.Code != http.StatusBadRequest {
		t.Errorf("status = %d, want 400 (body %q)", rec.Code, rec.Body.String())
	}
}

// promoteFixture promotes a two-file revision and returns its directory.
func promoteFixture(t *testing.T, s *Store) (revDir string, revID, tok string) {
	t.Helper()
	tok = "550e8400-e29b-41d4-a716-446655440000"
	revID = "11111111-2222-4333-8444-555555555555"
	stageFile(t, s, tok, "sda1.img", []byte("partition-one"))
	stageFile(t, s, tok, "sda2.img", []byte("partition-two"))
	if _, err := s.Promote(tok, revID, "lab1", "de:ad:be:ef:00:01", 1); err != nil {
		t.Fatalf("Promote: %v", err)
	}
	dir, err := s.RevisionDir("lab1", "de:ad:be:ef:00:01", 1)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	return dir, revID, tok
}

func artifactReq(method, lab, mac, rev, file string) *http.Request {
	r := httptest.NewRequest(method, "/api/v1/images/"+lab+"/"+mac+"/"+rev+"/"+file, nil)
	r.SetPathValue("lab", lab)
	r.SetPathValue("mac", mac)
	r.SetPathValue("rev", rev)
	r.SetPathValue("file", file)
	return r
}

const (
	fixLab = "lab1"
	fixMac = "de:ad:be:ef:00:01"
)

func TestArtifactHandlerServes(t *testing.T) {
	s := testStore(t)
	revDir, revID, _ := promoteFixture(t, s)

	resolve := func(_ context.Context, id string) (string, string, int, error) {
		if id != revID {
			return "", "", 0, fmt.Errorf("unknown revision %s", id)
		}
		return fixLab, fixMac, 1, nil
	}
	h := &ArtifactHandler{Store: s, ResolveRevision: resolve}

	t.Run("manifest.json", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, artifactReq(http.MethodGet, fixLab, fixMac, revID, ManifestFile))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body %q)", rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", ct)
		}
		want, err := os.ReadFile(filepath.Join(revDir, ManifestFile))
		if err != nil {
			t.Fatalf("read manifest: %v", err)
		}
		if rec.Body.String() != string(want) {
			t.Errorf("body = %q, want %q", rec.Body.String(), want)
		}
	})

	t.Run("partition blob", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, artifactReq(http.MethodGet, fixLab, fixMac, revID, "sda1.img"))
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		if rec.Body.String() != "partition-one" {
			t.Errorf("body = %q, want %q", rec.Body.String(), "partition-one")
		}
	})

	t.Run("HEAD", func(t *testing.T) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, artifactReq(http.MethodHead, fixLab, fixMac, revID, "sda1.img"))
		if rec.Code != http.StatusOK {
			t.Errorf("HEAD status = %d, want 200", rec.Code)
		}
	})
}

func TestArtifactHandlerRejections(t *testing.T) {
	s := testStore(t)
	revDir, revID, _ := promoteFixture(t, s)

	resolve := func(_ context.Context, id string) (string, string, int, error) {
		if id != revID {
			return "", "", 0, fmt.Errorf("unknown revision %s", id)
		}
		return fixLab, fixMac, 1, nil
	}
	h := &ArtifactHandler{Store: s, ResolveRevision: resolve}

	tests := []struct {
		name          string
		method        string
		lab, mac, rev string
		file          string
		want          int
	}{
		{"unknown revision", http.MethodGet, fixLab, fixMac, "00000000-0000-4000-8000-000000000000", ManifestFile, http.StatusNotFound},
		{"lab mismatch", http.MethodGet, "other-lab", fixMac, revID, ManifestFile, http.StatusNotFound},
		{"mac mismatch", http.MethodGet, fixLab, "aa:bb:cc:dd:ee:ff", revID, ManifestFile, http.StatusNotFound},
		{"malformed url mac", http.MethodGet, fixLab, "not-a-mac", revID, ManifestFile, http.StatusNotFound},
		{"missing file", http.MethodGet, fixLab, fixMac, revID, "no-such.img", http.StatusNotFound},
		{"traversal file", http.MethodGet, fixLab, fixMac, revID, "..", http.StatusNotFound},
		{"reserved file", http.MethodGet, fixLab, fixMac, revID, "files.json", http.StatusNotFound},
		{"wrong method", http.MethodPost, fixLab, fixMac, revID, ManifestFile, http.StatusMethodNotAllowed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, artifactReq(tt.method, tt.lab, tt.mac, tt.rev, tt.file))
			if rec.Code != tt.want {
				t.Errorf("status = %d, want %d (body %q)", rec.Code, tt.want, rec.Body.String())
			}
		})
	}

	t.Run("directory request is 404", func(t *testing.T) {
		if err := os.MkdirAll(filepath.Join(revDir, "subdir"), 0o755); err != nil {
			t.Fatalf("mkdir: %v", err)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, artifactReq(http.MethodGet, fixLab, fixMac, revID, "subdir"))
		if rec.Code != http.StatusNotFound {
			t.Errorf("status = %d, want 404", rec.Code)
		}
	})
}
