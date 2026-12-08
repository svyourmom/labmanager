package imaging

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strings"
)

// StreamHandler handles POST /api/v1/images/stream.
//
// The ephemeral worker (US-005) streams each artifact blob of a CAPTURE
// task as one request. In the whole-disk model a capture is a single
// disk.img.zst artifact. Required headers:
//
//	X-Lease-Token:     the task's lease token
//	X-Artifact-Name:   safe single-component file name for the blob
//	X-SHA256:          hex SHA-256 digest the client expects to send
//
// Optional: X-Size (decimal byte count; verified when present).
//
// The body is copied to the token's staging directory while a SHA-256
// digest and byte count are accumulated streaming-style (fixed-size
// buffers, no whole-file buffering). On success the computed digest and
// size are recorded in the token's file index and echoed in a JSON
// response. On any failure — checksum mismatch, premature disconnect,
// index error — the token's entire staging directory is purged and the
// worker must re-stream every artifact (fail-closed).
//
// Auth: the token must belong to a lease that is already CONSUMED (i.e.
// the worker verified it via /api/v1/tasks/verify first) and in CAPTURE
// mode. Validation is delegated to the ValidateToken callback so this
// package stays free of store dependencies.
type StreamHandler struct {
	Store         *Store
	ValidateToken func(token string) (labID, nodeMAC string, err error)
}

func (h *StreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	token := strings.TrimSpace(r.Header.Get("X-Lease-Token"))
	if token == "" {
		writeJSONError(w, "forbidden", http.StatusForbidden)
		return
	}

	// The lease must already be consumed by /api/v1/tasks/verify. A
	// PENDING (unverified) or non-CAPTURE token is rejected with the same
	// generic body the JSON API uses for every auth failure.
	if _, _, err := h.ValidateToken(token); err != nil {
		writeJSONError(w, "forbidden", http.StatusForbidden)
		return
	}

	artifact := r.Header.Get("X-Artifact-Name")
	if !validName(artifact) {
		writeJSONError(w, "invalid artifact name", http.StatusBadRequest)
		return
	}

	wantSum, err := parseSHA256Header(r.Header.Get("X-SHA256"))
	if err != nil {
		writeJSONError(w, "invalid X-SHA256 header", http.StatusBadRequest)
		return
	}
	var wantSize int64 = -1
	if raw := r.Header.Get("X-Size"); raw != "" {
		n, cerr := parseSizeHeader(raw)
		if cerr != nil {
			writeJSONError(w, "invalid X-Size header", http.StatusBadRequest)
			return
		}
		wantSize = n
	}

	src, err := h.Store.StagingPath(token, artifact)
	if err != nil {
		writeJSONError(w, "forbidden", http.StatusForbidden)
		return
	}
	if err := os.MkdirAll(filepath.Dir(src), 0o755); err != nil {
		writeJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}
	f, err := os.OpenFile(src, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		log.Printf("imaging: open staging file %q: %v", src, err)
		writeJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}

	hw := &countingHash{w: f, h: sha256.New()}
	_, copyErr := io.Copy(hw, r.Body)

	syncErr := f.Sync()
	closeErr := f.Close()
	if copyErr != nil || syncErr != nil || closeErr != nil {
		// Premature disconnect or write failure: the capture is broken.
		// Purge the whole token staging area (AC4) and make the worker
		// re-stream everything.
		if perr := h.Store.PurgeStaging(token); perr != nil {
			log.Printf("imaging: purge staging after failed stream: %v", perr)
		}
		if copyErr != nil {
			log.Printf("imaging: stream %q aborted: %v", artifact, copyErr)
			writeJSONError(w, "stream aborted", http.StatusBadRequest)
			return
		}
		if syncErr != nil {
			log.Printf("imaging: fsync staging file: %v", syncErr)
		}
		if closeErr != nil {
			log.Printf("imaging: close staging file: %v", closeErr)
		}
		writeJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}

	if hw.n == 0 {
		// A zero-byte artifact is never legitimate; fail closed.
		_ = h.Store.PurgeStaging(token)
		writeJSONError(w, "empty artifact", http.StatusBadRequest)
		return
	}

	gotSum := hex.EncodeToString(hw.h.Sum(nil))
	if gotSum != wantSum || (wantSize >= 0 && hw.n != wantSize) {
		// Checksum validation failed: AC4 — abort and clean up.
		if perr := h.Store.PurgeStaging(token); perr != nil {
			log.Printf("imaging: purge staging after checksum mismatch: %v", perr)
		}
		log.Printf("imaging: checksum mismatch for %q: got %s/%d bytes, want %s/%d bytes",
			artifact, gotSum, hw.n, wantSum, wantSize)
		writeJSONError(w, "checksum mismatch", http.StatusBadRequest)
		return
	}

	if err := h.Store.RecordStream(token, FileInfo{Name: artifact, SHA256: gotSum, Size: hw.n}); err != nil {
		_ = h.Store.PurgeStaging(token)
		log.Printf("imaging: record stream for token: %v", err)
		writeJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("X-SHA256", gotSum)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"name":   artifact,
		"sha256": gotSum,
		"size":   hw.n,
	})
}

// countingHash writes through to an underlying writer while accumulating a
// SHA-256 digest and byte count — both computed streaming-style as the
// request body arrives.
type countingHash struct {
	w io.Writer
	h hash.Hash
	n int64
}

func (cw *countingHash) Write(p []byte) (int, error) {
	n, err := cw.w.Write(p)
	if n > 0 {
		cw.h.Write(p[:n])
		cw.n += int64(n)
	}
	return n, err
}

// RevisionResolver maps a revision UUID (as emitted by the verify API) to
// its canonical location. Implemented by the server over the store.
type RevisionResolver func(ctx context.Context, revisionID string) (labID, nodeMAC string, seq int, err error)

// ArtifactHandler serves GET /api/v1/images/{lab}/{mac}/{rev}/{file}.
//
// The {rev} segment is the revision's UUID (the same value the verify API
// advertises in its artifact URLs). The UUID — never the URL path — decides
// where bytes are read from: the handler resolves it to the canonical
// (lab, mac, seq) via the store, cross-checks the URL components, and only
// then serves from the validated revision directory. Missing files,
// unknown revisions, and mismatched URL components all produce the same
// generic 404.
//
// Serving is unauthenticated by design (LAN-local control plane, project
// decision for US-004); the manifest intentionally carries no secret.
type ArtifactHandler struct {
	Store           *Store
	ResolveRevision RevisionResolver
}

func (h *ArtifactHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	labID := r.PathValue("lab")
	mac := r.PathValue("mac")
	revID := r.PathValue("rev")
	file := r.PathValue("file")

	notFound := func() { writeJSONError(w, "not found", http.StatusNotFound) }

	if !validComponent(labID) || !validComponent(revID) || !serveName(file) {
		notFound()
		return
	}

	// Resolve the revision UUID against the store; the URL only supplies
	// the shape, the database supplies the truth.
	resLab, resMAC, seq, err := h.ResolveRevision(r.Context(), revID)
	if err != nil {
		notFound()
		return
	}
	if resLab != labID {
		notFound()
		return
	}
	urlMAC, err1 := CleanMAC(mac)
	dbMAC, err2 := CleanMAC(resMAC)
	if err1 != nil || err2 != nil || urlMAC != dbMAC {
		notFound()
		return
	}

	revDir, err := h.Store.RevisionDir(resLab, resMAC, seq)
	if err != nil {
		notFound()
		return
	}

	// Mandatory path containment: the joined path must stay inside the
	// revision directory.
	full := filepath.Join(revDir, file)
	if !strings.HasPrefix(full, revDir+string(os.PathSeparator)) {
		notFound()
		return
	}

	f, err := os.Open(full)
	if err != nil {
		if os.IsNotExist(err) {
			notFound()
			return
		}
		log.Printf("imaging: open artifact %q: %v", full, err)
		writeJSONError(w, "internal error", http.StatusInternalServerError)
		return
	}
	defer f.Close() //nolint:errcheck // read-only artifact

	st, err := f.Stat()
	if err != nil || st.IsDir() {
		notFound()
		return
	}

	if ct := contentTypeFor(file); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	http.ServeContent(w, r, file, st.ModTime(), f)
}

// contentTypeFor maps artifact file names to content types.
func contentTypeFor(name string) string {
	switch strings.ToLower(filepath.Ext(name)) {
	case ".json":
		return "application/json"
	default:
		return "application/octet-stream"
	}
}

// parseSHA256Header validates a 64-character hex SHA-256 header value.
func parseSHA256Header(raw string) (string, error) {
	raw = strings.ToLower(strings.TrimSpace(raw))
	if len(raw) != 64 {
		return "", fmt.Errorf("imaging: bad sha256 header length")
	}
	if _, err := hex.DecodeString(raw); err != nil {
		return "", fmt.Errorf("imaging: bad sha256 header: %w", err)
	}
	return raw, nil
}

// parseSizeHeader parses a non-negative decimal byte count.
func parseSizeHeader(raw string) (int64, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, fmt.Errorf("imaging: empty size")
	}
	var n int64
	if _, err := fmt.Sscanf(raw, "%d", &n); err != nil || n < 0 || fmt.Sprintf("%d", n) != raw {
		return 0, fmt.Errorf("imaging: bad size %q", raw)
	}
	return n, nil
}

// writeJSONError writes a small JSON error body.
func writeJSONError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
