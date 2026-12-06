package imaging

import (
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// StreamHandler handles POST /api/v1/images/stream.
//
// It reads the partition blob from the request body, writes it into a
// staging file (named by the "X-Partition-Name" header, or "partition"
// as default), accumulates a SHA-256 digest, and returns the computed
// digest to the client.
//
// Auth: requires a valid CONSUMED/CAPTURE lease token supplied in the
// "X-Lease-Token" header. The token is validated by an external
// callback.
type StreamHandler struct {
	Store         *Store
	ValidateToken func(token string) (labID, nodeMAC string, err error)
}

func (h *StreamHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	token := r.Header.Get("X-Lease-Token")
	if token == "" {
		writeJSONError(w, "forbidden", http.StatusForbidden)
		return
	}

	// Validate the lease token via external callback.
	_, _, err := h.ValidateToken(token)
	if err != nil {
		writeJSONError(w, "forbidden", http.StatusForbidden)
		return
	}

	fileName := r.Header.Get("X-Partition-Name")
	if fileName == "" {
		fileName = "partition"
	}

	// Open the staging file.
	writer, err := h.Store.OpenStaging(token, fileName)
	if err != nil {
		writeJSONError(w, "failed to open staging", http.StatusInternalServerError)
		return
	}

	hash := writer.Hash()
	_, err = io.Copy(writer, r.Body)
	if err != nil {
		_ = writer.Close()
		_ = h.Store.RemoveStaging(token)
		writeJSONError(w, "failed to write partition", http.StatusInternalServerError)
		return
	}

	if err := writer.Close(); err != nil {
		_ = h.Store.RemoveStaging(token)
		writeJSONError(w, "failed to close staging", http.StatusInternalServerError)
		return
	}

	// Return the computed SHA-256 digest.
	digest := hex.EncodeToString(hash.Sum(nil))
	w.Header().Set("X-SHA256", digest)
	w.WriteHeader(http.StatusOK)
}

// ArtifactHandler handles GET /api/v1/images/{lab}/{mac}/{rev}/{file}.
//
// It serves files from the imaging store's revision directory. The path
// is validated to prevent directory traversal attacks.
type ArtifactHandler struct {
	Store *Store
}

func (h *ArtifactHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// Extract path components after /api/v1/images/
	prefix := "/api/v1/images/"
	path := strings.TrimPrefix(r.URL.Path, prefix)
	if path == r.URL.Path || path == "" {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}

	// Split into lab, mac, rev, file.
	parts := strings.SplitN(path, "/", 4)
	if len(parts) < 4 {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}

	labID := parts[0]
	mac := parts[1]
	rev := parts[2]
	fileName := parts[3]

	// Validate URL components.
	if !isValidComponent(labID) || !isValidComponent(mac) || !isValidComponent(rev) {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}
	if fileName == "" {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}

	// Resolve the revision directory using the store.
	macClean := NormaliseMAC(mac)
	seqStr := strings.TrimPrefix(rev, "rev_")
	seq, err := strconv.Atoi(seqStr)
	if err != nil || seq < 0 {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}

	revDir := h.Store.RevDir(labID, mac, macClean, seq)

	// Path traversal protection: use filepath.Base and verify the resolved
	// path stays within revDir.
	cleanName := filepath.Base(fileName)
	if cleanName == "" || cleanName == "." || cleanName == ".." {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}

	// Double-check: the resolved path must start with revDir.
	resolved := filepath.Join(revDir, cleanName)
	if !strings.HasPrefix(resolved, revDir) {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}

	// Serve the file.
	reader, err := os.Open(resolved)
	if err != nil {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}
	defer reader.Close()

	stat, err := reader.Stat()
	if err != nil {
		writeJSONError(w, "not found", http.StatusNotFound)
		return
	}

	http.ServeContent(w, r, cleanName, stat.ModTime(), reader)
}

// isValidComponent checks that a URL path component is safe (no path
// separators, no dots at start/end, no excessive length).
func isValidComponent(s string) bool {
	if s == "" || len(s) > 255 {
		return false
	}
	if s[0] == '.' || s[len(s)-1] == '.' {
		return false
	}
	if strings.Contains(s, "/") || strings.Contains(s, "\\") {
		return false
	}
	return true
}

// writeJSONError writes a JSON error response.
func writeJSONError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}
