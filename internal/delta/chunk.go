// Package delta implements the 4 MiB fixed-chunk block indexing and the
// zstd --patch-from differential sync of US-010.
//
// Chunk indexing is capture-time infrastructure: the imaging store hashes
// every 4 MiB chunk of a decompressed whole-disk image while the capture
// blob streams in (internal/imaging.StreamHandler), records the chunk map
// in a staging sidecar, and Promote embeds it in manifest.json. Delta sync
// then compares the chunk maps of two revisions, generates a zstd
// --patch-from payload between their raw images, and reconstructs the
// target image server-side without transferring unchanged chunks.
//
// The package is deliberately free of internal imports so both the imaging
// store and the HTTP layer can use it without import cycles.
package delta

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// ChunkSize is the fixed chunk size (4 MiB) mandated by PRD.json US-010.
// Chunks are aligned to the raw (decompressed) image: chunk i covers
// bytes [i*ChunkSize, (i+1)*ChunkSize), the last one possibly partial.
const ChunkSize = 4 << 20

// Chunk is one fixed-size chunk of a raw (decompressed) whole-disk image.
type Chunk struct {
	Offset int64  `json:"offset"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

// Accumulator hashes a byte stream into fixed-size Chunk entries as the
// bytes arrive. Write never fails; the final (partial) chunk is emitted by
// Result. It is not safe for concurrent use.
type Accumulator struct {
	buf    []byte
	chunks []Chunk
	off    int64
}

// NewAccumulator returns an Accumulator ready to hash a raw image stream.
func NewAccumulator() *Accumulator {
	return &Accumulator{buf: make([]byte, 0, ChunkSize)}
}

// Write implements io.Writer, buffering into ChunkSize blocks and flushing
// a completed chunk (its SHA-256) for every full block.
func (a *Accumulator) Write(p []byte) (int, error) {
	written := len(p)
	for len(p) > 0 {
		n := ChunkSize - len(a.buf)
		if n > len(p) {
			n = len(p)
		}
		a.buf = append(a.buf, p[:n]...)
		p = p[n:]
		if len(a.buf) == ChunkSize {
			a.flush()
		}
	}
	return written, nil
}

// flush hashes and records the buffered bytes as one chunk.
func (a *Accumulator) flush() {
	if len(a.buf) == 0 {
		return
	}
	sum := sha256.Sum256(a.buf)
	a.chunks = append(a.chunks, Chunk{
		Offset: a.off,
		Size:   int64(len(a.buf)),
		SHA256: hex.EncodeToString(sum[:]),
	})
	a.off += int64(len(a.buf))
	a.buf = a.buf[:0]
}

// Result flushes the final partial chunk and returns the total raw byte
// count together with the chunk map. Calling Result twice is safe (the
// second call is a no-op flush).
func (a *Accumulator) Result() (rawSize int64, chunks []Chunk) {
	a.flush()
	return a.off, a.chunks
}

// SidecarName is the hidden per-task file inside a staging directory that
// carries the chunk map of a streamed zstandard artifact from the stream
// handler to Promote. Like the .files.json meta file it starts with a dot,
// so it can never collide with a client-supplied artifact name.
const SidecarName = ".chunks.json"

// Sidecar is the on-disk shape of a staging chunk index. Promote validates
// it and embeds it in manifest.json (chunk_size / raw_size / chunks).
type Sidecar struct {
	ChunkSize int     `json:"chunk_size"`
	RawSize   int64   `json:"raw_size"`
	Chunks    []Chunk `json:"chunks"`
}

// WriteSidecar atomically writes the chunk index for rawSize bytes hashed
// into chunks into dir as SidecarName (temp file + rename).
func WriteSidecar(dir string, rawSize int64, chunks []Chunk) error {
	sc := Sidecar{ChunkSize: ChunkSize, RawSize: rawSize, Chunks: chunks}
	data, err := json.MarshalIndent(&sc, "", "  ")
	if err != nil {
		return fmt.Errorf("delta: marshal chunk sidecar: %w", err)
	}
	tmp := filepath.Join(dir, SidecarName+".tmp")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("delta: write chunk sidecar: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(dir, SidecarName)); err != nil {
		return fmt.Errorf("delta: rename chunk sidecar: %w", err)
	}
	return nil
}

// ReadSidecar loads the staging chunk index from dir. A missing sidecar is
// reported as (nil, nil): chunk indexing is optional (only .zst artifacts
// produce one), but a sidecar that exists must parse and validate.
func ReadSidecar(dir string) (*Sidecar, error) {
	data, err := os.ReadFile(filepath.Join(dir, SidecarName))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("delta: read chunk sidecar: %w", err)
	}
	var sc Sidecar
	if err := json.Unmarshal(data, &sc); err != nil {
		return nil, fmt.Errorf("delta: parse chunk sidecar: %w", err)
	}
	return &sc, nil
}

// Validate checks the sidecar's internal consistency: the chunk size must
// be the protocol constant, the map must be non-empty, chunk offsets must
// be contiguous from zero, every chunk must be a plausible size with a
// 64-hex-digit digest, and the chunks must cover exactly RawSize bytes.
func (sc *Sidecar) Validate() error {
	if sc.ChunkSize != ChunkSize {
		return fmt.Errorf("delta: sidecar chunk_size %d, want %d", sc.ChunkSize, ChunkSize)
	}
	if sc.RawSize <= 0 {
		return fmt.Errorf("delta: sidecar raw_size %d, want > 0", sc.RawSize)
	}
	if len(sc.Chunks) == 0 {
		return fmt.Errorf("delta: sidecar lists no chunks")
	}
	var off int64
	for i, c := range sc.Chunks {
		if c.Offset != off {
			return fmt.Errorf("delta: sidecar chunk %d offset %d, want %d", i, c.Offset, off)
		}
		if c.Size <= 0 || c.Size > ChunkSize {
			return fmt.Errorf("delta: sidecar chunk %d size %d out of range", i, c.Size)
		}
		if len(c.SHA256) != 64 {
			return fmt.Errorf("delta: sidecar chunk %d digest %q is not 64 hex chars", i, c.SHA256)
		}
		off += c.Size
	}
	if off != sc.RawSize {
		return fmt.Errorf("delta: sidecar chunks cover %d bytes, raw_size says %d", off, sc.RawSize)
	}
	return nil
}
