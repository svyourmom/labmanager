package delta

import (
	"context"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// --- Accumulator: fixed-chunk indexing of a raw image stream.

// expectedChunks computes the chunk map the Accumulator must produce for
// data: contiguous ChunkSize blocks, the last one possibly partial.
func expectedChunks(t *testing.T, data []byte) []Chunk {
	t.Helper()
	var out []Chunk
	var off int64
	for off < int64(len(data)) {
		end := off + ChunkSize
		if end > int64(len(data)) {
			end = int64(len(data))
		}
		sum := sha256.Sum256(data[off:end])
		out = append(out, Chunk{
			Offset: off,
			Size:   end - off,
			SHA256: hex.EncodeToString(sum[:]),
		})
		off = end
	}
	return out
}

func TestAccumulatorChunkBoundaries(t *testing.T) {
	// Data sizes around the chunk boundary, written in several odd write
	// sizes: the chunk map must not depend on how the stream is cut.
	sizes := []int{1, ChunkSize - 1, ChunkSize, ChunkSize + 1, 2*ChunkSize + 4096}
	writeSizes := []int{1, 7, 4096, 1 << 20}
	for _, size := range sizes {
		data := make([]byte, size)
		if _, err := cryptorand.Read(data); err != nil {
			t.Fatal(err)
		}
		want := expectedChunks(t, data)
		for _, ws := range writeSizes {
			// Keep the 1-byte-write case bounded: it is the slowest path
			// and the boundary behavior is already covered on small data.
			if ws <= 7 && size > ChunkSize+1 {
				continue
			}
			acc := NewAccumulator()
			for off := 0; off < len(data); off += ws {
				end := off + ws
				if end > len(data) {
					end = len(data)
				}
				n, err := acc.Write(data[off:end])
				if err != nil || n != end-off {
					t.Fatalf("size %d write size %d: Write = (%d, %v)", size, ws, n, err)
				}
			}
			gotSize, got := acc.Result()
			if gotSize != int64(size) {
				t.Fatalf("size %d write size %d: raw size = %d", size, ws, gotSize)
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("size %d write size %d: chunk map mismatch\n got: %v\nwant: %v", size, ws, got, want)
			}
			// Result is idempotent (a second call must not double-flush).
			if gotSize2, got2 := acc.Result(); gotSize2 != gotSize || len(got2) != len(got) {
				t.Fatalf("size %d write size %d: second Result differs", size, ws)
			}
		}
	}
}

func TestAccumulatorEmpty(t *testing.T) {
	// An empty stream produces no chunks. The imaging store rejects zero-raw
	// artifacts before a sidecar is ever written, so this shape never ships.
	acc := NewAccumulator()
	size, chunks := acc.Result()
	if size != 0 || len(chunks) != 0 {
		t.Fatalf("empty accumulator: (%d, %v), want (0, none)", size, chunks)
	}
}

func TestAccumulatorDigestsAreStable(t *testing.T) {
	// The same bytes always hash to the same chunk map (delta sync relies
	// on digests being reproducible across processes).
	data := make([]byte, ChunkSize+123)
	if _, err := cryptorand.Read(data); err != nil {
		t.Fatal(err)
	}
	var first, second []Chunk
	for i := 0; i < 2; i++ {
		acc := NewAccumulator()
		acc.Write(data)
		_, chunks := acc.Result()
		if i == 0 {
			first = chunks
		} else {
			second = chunks
		}
	}
	if fmt.Sprint(first) != fmt.Sprint(second) {
		t.Fatal("chunk maps differ across runs of the same data")
	}
}

// --- Sidecar: staging round-trip and validation.

func TestSidecarRoundtrip(t *testing.T) {
	dir := t.TempDir()
	data := make([]byte, 2*ChunkSize+77)
	if _, err := cryptorand.Read(data); err != nil {
		t.Fatal(err)
	}
	acc := NewAccumulator()
	acc.Write(data)
	rawSize, chunks := acc.Result()

	if err := WriteSidecar(dir, rawSize, chunks); err != nil {
		t.Fatalf("WriteSidecar: %v", err)
	}
	sc, err := ReadSidecar(dir)
	if err != nil {
		t.Fatalf("ReadSidecar: %v", err)
	}
	if sc == nil {
		t.Fatal("ReadSidecar = nil, want the written sidecar")
	}
	if sc.ChunkSize != ChunkSize || sc.RawSize != rawSize || len(sc.Chunks) != len(chunks) {
		t.Fatalf("sidecar = %+v, want chunk_size %d raw_size %d %d chunks",
			sc, ChunkSize, rawSize, len(chunks))
	}
	if fmt.Sprint(sc.Chunks) != fmt.Sprint(chunks) {
		t.Fatal("sidecar chunks differ from the accumulator's map")
	}
	if err := sc.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	// The tmp file must not survive the atomic rename.
	if _, err := os.Stat(filepath.Join(dir, SidecarName+".tmp")); !os.IsNotExist(err) {
		t.Errorf("sidecar tmp file survived: %v", err)
	}
}

func TestReadSidecarMissing(t *testing.T) {
	// A missing sidecar is (nil, nil): chunk indexing is optional, only
	// .zst artifacts produce one.
	sc, err := ReadSidecar(t.TempDir())
	if sc != nil || err != nil {
		t.Fatalf("ReadSidecar on empty dir = (%v, %v), want (nil, nil)", sc, err)
	}
}

func TestSidecarValidateRejectsCorruption(t *testing.T) {
	good := func() *Sidecar {
		data := make([]byte, ChunkSize+10)
		acc := NewAccumulator()
		acc.Write(data)
		rawSize, chunks := acc.Result()
		return &Sidecar{ChunkSize: ChunkSize, RawSize: rawSize, Chunks: chunks}
	}
	cases := []struct {
		name   string
		mutate func(*Sidecar)
	}{
		{"wrong chunk size", func(sc *Sidecar) { sc.ChunkSize = 1 << 20 }},
		{"zero raw size", func(sc *Sidecar) { sc.RawSize = 0 }},
		{"negative raw size", func(sc *Sidecar) { sc.RawSize = -1 }},
		{"no chunks", func(sc *Sidecar) { sc.Chunks = nil }},
		{"gap in offsets", func(sc *Sidecar) { sc.Chunks[1].Offset += 1 }},
		{"zero-size chunk", func(sc *Sidecar) { sc.Chunks[0].Size = 0 }},
		{"oversized chunk", func(sc *Sidecar) { sc.Chunks[0].Size = ChunkSize + 1 }},
		{"short digest", func(sc *Sidecar) { sc.Chunks[0].SHA256 = "deadbeef" }},
		{"chunks under-cover raw_size", func(sc *Sidecar) { sc.RawSize += 1 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sc := good()
			tc.mutate(sc)
			if err := sc.Validate(); err == nil {
				t.Fatal("Validate accepted a corrupt sidecar")
			}
		})
	}
}

// --- Compare: chunk-map diffing.

func mapFor(data []byte) []Chunk {
	acc := NewAccumulator()
	acc.Write(data)
	_, chunks := acc.Result()
	return chunks
}

func TestCompareIdentical(t *testing.T) {
	data := make([]byte, ChunkSize+5)
	base, target := mapFor(data), mapFor(data)
	d, err := Compare(base, target)
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if !d.Identical || len(d.ChangedChunks) != 0 {
		t.Fatalf("diff = %+v, want identical with no changes", d)
	}
	if d.BaseRawSize != int64(len(data)) || d.TargetRawSize != int64(len(data)) {
		t.Fatalf("raw sizes = (%d, %d), want %d", d.BaseRawSize, d.TargetRawSize, len(data))
	}
}

func TestCompareChangedChunk(t *testing.T) {
	baseData := make([]byte, 2*ChunkSize)
	targetData := make([]byte, 2*ChunkSize)
	// Change one byte in the second chunk.
	targetData[ChunkSize+10] = 0xFF
	d, err := Compare(mapFor(baseData), mapFor(targetData))
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if d.Identical {
		t.Fatal("diff reports identical, want changed")
	}
	if len(d.ChangedChunks) != 1 || d.ChangedChunks[0] != 1 {
		t.Fatalf("changed chunks = %v, want [1]", d.ChangedChunks)
	}
	if d.ChangedBytes != ChunkSize {
		t.Fatalf("changed bytes = %d, want %d", d.ChangedBytes, ChunkSize)
	}
}

func TestCompareTrailingContentChange(t *testing.T) {
	// Same chunk count, but the final partial chunk differs: the trailing
	// change must still be detected (digest comparison, not just count).
	baseData := []byte(strings.Repeat("a", 1000))
	targetData := []byte(strings.Repeat("a", 999) + "b")
	d, err := Compare(mapFor(baseData), mapFor(targetData))
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if d.Identical || len(d.ChangedChunks) != 1 || d.ChangedChunks[0] != 0 {
		t.Fatalf("diff = %+v, want chunk 0 changed", d)
	}
}

func TestCompareDifferentSizes(t *testing.T) {
	baseData := make([]byte, ChunkSize)
	targetData := make([]byte, 2*ChunkSize) // grew by one full chunk
	d, err := Compare(mapFor(baseData), mapFor(targetData))
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if d.Identical {
		t.Fatal("diff reports identical for different sizes")
	}
	// The extra chunk counts as changed on the target side.
	if len(d.ChangedChunks) != 1 || d.ChangedChunks[0] != 1 {
		t.Fatalf("changed chunks = %v, want [1]", d.ChangedChunks)
	}

	// Shrinking the target: no positional chunk differs, but the raw sizes
	// do — never reported as identical.
	d, err = Compare(mapFor(targetData), mapFor(baseData))
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if d.Identical {
		t.Fatal("shrink reported identical")
	}
}

func TestCompareRejectsInvalidMaps(t *testing.T) {
	good := mapFor(make([]byte, 10))
	cases := []struct {
		name string
		base []Chunk
		tgt  []Chunk
	}{
		{"empty base", nil, good},
		{"empty target", good, nil},
		{"bad offset", []Chunk{{Offset: 5, Size: 10, SHA256: strings.Repeat("a", 64)}}, good},
		{"bad digest", []Chunk{{Offset: 0, Size: 10, SHA256: "nope"}}, good},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Compare(tc.base, tc.tgt); err == nil {
				t.Fatal("Compare accepted an invalid chunk map")
			}
		})
	}
}

// --- zstd CLI: patch generation and application.

// requireZstd skips the test when the zstd CLI (a hard dependency of
// differential sync) is not available.
func requireZstd(t *testing.T) {
	t.Helper()
	bin := zstdBinary()
	if _, err := exec.LookPath(bin); err != nil {
		t.Skipf("zstd CLI %q not available: %v", bin, err)
	}
}

func TestPatchApplyRoundtrip(t *testing.T) {
	requireZstd(t)
	dir := t.TempDir()

	base := make([]byte, 1<<20) // 1 MiB
	if _, err := cryptorand.Read(base); err != nil {
		t.Fatal(err)
	}
	target := make([]byte, len(base))
	copy(target, base)
	// Modify ~64 KiB in the middle.
	rng := mathrand.New(mathrand.NewPCG(1, 2))
	for i := 0; i < 16; i++ {
		off := rng.IntN(len(target) - 4096)
		cryptorand.Read(target[off : off+4096])
	}

	basePath := filepath.Join(dir, "base.img")
	targetPath := filepath.Join(dir, "target.img")
	patchPath := filepath.Join(dir, "delta.patch")
	outPath := filepath.Join(dir, "out.img")
	if err := os.WriteFile(basePath, base, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetPath, target, 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := Patch(ctx, basePath, targetPath, patchPath); err != nil {
		t.Fatalf("Patch: %v", err)
	}
	patchInfo, err := os.Stat(patchPath)
	if err != nil {
		t.Fatalf("stat patch: %v", err)
	}
	if patchInfo.Size() >= int64(len(target)) {
		t.Fatalf("patch is %d bytes, target only %d: no delta reduction", patchInfo.Size(), len(target))
	}

	if err := ApplyPatch(ctx, basePath, patchPath, outPath); err != nil {
		t.Fatalf("ApplyPatch: %v", err)
	}
	out, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read reconstruction: %v", err)
	}
	baseSum, targetSum := sha256.Sum256(base), sha256.Sum256(target)
	if sha256.Sum256(out) != targetSum {
		t.Fatalf("reconstruction sha %x, target sha %x (base sha %x): not byte-identical",
			sha256.Sum256(out), targetSum, baseSum)
	}
}

func TestPatchIdenticalRejected(t *testing.T) {
	requireZstd(t)
	// zstd refuses to patch a file against itself; the DeltaService
	// short-circuits identical revisions before calling Patch (see
	// Compare). This test pins the CLI behavior the short-circuit exists for.
	dir := t.TempDir()
	data := []byte("some whole-disk content")
	p := filepath.Join(dir, "img")
	out := filepath.Join(dir, "patch")
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := Patch(context.Background(), p, p, out); err == nil {
		t.Fatal("Patch against itself succeeded, want zstd refusal")
	}
}

func TestZstdBinaryMissingFailsClosed(t *testing.T) {
	// A missing zstd binary must fail closed, not silently produce nothing.
	t.Setenv("LABMANAGER_ZSTD", filepath.Join(t.TempDir(), "no-such-zstd"))
	err := Patch(context.Background(), "a", "b", "c")
	if err == nil || !strings.Contains(err.Error(), "not available") {
		t.Fatalf("Patch with missing binary = %v, want a fail-closed error", err)
	}
}

// TestBenchmarkDeltaAC4 is the US-010 acceptance benchmark: modify ~5% of a
// 100 MiB image, confirm the differential payload is far smaller than the
// full image, and verify the reconstruction is byte-for-byte identical
// (SHA-256 equality).
func TestBenchmarkDeltaAC4(t *testing.T) {
	requireZstd(t)
	const (
		imageSize    = 100 << 20 // 100 MiB
		modifyFrac   = 20        // ~5% of the image
		patchMaxSize = 20 << 20  // the patch must stay under 20% of the image
	)

	dir := t.TempDir()
	base := make([]byte, imageSize)
	if _, err := cryptorand.Read(base); err != nil {
		t.Fatal(err)
	}
	target := make([]byte, imageSize)
	copy(target, base)

	// Scatter ~5 MiB of modifications in 4 KiB blocks (deterministic seed:
	// the benchmark must be reproducible).
	rng := mathrand.New(mathrand.NewPCG(0xDEADBEEF, 0xCAFEBABE))
	const block = 4096
	blocks := imageSize / block / modifyFrac // 5 MiB worth of blocks
	for i := 0; i < blocks; i++ {
		off := rng.IntN(imageSize - block)
		cryptorand.Read(target[off : off+block])
	}

	basePath := filepath.Join(dir, "base.img")
	targetPath := filepath.Join(dir, "target.img")
	patchPath := filepath.Join(dir, "delta.patch")
	outPath := filepath.Join(dir, "reconstructed.img")
	if err := os.WriteFile(basePath, base, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(targetPath, target, 0o644); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	if err := Patch(ctx, basePath, targetPath, patchPath); err != nil {
		t.Fatalf("Patch: %v", err)
	}
	patchInfo, err := os.Stat(patchPath)
	if err != nil {
		t.Fatalf("stat patch: %v", err)
	}
	t.Logf("AC4 benchmark: 100 MiB image, ~%d%% modified -> patch %d bytes (%.2f%% of full)",
		blocks*block*100/imageSize, patchInfo.Size(), float64(patchInfo.Size())*100/imageSize)
	if patchInfo.Size() >= patchMaxSize {
		t.Fatalf("patch is %d bytes, want < %d (delta sync not effective)", patchInfo.Size(), patchMaxSize)
	}

	if err := ApplyPatch(ctx, basePath, patchPath, outPath); err != nil {
		t.Fatalf("ApplyPatch: %v", err)
	}
	outSum, err := hashFileSHA(outPath)
	if err != nil {
		t.Fatalf("hash reconstruction: %v", err)
	}
	targetSum, err := hashFileSHA(targetPath)
	if err != nil {
		t.Fatalf("hash target: %v", err)
	}
	if outSum != targetSum {
		t.Fatalf("reconstruction sha256 %s != target sha256 %s", outSum, targetSum)
	}
}

func hashFileSHA(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
