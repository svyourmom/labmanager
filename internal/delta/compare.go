package delta

import "fmt"

// Diff is the result of Compare: which fixed-size chunks of a target image
// differ from its base. Unchanged chunks never need to be transferred; the
// zstd --patch-from payload compresses exactly the delta.
type Diff struct {
	BaseRawSize   int64 `json:"base_raw_size"`
	TargetRawSize int64 `json:"target_raw_size"`
	BaseChunks    int   `json:"base_chunks"`
	TargetChunks  int   `json:"target_chunks"`
	ChangedChunks []int `json:"changed_chunks"` // indices into the target chunk map
	ChangedBytes  int64 `json:"changed_bytes"`  // total size of changed chunks
	Identical     bool  `json:"identical"`      // true when no chunk differs
}

// Compare compares two chunk maps of raw whole-disk images and reports the
// target chunk indices whose content differs from the base.
//
// Chunk maps are ordered and contiguous (see Accumulator), so comparison is
// positional: chunk i of base vs chunk i of target. A chunk differs when its
// SHA-256 differs; chunks present only in one map (images of different raw
// sizes) count as changed on the side that has them. The final partial chunk
// is compared by digest, so trailing content changes are detected even when
// the chunk count is equal.
func Compare(base, target []Chunk) (Diff, error) {
	if err := validateMap(base, "base"); err != nil {
		return Diff{}, fmt.Errorf("delta: base chunk map: %w", err)
	}
	if err := validateMap(target, "target"); err != nil {
		return Diff{}, fmt.Errorf("delta: target chunk map: %w", err)
	}
	d := Diff{
		BaseChunks:    len(base),
		TargetChunks:  len(target),
		BaseRawSize:   totalSize(base),
		TargetRawSize: totalSize(target),
	}
	n := len(base)
	if len(target) < n {
		n = len(target)
	}
	for i := 0; i < n; i++ {
		if base[i].SHA256 != target[i].SHA256 || base[i].Size != target[i].Size {
			d.ChangedChunks = append(d.ChangedChunks, i)
			d.ChangedBytes += target[i].Size
		}
	}
	// Chunks beyond the shorter map exist only on one side: always changed.
	for i := n; i < len(target); i++ {
		d.ChangedChunks = append(d.ChangedChunks, i)
		d.ChangedBytes += target[i].Size
	}
	d.Identical = len(d.ChangedChunks) == 0 && d.BaseRawSize == d.TargetRawSize
	return d, nil
}

// validateMap checks a chunk map for the contiguity invariants the
// Accumulator guarantees, so Compare can rely on positional matching.
func validateMap(chunks []Chunk, side string) error {
	if len(chunks) == 0 {
		return fmt.Errorf("%s map is empty", side)
	}
	var off int64
	for i, c := range chunks {
		if c.Offset != off {
			return fmt.Errorf("%s chunk %d offset %d, want %d", side, i, c.Offset, off)
		}
		if c.Size <= 0 || c.Size > ChunkSize {
			return fmt.Errorf("%s chunk %d size %d out of range", side, i, c.Size)
		}
		if len(c.SHA256) != 64 {
			return fmt.Errorf("%s chunk %d digest is not 64 hex chars", side, i)
		}
		off += c.Size
	}
	return nil
}

// totalSize sums the sizes of a chunk map.
func totalSize(chunks []Chunk) int64 {
	var n int64
	for _, c := range chunks {
		n += c.Size
	}
	return n
}
