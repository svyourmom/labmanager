package delta

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// zstdBinary returns the zstd CLI used for patch generation and application.
// It is configurable through LABMANAGER_ZSTD (absolute path or PATH lookup);
// the default is "zstd". The CLI is a hard dependency of differential sync:
// klauspost/compress has no --patch-from support, and a pure-Go fallback
// would change the payload format, so a missing binary fails closed instead.
func zstdBinary() string {
	if v := strings.TrimSpace(os.Getenv("LABMANAGER_ZSTD")); v != "" {
		return v
	}
	return "zstd"
}

// Patch generates a zstd --patch-from differential payload: applying it to
// baseRaw reconstructs targetRaw byte-for-byte. Both images are plain files
// on local disk; out is the patch file to write (created/overwritten).
//
// zstd refuses to patch a file against itself, so callers must short-circuit
// identical images before calling (see Compare).
func Patch(ctx context.Context, baseRaw, targetRaw, out string) error {
	return runZstd(ctx, "--patch-from="+baseRaw, targetRaw, "-o", out)
}

// ApplyPatch reconstructs the target image from baseRaw plus a patch file
// produced by Patch, writing the result to out.
func ApplyPatch(ctx context.Context, baseRaw, patch, out string) error {
	return runZstd(ctx, "-d", "--patch-from="+baseRaw, patch, "-o", out)
}

// runZstd invokes the zstd CLI with the given arguments, failing closed when
// the binary cannot be located. The command's stderr is folded into the
// error so operators see why zstd refused.
func runZstd(ctx context.Context, args ...string) error {
	bin := zstdBinary()
	if _, err := exec.LookPath(bin); err != nil {
		return fmt.Errorf("delta: zstd binary %q not available (set LABMANAGER_ZSTD): %w", bin, err)
	}
	full := append([]string{"-q", "-f"}, args...)
	cmd := exec.CommandContext(ctx, bin, full...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("delta: %s %s: %w: %s", bin, strings.Join(full, " "), err, msg)
		}
		return fmt.Errorf("delta: %s %s: %w", bin, strings.Join(full, " "), err)
	}
	return nil
}

// ErrNoPatchNeeded reports that base and target are byte-identical, so no
// differential payload exists (zstd cannot patch a file against itself).
var ErrNoPatchNeeded = errors.New("delta: revisions are byte-identical; nothing to patch")
