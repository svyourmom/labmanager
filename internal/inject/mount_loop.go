package inject

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// LoopMounter is the production Mounter: it attaches the whole-disk image
// through the kernel loop driver (losetup --partscan) and mounts the first
// partition carrying a non-FAT filesystem. ESP-like FAT partitions are
// skipped so injection targets the data filesystem, mirroring the
// fail-closed rules of the deploy path. labmanagerd must run with the
// privileges mount(8) requires (root); Mount fails closed with the
// underlying tool's error otherwise.
//
// Requires util-linux (losetup, blkid, mount) and a kernel with loop
// partition scanning. This code path needs real /dev/loop* devices and is
// therefore verified on real hardware (US-011); the pipeline itself is
// exercised everywhere through FixtureMounter.
type LoopMounter struct{}

// Mount attaches diskImg and returns a View of its first mountable
// partition filesystem. The View's Close unmounts the partition and detaches
// the loop device.
func (LoopMounter) Mount(ctx context.Context, diskImg string) (View, error) {
	if _, err := exec.LookPath("blkid"); err != nil {
		return nil, fmt.Errorf("blkid not found (%w): labmanagerd requires util-linux (losetup/blkid/mount)", err)
	}
	out, err := exec.CommandContext(ctx, "losetup", "--find", "--show", "--partscan", diskImg).Output()
	if err != nil {
		return nil, fmt.Errorf("losetup: %w", err)
	}
	loopDev := strings.TrimSpace(string(out))
	if loopDev == "" {
		return nil, errors.New("losetup: empty device name")
	}

	parts, err := partitionDevices(loopDev)
	if err != nil {
		detachLoop(loopDev)
		return nil, err
	}
	for _, dev := range parts {
		typ, terr := filesystemType(dev)
		if terr != nil {
			continue // no readable superblock / unknown type: not a candidate
		}
		switch typ {
		case "vfat", "fat12", "fat16", "fat32", "exfat":
			continue // ESP-like: never the injection target
		}
		dir, derr := os.MkdirTemp("", "labmanager-inject-")
		if derr != nil {
			detachLoop(loopDev)
			return nil, derr
		}
		if err := exec.CommandContext(ctx, "mount", dev, dir).Run(); err != nil {
			_ = os.Remove(dir)
			continue
		}
		return &osView{dir: dir, loop: loopDev}, nil
	}
	detachLoop(loopDev)
	return nil, fmt.Errorf("no mountable filesystem among the partitions of %s", diskImg)
}

// detachLoop releases a loop device. It runs on a fresh context so cleanup
// still happens when the mount request was cancelled.
func detachLoop(loopDev string) {
	_ = exec.CommandContext(context.Background(), "losetup", "-d", loopDev).Run()
}

// partitionDevices lists the partition nodes of a loop device
// (/dev/loopNp1, /dev/loopNp2, ...) in ascending order.
func partitionDevices(loopDev string) ([]string, error) {
	matches, err := filepath.Glob(loopDev + "p[0-9]*")
	if err != nil {
		return nil, fmt.Errorf("enumerate partitions of %s: %w", loopDev, err)
	}
	sort.Slice(matches, func(i, j int) bool {
		return partitionNum(matches[i]) < partitionNum(matches[j])
	})
	return matches, nil
}

// partitionNum extracts the numeric suffix of a partition node name
// (e.g. "/dev/loop0p2" -> 2). Unparseable names sort first.
func partitionNum(path string) int {
	base := filepath.Base(path)
	i := strings.LastIndexByte(base, 'p')
	if i < 0 || i+1 >= len(base) {
		return 0
	}
	n, err := strconv.Atoi(base[i+1:])
	if err != nil {
		return 0
	}
	return n
}

// filesystemType reports the filesystem type of a block device via blkid.
func filesystemType(dev string) (string, error) {
	out, err := exec.Command("blkid", "-o", "value", "-s", "TYPE", dev).Output()
	if err != nil {
		return "", err
	}
	return strings.ToLower(strings.TrimSpace(string(out))), nil
}

// osView is a View backed by a real kernel mount. Close unmounts the
// partition, detaches the loop device, and removes the mount point.
type osView struct {
	dir    string // mount point
	loop   string // loop device to detach
	closed bool
}

func (v *osView) Stat(name string) (fs.FileInfo, error) {
	p, err := v.resolve(name)
	if err != nil {
		return nil, err
	}
	return os.Stat(p)
}

func (v *osView) WriteFile(name string, r io.Reader, perm fs.FileMode) (int64, error) {
	p, err := v.resolve(name)
	if err != nil {
		return 0, err
	}
	// Create with a neutral mode, then chmod explicitly: the umask of the
	// labmanagerd process must not dilute the source file's permission bits.
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(f, r)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return n, err
	}
	if err := os.Chmod(p, perm); err != nil {
		return n, fmt.Errorf("chmod %s: %w", p, err)
	}
	return n, nil
}

// Close unmounts the partition and detaches the loop device. It is
// idempotent; the first failure is reported, later steps still run.
func (v *osView) Close() error {
	if v.closed {
		return nil
	}
	v.closed = true
	var firstErr error
	if err := exec.Command("umount", v.dir).Run(); err != nil {
		firstErr = fmt.Errorf("umount %s: %w", v.dir, err)
	}
	if err := exec.Command("losetup", "-d", v.loop).Run(); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("losetup -d %s: %w", v.loop, err)
	}
	if err := os.Remove(v.dir); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// resolve maps an absolute in-image name onto a path under the mount point,
// refusing anything that could escape it.
func (v *osView) resolve(name string) (string, error) {
	if !strings.HasPrefix(name, "/") {
		return "", fmt.Errorf("inject: %q is not an absolute in-image path", name)
	}
	p := filepath.Join(v.dir, name)
	if p != v.dir && !strings.HasPrefix(p, v.dir+string(os.PathSeparator)) {
		return "", fmt.Errorf("inject: path %q escapes the mount point", name)
	}
	return p, nil
}
