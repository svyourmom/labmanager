package inject

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"strings"

	"github.com/diskfs/go-diskfs"
	"github.com/diskfs/go-diskfs/disk"
	"github.com/diskfs/go-diskfs/filesystem"
)

// FixtureMounter is a userspace Mounter for tests and offline harnesses
// where kernel loop devices are unavailable (PRD.json US-009 AC5). It opens
// the disk image with go-diskfs and exposes the first partition that carries
// a readable filesystem as a live View: writes are committed back into the
// image file, so the recompressed artifact really contains the injected
// file — the functional test reopens the new revision and reads it back
// through go-diskfs.
//
// This is NOT a production fallback: production uses LoopMounter with real
// kernel mounts. The fixture mounter ships in the binary so the functional
// harness runs anywhere Go runs; it costs a little binary size.
type FixtureMounter struct{}

// Mount opens diskImg with go-diskfs and returns a View of the first
// partition with a readable filesystem. The View's Close flushes the
// filesystem and the disk backend into the image file.
func (FixtureMounter) Mount(ctx context.Context, diskImg string) (View, error) {
	d, err := diskfs.Open(diskImg)
	if err != nil {
		return nil, fmt.Errorf("open disk image: %w", err)
	}
	table, err := d.GetPartitionTable()
	if err != nil {
		d.Close()
		return nil, fmt.Errorf("read partition table: %w", err)
	}
	parts := table.GetPartitions()
	for i := 1; i <= len(parts); i++ {
		fsys, err := d.GetFilesystem(i)
		if err != nil {
			continue // no readable filesystem on this partition
		}
		return &diskfsView{disk: d, fsys: fsys}, nil
	}
	d.Close()
	return nil, fmt.Errorf("no filesystem in any partition of %s", diskImg)
}

// diskfsView is a View backed by a go-diskfs filesystem object.
type diskfsView struct {
	disk   *disk.Disk
	fsys   filesystem.FileSystem
	closed bool
}

func (v *diskfsView) Stat(name string) (fs.FileInfo, error) {
	return v.fsys.Stat(rel(name))
}

func (v *diskfsView) WriteFile(name string, r io.Reader, perm fs.FileMode) (int64, error) {
	p := rel(name)
	// Replace semantics: go-diskfs has no O_TRUNC, so drop the old file
	// first when the destination already exists.
	if _, err := v.fsys.Stat(p); err == nil {
		if err := v.fsys.Remove(p); err != nil {
			return 0, fmt.Errorf("remove %s: %w", name, err)
		}
	}
	f, err := v.fsys.OpenFile(p, os.O_CREATE|os.O_RDWR)
	if err != nil {
		return 0, fmt.Errorf("create %s: %w", name, err)
	}
	n, err := io.Copy(f, r)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return n, err
	}
	if err := v.fsys.Chmod(p, perm); err != nil {
		return n, fmt.Errorf("chmod %s: %w", name, err)
	}
	return n, nil
}

// rel maps an absolute in-image name onto the unrooted path go-diskfs
// expects (fs.FS convention: the filesystem root is ".").
func rel(name string) string {
	name = strings.TrimPrefix(name, "/")
	if name == "" {
		return "."
	}
	return name
}

// Close flushes the filesystem and the disk backend into the image file,
// then releases both. It is idempotent.
func (v *diskfsView) Close() error {
	if v.closed {
		return nil
	}
	v.closed = true
	err := v.fsys.Close()
	if derr := v.disk.Close(); err == nil {
		err = derr
	}
	return err
}
