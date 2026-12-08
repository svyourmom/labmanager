package inject

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/diskfs/go-diskfs"
	"github.com/diskfs/go-diskfs/disk"
	"github.com/diskfs/go-diskfs/filesystem"
	"github.com/diskfs/go-diskfs/partition/mbr"
	"github.com/klauspost/compress/zstd"
	"github.com/svyourmom/labmanager/internal/imaging"
	"github.com/svyourmom/labmanager/internal/store"
)

const (
	tLab = "inject-lab"
	tMAC = "aa:bb:cc:dd:ee:09"
)

// --- fixtures ---

func newStore(t *testing.T) *store.Store {
	t.Helper()
	s, err := store.Open(":memory:")
	if err != nil {
		t.Fatalf("store open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func sha256hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// seedRevision creates the fixture lab + node and promotes one source
// revision whose whole-disk artifact is rawDisk compressed with zstd. It
// returns the revision and the SHA-256 of the compressed bytes as stored.
func seedRevision(t *testing.T, st *store.Store, img *imaging.Store, rawDisk []byte) (*store.Revision, string) {
	t.Helper()
	ctx := context.Background()
	if _, err := st.CreateLab(ctx, tLab, "test lab", ""); err != nil {
		t.Fatalf("CreateLab: %v", err)
	}
	if _, err := st.RegisterNode(ctx, tLab, tMAC, "node1", "SERIAL1", ""); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}

	var zbuf bytes.Buffer
	zw, err := zstd.NewWriter(&zbuf)
	if err != nil {
		t.Fatalf("zstd writer: %v", err)
	}
	if _, err := zw.Write(rawDisk); err != nil {
		t.Fatalf("zstd write: %v", err)
	}
	if err := zw.Close(); err != nil {
		t.Fatalf("zstd close: %v", err)
	}
	zdata := zbuf.Bytes()

	tok := "seed-token-01"
	sp, err := img.StagingPath(tok, ArtifactFile)
	if err != nil {
		t.Fatalf("StagingPath: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(sp), 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(sp, zdata, 0o644); err != nil {
		t.Fatalf("write staging artifact: %v", err)
	}
	if err := img.RecordStream(tok, imaging.FileInfo{
		Name:   ArtifactFile,
		SHA256: sha256hex(zdata),
		Size:   int64(len(zdata)),
	}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	rev, err := st.CreateRevision(ctx, tLab, tMAC, "")
	if err != nil {
		t.Fatalf("CreateRevision: %v", err)
	}
	prom, err := img.Promote(tok, rev.ID, tLab, tMAC, rev.Seq)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}
	if err := st.SetRevisionManifest(ctx, rev.ID, prom.ManifestSHA256); err != nil {
		t.Fatalf("SetRevisionManifest: %v", err)
	}
	return rev, sha256hex(zdata)
}

// stagingEntries lists the leftover staging token directories.
func stagingEntries(t *testing.T, img *imaging.Store) []os.DirEntry {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(img.Root(), "staging"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("read staging: %v", err)
	}
	return entries
}

// dirMounter is a fake Mounter backed by a plain directory: Stat/WriteFile
// operate on files under root, and Mount records the bytes of the image it
// was handed (so tests can assert the decompression round-trip).
type dirMounter struct {
	root    string
	mounted []byte
}

func (m *dirMounter) Mount(_ context.Context, diskImg string) (View, error) {
	b, err := os.ReadFile(diskImg)
	if err != nil {
		return nil, err
	}
	m.mounted = b
	return &dirView{root: m.root}, nil
}

type dirView struct{ root string }

func (v *dirView) Stat(name string) (fs.FileInfo, error) {
	return os.Stat(filepath.Join(v.root, name))
}

func (v *dirView) WriteFile(name string, r io.Reader, perm fs.FileMode) (int64, error) {
	p := filepath.Join(v.root, name)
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
	return n, os.Chmod(p, perm)
}

func (v *dirView) Close() error { return nil }

// --- unit tests (fake mounter) ---

func TestInjectHappyPath(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	raw := []byte("fake-whole-disk-image-bytes")
	srcRev, srcZSHA := seedRevision(t, st, img, raw)

	mnt := &dirMounter{root: t.TempDir()}
	if err := os.MkdirAll(filepath.Join(mnt.root, "etc"), 0o755); err != nil {
		t.Fatal(err)
	}
	svc := New(img, st, mnt)

	res, err := svc.Inject(context.Background(), Request{
		LabID:   tLab,
		MAC:     tMAC,
		Dest:    "/etc/patched.conf",
		Src:     strings.NewReader("patched\n"),
		SrcMode: 0o755,
	})
	if err != nil {
		t.Fatalf("Inject: %v", err)
	}

	// Sequential revision.
	if res.RevisionSeq != srcRev.Seq+1 {
		t.Errorf("RevisionSeq = %d, want %d", res.RevisionSeq, srcRev.Seq+1)
	}
	// The mounter received the decompressed source image.
	if !bytes.Equal(mnt.mounted, raw) {
		t.Errorf("mounted image = %q, want %q", mnt.mounted, raw)
	}

	// The new revision directory holds the artifact and a manifest that
	// agrees with the artifact's real bytes.
	revDir, err := img.RevisionDir(tLab, tMAC, res.RevisionSeq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	art, err := os.ReadFile(filepath.Join(revDir, ArtifactFile))
	if err != nil {
		t.Fatalf("read new artifact: %v", err)
	}
	if got := sha256hex(art); got != res.Artifact.SHA256 {
		t.Errorf("artifact sha = %s, want %s", got, res.Artifact.SHA256)
	}
	if int64(len(art)) != res.Artifact.Size {
		t.Errorf("artifact size = %d, want %d", len(art), res.Artifact.Size)
	}
	man, err := imaging.ReadManifest(revDir)
	if err != nil {
		t.Fatalf("ReadManifest: %v", err)
	}
	if len(man.Files) != 1 || man.Files[0].Name != ArtifactFile ||
		man.Files[0].SHA256 != res.Artifact.SHA256 || man.Files[0].Size != res.Artifact.Size {
		t.Errorf("manifest files = %+v, want one %s entry matching the artifact", man.Files, ArtifactFile)
	}

	// The database row carries the manifest digest.
	latest, err := st.LatestRevision(context.Background(), tMAC)
	if err != nil {
		t.Fatalf("LatestRevision: %v", err)
	}
	if latest.ID != res.RevisionID || latest.SHA256Manifest != res.ManifestSHA256 {
		t.Errorf("latest revision = %+v, want id %s manifest %s", latest, res.RevisionID, res.ManifestSHA256)
	}

	// The source revision is untouched.
	srcDir, err := img.RevisionDir(tLab, tMAC, srcRev.Seq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	srcArt, err := os.ReadFile(filepath.Join(srcDir, ArtifactFile))
	if err != nil {
		t.Fatalf("read source artifact: %v", err)
	}
	if got := sha256hex(srcArt); got != srcZSHA {
		t.Errorf("source artifact changed: sha = %s, want %s", got, srcZSHA)
	}

	// Staging is fully purged.
	if entries := stagingEntries(t, img); len(entries) != 0 {
		t.Errorf("staging not purged: %v", entries)
	}
}

func TestInjectLabMismatch(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	seedRevision(t, st, img, []byte("disk"))

	svc := New(img, st, &dirMounter{root: t.TempDir()})
	_, err = svc.Inject(context.Background(), Request{
		LabID: "other-lab",
		MAC:   tMAC,
		Dest:  "/etc/x",
		Src:   strings.NewReader("x"),
	})
	if err == nil || !strings.Contains(err.Error(), "other-lab") {
		t.Fatalf("Inject error = %v, want lab mismatch mentioning other-lab", err)
	}
}

func TestInjectUnknownMAC(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	svc := New(img, st, &dirMounter{root: t.TempDir()})
	_, err = svc.Inject(context.Background(), Request{
		LabID: tLab,
		MAC:   "11:22:33:44:55:66",
		Dest:  "/etc/x",
		Src:   strings.NewReader("x"),
	})
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("Inject error = %v, want store.ErrNotFound", err)
	}
}

func TestInjectNoRevisions(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	if _, err := st.CreateLab(context.Background(), tLab, "test lab", ""); err != nil {
		t.Fatalf("CreateLab: %v", err)
	}
	if _, err := st.RegisterNode(context.Background(), tLab, tMAC, "node1", "SERIAL1", ""); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	svc := New(img, st, &dirMounter{root: t.TempDir()})
	_, err = svc.Inject(context.Background(), Request{
		LabID: tLab,
		MAC:   tMAC,
		Dest:  "/etc/x",
		Src:   strings.NewReader("x"),
	})
	if err == nil || !strings.Contains(err.Error(), "revisions") {
		t.Fatalf("Inject error = %v, want no-revisions failure", err)
	}
}

func TestInjectCorruptSourceArtifact(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	srcRev, _ := seedRevision(t, st, img, []byte("disk"))
	// Corrupt the source artifact behind the manifest's back.
	srcDir, err := img.RevisionDir(tLab, tMAC, srcRev.Seq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(srcDir, ArtifactFile), []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}

	svc := New(img, st, &dirMounter{root: t.TempDir()})
	_, err = svc.Inject(context.Background(), Request{
		LabID: tLab,
		MAC:   tMAC,
		Dest:  "/etc/x",
		Src:   strings.NewReader("x"),
	})
	if err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("Inject error = %v, want digest mismatch", err)
	}
	if entries := stagingEntries(t, img); len(entries) != 0 {
		t.Errorf("staging not purged: %v", entries)
	}
}

func TestInjectSourceWithoutManifest(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	srcRev, _ := seedRevision(t, st, img, []byte("disk"))
	srcDir, err := img.RevisionDir(tLab, tMAC, srcRev.Seq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	if err := os.Remove(filepath.Join(srcDir, imaging.ManifestFile)); err != nil {
		t.Fatal(err)
	}

	svc := New(img, st, &dirMounter{root: t.TempDir()})
	_, err = svc.Inject(context.Background(), Request{
		LabID: tLab,
		MAC:   tMAC,
		Dest:  "/etc/x",
		Src:   strings.NewReader("x"),
	})
	if err == nil || !strings.Contains(err.Error(), "manifest") {
		t.Fatalf("Inject error = %v, want missing-manifest failure", err)
	}
}

func TestInjectDestMissingParentDir(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	srcRev, _ := seedRevision(t, st, img, []byte("disk"))

	// The fake mount has no /srv directory.
	svc := New(img, st, &dirMounter{root: t.TempDir()})
	_, err = svc.Inject(context.Background(), Request{
		LabID: tLab,
		MAC:   tMAC,
		Dest:  "/srv/app/config.toml",
		Src:   strings.NewReader("x"),
	})
	if err == nil || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("Inject error = %v, want missing-parent failure", err)
	}
	// No revision row was created and staging is clean.
	latest, err := st.LatestRevision(context.Background(), tMAC)
	if err != nil {
		t.Fatalf("LatestRevision: %v", err)
	}
	if latest.Seq != srcRev.Seq {
		t.Errorf("latest seq = %d, want unchanged %d", latest.Seq, srcRev.Seq)
	}
	if entries := stagingEntries(t, img); len(entries) != 0 {
		t.Errorf("staging not purged: %v", entries)
	}
}

func TestValidateDest(t *testing.T) {
	tests := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "/etc/hosts", want: "/etc/hosts"},
		{in: " /etc/hosts ", want: "/etc/hosts"},
		{in: "/etc//hosts", want: "/etc/hosts"},
		{in: "/a/b/../c", wantErr: true},
		{in: "/..", wantErr: true},
		{in: "etc/hosts", wantErr: true},
		{in: "/", wantErr: true},
		{in: "", wantErr: true},
		{in: "   ", wantErr: true},
	}
	for _, tt := range tests {
		got, err := validateDest(tt.in)
		if tt.wantErr {
			if err == nil {
				t.Errorf("validateDest(%q) = %q, want error", tt.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("validateDest(%q): %v", tt.in, err)
			continue
		}
		if got != tt.want {
			t.Errorf("validateDest(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

// --- functional test (real ext4 disk image, fixture mounter) ---

// makeExt4Disk builds a real MBR-partitioned ext4 whole-disk image with an
// /etc directory and a seed file (mode 0600), returning its bytes.
func makeExt4Disk(t *testing.T) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "disk.img")
	const diskSize = 64 << 20 // 64 MiB
	const sectorSize = 512
	d, err := diskfs.Create(path, diskSize, sectorSize)
	if err != nil {
		t.Fatalf("diskfs.Create: %v", err)
	}
	totalSectors := diskSize / sectorSize
	table := &mbr.Table{
		LogicalSectorSize:  sectorSize,
		PhysicalSectorSize: sectorSize,
		Partitions: []*mbr.Partition{{
			Index:    1,
			Bootable: true,
			Type:     0x83, // Linux
			Start:    2048,
			Size:     uint32(totalSectors - 2*2048),
		}},
	}
	if err := d.Partition(table); err != nil {
		t.Fatalf("Partition: %v", err)
	}
	if _, err := d.CreateFilesystem(disk.FilesystemSpec{
		Partition:   1,
		FSType:      filesystem.TypeExt4,
		VolumeLabel: "TESTDATA",
	}); err != nil {
		t.Fatalf("CreateFilesystem: %v", err)
	}
	fsys, err := d.GetFilesystem(1)
	if err != nil {
		t.Fatalf("GetFilesystem: %v", err)
	}
	if err := fsys.Mkdir("etc"); err != nil {
		t.Fatalf("Mkdir /etc: %v", err)
	}
	f, err := fsys.OpenFile("etc/seed.txt", os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatalf("OpenFile seed: %v", err)
	}
	if _, err := f.Write([]byte("seed content\n")); err != nil {
		t.Fatalf("write seed: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close seed: %v", err)
	}
	if err := fsys.Chmod("etc/seed.txt", 0o600); err != nil {
		t.Fatalf("chmod seed: %v", err)
	}
	if err := fsys.Close(); err != nil {
		t.Fatalf("close fs: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close disk: %v", err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read disk: %v", err)
	}
	return b
}

// TestInjectFunctionalExt4 is the PRD.json US-009 functional test: it
// injects a file into a real ext4 partition image (via the go-diskfs
// FixtureMounter, since this environment has no /dev/loop*), then verifies
// the file's content and permission bits inside the new revision, the
// manifest's hash integrity against the recomputed artifact digest, the
// revision increment, and that the previous revision is untouched.
func TestInjectFunctionalExt4(t *testing.T) {
	st := newStore(t)
	img, err := imaging.New(t.TempDir())
	if err != nil {
		t.Fatalf("imaging.New: %v", err)
	}
	ctx := context.Background()

	rawDisk := makeExt4Disk(t)
	srcRev, srcZSHA := seedRevision(t, st, img, rawDisk)

	svc := New(img, st, FixtureMounter{})
	res, err := svc.Inject(ctx, Request{
		LabID:   tLab,
		MAC:     tMAC,
		Dest:    "/etc/injected.conf",
		Src:     strings.NewReader("patched content\n"),
		SrcMode: 0o755,
	})
	if err != nil {
		t.Fatalf("Inject: %v", err)
	}
	if res.RevisionSeq != srcRev.Seq+1 {
		t.Fatalf("RevisionSeq = %d, want %d", res.RevisionSeq, srcRev.Seq+1)
	}

	// Decompress the new revision's artifact and reopen it with diskfs.
	revDir, err := img.RevisionDir(tLab, tMAC, res.RevisionSeq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	zdata, err := os.ReadFile(filepath.Join(revDir, ArtifactFile))
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	zr, err := zstd.NewReader(bytes.NewReader(zdata))
	if err != nil {
		t.Fatalf("zstd reader: %v", err)
	}
	defer zr.Close()
	rawPatched, err := io.ReadAll(zr)
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	imgPath := filepath.Join(t.TempDir(), "patched.img")
	if err := os.WriteFile(imgPath, rawPatched, 0o600); err != nil {
		t.Fatal(err)
	}
	d2, err := diskfs.Open(imgPath)
	if err != nil {
		t.Fatalf("reopen patched disk: %v", err)
	}
	fsys2, err := d2.GetFilesystem(1)
	if err != nil {
		t.Fatalf("GetFilesystem: %v", err)
	}

	// The injected file is present with the right content and mode.
	info, err := fsys2.Stat("etc/injected.conf")
	if err != nil {
		t.Fatalf("Stat injected file: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o755 {
		t.Errorf("injected file mode = %04o, want 0755", got)
	}
	f2, err := fsys2.OpenFile("etc/injected.conf", os.O_RDONLY)
	if err != nil {
		t.Fatalf("open injected file: %v", err)
	}
	got, err := io.ReadAll(f2)
	f2.Close()
	if err != nil {
		t.Fatalf("read injected file: %v", err)
	}
	if string(got) != "patched content\n" {
		t.Errorf("injected content = %q, want %q", got, "patched content\n")
	}

	// The seed file survived the patch.
	si, err := fsys2.Stat("etc/seed.txt")
	if err != nil {
		t.Fatalf("Stat seed file: %v", err)
	}
	if got := si.Mode().Perm(); got != 0o600 {
		t.Errorf("seed file mode = %04o, want 0600", got)
	}
	sf, err := fsys2.OpenFile("etc/seed.txt", os.O_RDONLY)
	if err != nil {
		t.Fatalf("open seed: %v", err)
	}
	sgot, err := io.ReadAll(sf)
	sf.Close()
	if err != nil || string(sgot) != "seed content\n" {
		t.Errorf("seed content = %q (err %v), want %q", sgot, err, "seed content\n")
	}

	// Manifest hash integrity: the manifest's digest matches the artifact's
	// real bytes, and the DB row matches the promoted manifest.
	man, err := imaging.ReadManifest(revDir)
	if err != nil {
		t.Fatalf("ReadManifest: %v", err)
	}
	if len(man.Files) != 1 || man.Files[0].SHA256 != sha256hex(zdata) {
		t.Errorf("manifest digest = %+v, want sha256 of the stored artifact %s", man.Files, sha256hex(zdata))
	}
	latest, err := st.LatestRevision(ctx, tMAC)
	if err != nil {
		t.Fatalf("LatestRevision: %v", err)
	}
	if latest.ID != res.RevisionID {
		t.Errorf("latest revision = %s, want %s", latest.ID, res.RevisionID)
	}
	row, err := st.GetRevision(ctx, res.RevisionID)
	if err != nil {
		t.Fatalf("GetRevision: %v", err)
	}
	if row.SHA256Manifest != res.ManifestSHA256 {
		t.Errorf("row manifest sha = %s, want %s", row.SHA256Manifest, res.ManifestSHA256)
	}

	// The old revision is untouched; staging is clean.
	srcDir, err := img.RevisionDir(tLab, tMAC, srcRev.Seq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	srcArt, err := os.ReadFile(filepath.Join(srcDir, ArtifactFile))
	if err != nil {
		t.Fatalf("read source artifact: %v", err)
	}
	if got := sha256hex(srcArt); got != srcZSHA {
		t.Errorf("source artifact changed: sha = %s, want %s", got, srcZSHA)
	}
	if entries := stagingEntries(t, img); len(entries) != 0 {
		t.Errorf("staging not purged: %v", entries)
	}
}
