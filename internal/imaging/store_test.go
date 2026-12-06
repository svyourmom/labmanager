package imaging

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := New(t.TempDir())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func TestCleanMAC(t *testing.T) {
	const want = "deadbeef0001"
	for _, raw := range []string{
		"de:ad:be:ef:00:01",
		"DE:AD:BE:EF:00:01",
		"de-ad-be-ef-00-01",
		"dead.beef.0001",
		"de ad be ef 00 01",
		"deadbeef0001",
		"  de:ad:be:ef:00:01  ",
	} {
		got, err := CleanMAC(raw)
		if err != nil || got != want {
			t.Errorf("CleanMAC(%q) = (%q, %v), want (%q, nil)", raw, got, err, want)
		}
	}
	for _, bad := range []string{"", "de:ad:be:ef:00", "de:ad:be:ef:00:01:02", "de:ad:be:ef:00:0g", "zz:zz:zz:zz:zz:zz"} {
		if _, err := CleanMAC(bad); err == nil {
			t.Errorf("CleanMAC(%q) = nil error, want rejection", bad)
		}
	}
}

func TestRevisionDir(t *testing.T) {
	s := testStore(t)
	dir, err := s.RevisionDir("lab1", "de:ad:be:ef:00:01", 3)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	want := filepath.Join(s.Root(), "labs", "lab1", "deadbeef0001", "rev_3")
	if dir != want {
		t.Errorf("RevisionDir = %q, want %q", dir, want)
	}

	for _, bad := range []struct {
		lab, mac string
		seq      int
	}{
		{"", "de:ad:be:ef:00:01", 1},
		{"../evil", "de:ad:be:ef:00:01", 1},
		{"la/b", "de:ad:be:ef:00:01", 1},
		{"lab1", "not-a-mac", 1},
		{"lab1", "de:ad:be:ef:00:01", 0},
		{"lab1", "de:ad:be:ef:00:01", -2},
	} {
		if _, err := s.RevisionDir(bad.lab, bad.mac, bad.seq); err == nil {
			t.Errorf("RevisionDir(%q, %q, %d) = nil error, want rejection", bad.lab, bad.mac, bad.seq)
		}
	}
}

func TestRecordStreamAndFiles(t *testing.T) {
	s := testStore(t)
	const tok = "550e8400-e29b-41d4-a716-446655440000"

	if _, err := s.Files(tok); err == nil {
		t.Fatal("Files on unknown token = nil error, want error")
	}

	// Record out of order; the index must come back sorted by name.
	if err := s.RecordStream(tok, FileInfo{Name: "sda2", SHA256: "b", Size: 20}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	if err := s.RecordStream(tok, FileInfo{Name: "sda1", SHA256: "a", Size: 10}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	// Re-recording the same name replaces the entry.
	if err := s.RecordStream(tok, FileInfo{Name: "sda1", SHA256: "a2", Size: 11}); err != nil {
		t.Fatalf("RecordStream replace: %v", err)
	}

	files, err := s.Files(tok)
	if err != nil {
		t.Fatalf("Files: %v", err)
	}
	if len(files) != 2 {
		t.Fatalf("len(files) = %d, want 2", len(files))
	}
	if files[0].Name != "sda1" || files[0].SHA256 != "a2" || files[0].Size != 11 {
		t.Errorf("files[0] = %+v, want sda1/a2/11", files[0])
	}
	if files[1].Name != "sda2" {
		t.Errorf("files[1] = %+v, want sda2", files[1])
	}

	// Invalid inputs are rejected.
	if err := s.RecordStream(tok, FileInfo{Name: "../evil", SHA256: "x"}); err == nil {
		t.Error("RecordStream(traversal name) = nil error, want rejection")
	}
	if err := s.RecordStream(tok, FileInfo{Name: ManifestFile, SHA256: "x"}); err == nil {
		t.Error("RecordStream(manifest.json) = nil error, want rejection")
	}
	if err := s.RecordStream("bad/token", FileInfo{Name: "sda1", SHA256: "x"}); err == nil {
		t.Error("RecordStream(bad token) = nil error, want rejection")
	}
}

func TestPurgeStaging(t *testing.T) {
	s := testStore(t)
	const tok = "tok-1"

	if err := s.RecordStream(tok, FileInfo{Name: "sda1", SHA256: "a", Size: 1}); err != nil {
		t.Fatalf("RecordStream: %v", err)
	}
	if _, err := os.Stat(filepath.Join(s.Root(), "staging", tok)); err != nil {
		t.Fatalf("staging dir missing after RecordStream: %v", err)
	}
	if err := s.PurgeStaging(tok); err != nil {
		t.Fatalf("PurgeStaging: %v", err)
	}
	if _, err := os.Stat(filepath.Join(s.Root(), "staging", tok)); !os.IsNotExist(err) {
		t.Errorf("staging dir still present after purge: %v", err)
	}
	// Purging an unknown token is a no-op, not an error.
	if err := s.PurgeStaging("never-existed"); err != nil {
		t.Errorf("PurgeStaging(unknown) = %v, want nil", err)
	}
}

func TestStagingPathContainment(t *testing.T) {
	s := testStore(t)
	const tok = "tok-1"
	p, err := s.StagingPath(tok, "sda1.img")
	if err != nil {
		t.Fatalf("StagingPath: %v", err)
	}
	if !strings.HasPrefix(p, filepath.Join(s.Root(), "staging", tok)+string(os.PathSeparator)) {
		t.Errorf("StagingPath = %q, not under staging dir", p)
	}
	for _, bad := range []string{"../evil", "a/b", "", ".", ".."} {
		if _, err := s.StagingPath(tok, bad); err == nil {
			t.Errorf("StagingPath(%q) = nil error, want rejection", bad)
		}
	}
}

// stageFile writes a blob into the token's staging area and records it.
func stageFile(t *testing.T, s *Store, tok, name string, data []byte) {
	t.Helper()
	p, err := s.StagingPath(tok, name)
	if err != nil {
		t.Fatalf("StagingPath(%s): %v", name, err)
	}
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatalf("mkdir staging: %v", err)
	}
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatalf("write staging: %v", err)
	}
	sum := sha256.Sum256(data)
	if err := s.RecordStream(tok, FileInfo{Name: name, SHA256: hex.EncodeToString(sum[:]), Size: int64(len(data))}); err != nil {
		t.Fatalf("RecordStream(%s): %v", name, err)
	}
}

func TestPromoteHappyPath(t *testing.T) {
	s := testStore(t)
	const (
		tok = "550e8400-e29b-41d4-a716-446655440000"
		rev = "11111111-2222-4333-8444-555555555555"
		lab = "lab1"
		mac = "de:ad:be:ef:00:01"
		seq = 2
	)
	stageFile(t, s, tok, "sda1.img", []byte("partition-one"))
	stageFile(t, s, tok, "sda2.img", []byte("partition-two-data"))

	promo, err := s.Promote(tok, rev, lab, mac, seq)
	if err != nil {
		t.Fatalf("Promote: %v", err)
	}

	revDir, err := s.RevisionDir(lab, mac, seq)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}

	// Data files landed in the revision directory.
	for name, want := range map[string]string{
		"sda1.img": "partition-one",
		"sda2.img": "partition-two-data",
	} {
		got, rerr := os.ReadFile(filepath.Join(revDir, name))
		if rerr != nil || string(got) != want {
			t.Errorf("revision file %s = (%q, %v), want %q", name, got, rerr, want)
		}
	}

	// manifest.json is present and parses.
	m, err := ReadManifest(revDir)
	if err != nil {
		t.Fatalf("ReadManifest: %v", err)
	}
	if m.RevisionID != rev || m.NodeMAC != mac || m.Seq != seq {
		t.Errorf("manifest identity = %+v, want (%s, %s, %d)", m, rev, mac, seq)
	}
	if len(m.Files) != 2 {
		t.Errorf("manifest files = %d, want 2", len(m.Files))
	}
	// The manifest never contains the lease token (served unauthenticated).
	rawManifest, err := os.ReadFile(filepath.Join(revDir, ManifestFile))
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	if strings.Contains(string(rawManifest), tok) {
		t.Error("manifest.json contains the lease token")
	}

	// The returned digest is the SHA-256 of the exact bytes on disk.
	onDisk := sha256.Sum256(rawManifest)
	if promo.ManifestSHA256 != hex.EncodeToString(onDisk[:]) {
		t.Errorf("ManifestSHA256 = %s, want %s", promo.ManifestSHA256, hex.EncodeToString(onDisk[:]))
	}
	if promo.Manifest == nil || len(promo.Manifest.Files) != 2 {
		t.Errorf("PromotionResult.Manifest = %+v, want 2 files", promo.Manifest)
	}

	// Staging is fully consumed.
	if _, err := os.Stat(filepath.Join(s.Root(), "staging", tok)); !os.IsNotExist(err) {
		t.Errorf("staging dir still present after promote: %v", err)
	}
}

func TestPromoteRequiresStagedFiles(t *testing.T) {
	s := testStore(t)
	const tok = "tok-empty"

	if _, err := s.Promote(tok, "rev-1", "lab1", "de:ad:be:ef:00:01", 1); err == nil {
		t.Fatal("Promote with no staging = nil error, want error")
	}
	// No revision directory may have been created.
	entries, err := os.ReadDir(filepath.Join(s.Root(), "labs"))
	if err != nil {
		t.Fatalf("read labs: %v", err)
	}
	for _, e := range entries {
		t.Errorf("unexpected labs entry %q after failed promote", e.Name())
	}

	// Validation rejections.
	stageFile(t, s, tok, "sda1.img", []byte("x"))
	if _, err := s.Promote(tok, "", "lab1", "de:ad:be:ef:00:01", 1); err == nil {
		t.Error("Promote(empty revision id) = nil error, want error")
	}
	if _, err := s.Promote("bad/token", "rev-1", "lab1", "de:ad:be:ef:00:01", 1); err == nil {
		t.Error("Promote(bad token) = nil error, want error")
	}
	if _, err := s.Promote(tok, "rev-1", "../evil", "de:ad:be:ef:00:01", 1); err == nil {
		t.Error("Promote(bad lab) = nil error, want error")
	}
}

func TestPromoteMissingFileRollsBack(t *testing.T) {
	s := testStore(t)
	const (
		tok = "tok-missing"
		lab = "lab1"
		mac = "de:ad:be:ef:00:01"
	)
	stageFile(t, s, tok, "sda1.img", []byte("one"))
	stageFile(t, s, tok, "sda2.img", []byte("two"))
	// The index says sda2.img exists, but the blob was removed out from
	// under us (crash / manual interference). Promotion must fail closed.
	if err := os.Remove(filepath.Join(s.Root(), "staging", tok, "sda2.img")); err != nil {
		t.Fatalf("remove staged blob: %v", err)
	}

	if _, err := s.Promote(tok, "rev-1", lab, mac, 1); err == nil {
		t.Fatal("Promote with missing blob = nil error, want error")
	}

	// The partially populated revision directory is removed; a revision is
	// either fully promoted or absent.
	revDir, err := s.RevisionDir(lab, mac, 1)
	if err != nil {
		t.Fatalf("RevisionDir: %v", err)
	}
	if _, err := os.Stat(revDir); !os.IsNotExist(err) {
		t.Errorf("revision dir survived rollback: %v", err)
	}
	// Staging is preserved for forensics.
	if _, err := os.Stat(filepath.Join(s.Root(), "staging", tok)); err != nil {
		t.Errorf("staging dir not preserved for forensics: %v", err)
	}
}

func TestReadManifest(t *testing.T) {
	s := testStore(t)
	if _, err := ReadManifest(filepath.Join(s.Root(), "no-such-dir")); err == nil {
		t.Error("ReadManifest(missing) = nil error, want error")
	}
}
