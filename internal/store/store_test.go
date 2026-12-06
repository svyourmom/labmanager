package store

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "labmanager.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mustLab(t *testing.T, s *Store, id string) {
	t.Helper()
	if _, err := s.CreateLab(context.Background(), id, "lab "+id, ""); err != nil {
		t.Fatalf("CreateLab(%s): %v", id, err)
	}
}

func mustNode(t *testing.T, s *Store, labID, rawMAC string) *Node {
	t.Helper()
	n, err := s.RegisterNode(context.Background(), labID, rawMAC, "host-"+rawMAC[:2], "serial-"+rawMAC[:2], "")
	if err != nil {
		t.Fatalf("RegisterNode(%s): %v", rawMAC, err)
	}
	return n
}

func TestNormalizeMAC(t *testing.T) {
	valid := map[string]string{
		"aa:bb:cc:dd:ee:ff":     "aa:bb:cc:dd:ee:ff",
		"AA:BB:CC:DD:EE:FF":     "aa:bb:cc:dd:ee:ff",
		"AA-BB-CC-DD-EE-FF":     "aa:bb:cc:dd:ee:ff",
		"aabb.ccdd.eeff":        "aa:bb:cc:dd:ee:ff",
		"AABBCCDDEEFF":          "aa:bb:cc:dd:ee:ff",
		"  aa:bb:cc:dd:ee:ff  ": "aa:bb:cc:dd:ee:ff",
		"00:11:22:33:44:55":     "00:11:22:33:44:55",
	}
	for in, want := range valid {
		got, err := NormalizeMAC(in)
		if err != nil {
			t.Errorf("NormalizeMAC(%q): unexpected error %v", in, err)
			continue
		}
		if got != want {
			t.Errorf("NormalizeMAC(%q) = %q, want %q", in, got, want)
		}
	}
	invalid := []string{
		"",
		"aa:bb:cc:dd:ee",       // 10 hex digits
		"aa:bb:cc:dd:ee:ff:00", // 14 hex digits
		"aa:bb:cc:dd:ee:gg",    // non-hex
		"aa bb cc dd ee ff:zz", // stray char
		"zz:bb:cc:dd:ee:ff",
		"aa:bb:cc:dd:ee:ff extra",
	}
	for _, in := range invalid {
		if got, err := NormalizeMAC(in); err == nil {
			t.Errorf("NormalizeMAC(%q) = %q, want error", in, got)
		}
	}
}

func TestOpenPragmasAndWAL(t *testing.T) {
	s := testStore(t)
	var fk int
	if err := s.DB().QueryRow("PRAGMA foreign_keys").Scan(&fk); err != nil {
		t.Fatal(err)
	}
	if fk != 1 {
		t.Errorf("foreign_keys = %d, want 1", fk)
	}
	var jm string
	if err := s.DB().QueryRow("PRAGMA journal_mode").Scan(&jm); err != nil {
		t.Fatal(err)
	}
	if jm != "wal" {
		t.Errorf("journal_mode = %q, want wal", jm)
	}
}

func TestOpenMemory(t *testing.T) {
	s, err := Open(":memory:")
	if err != nil {
		t.Fatalf("Open(:memory:): %v", err)
	}
	defer s.Close()
	mustLab(t, s, "lab1")
	if _, err := s.GetLab(context.Background(), "lab1"); err != nil {
		t.Errorf("GetLab on :memory: store: %v", err)
	}
}

func TestMigrationsIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "labmanager.db")
	for i := 0; i < 2; i++ {
		s, err := Open(path)
		if err != nil {
			t.Fatalf("Open #%d: %v", i, err)
		}
		mustLab(t, s, fmt.Sprintf("lab%d", i))
		s.Close()
	}
	s, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s.Close()
	labs, err := s.ListLabs(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(labs) != 2 {
		t.Errorf("after reopen: %d labs, want 2 (data must survive re-migration)", len(labs))
	}
}
