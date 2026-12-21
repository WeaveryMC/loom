package session

import (
	"os"
	"path/filepath"
	"testing"
)

func TestPruneBackupsKeepOldestBoundaryAndOrphanMetadata(t *testing.T) {
	directory := t.TempDir()
	oldest := "sessions-20200101T000000.000000000Z.db"
	middle := "sessions-20200102T000000.000000000Z.db"
	newest := "sessions-20200103T000000.000000000Z.db"
	for _, name := range []string{oldest, middle, newest} {
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, []byte("db"), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		if err := os.WriteFile(DefaultBackupMetadataPath(path), []byte("{}"), 0o600); err != nil {
			t.Fatalf("write metadata %s: %v", name, err)
		}
	}
	orphan := filepath.Join(directory, "sessions-orphan.db.meta.json")
	if err := os.WriteFile(orphan, []byte("{}"), 0o600); err != nil {
		t.Fatalf("write orphan metadata: %v", err)
	}
	unrelated := filepath.Join(directory, "notes.txt")
	if err := os.WriteFile(unrelated, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write unrelated: %v", err)
	}
	// keep is the lexicographically oldest name (as can happen with a -1 suffix
	// on a newer backup); retention must still leave exactly two backups, not
	// retention+1.
	if err := pruneBackups(directory, 2, oldest); err != nil {
		t.Fatalf("pruneBackups: %v", err)
	}
	for _, name := range []string{oldest, newest} {
		if _, err := os.Stat(filepath.Join(directory, name)); err != nil {
			t.Fatalf("expected %s to remain: %v", name, err)
		}
	}
	for _, name := range []string{middle, middle + BackupMetadataSuffix} {
		if _, err := os.Stat(filepath.Join(directory, name)); !os.IsNotExist(err) {
			t.Fatalf("expected %s to be removed, err=%v", name, err)
		}
	}
	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("expected orphan metadata removed, err=%v", err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Fatalf("prune removed unrelated file: %v", err)
	}
}
