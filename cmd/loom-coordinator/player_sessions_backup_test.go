package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
)

const backupCLIPlayer = "123e4567-e89b-42d3-a456-426614174000"

func TestResolveSessionDBPathAndBackupConfig(t *testing.T) {
	root := t.TempDir()
	if got, err := resolveSessionDBPath(root); err != nil || got != filepath.Join(root, "sessions.db") {
		t.Fatalf("resolve existing dir = %q, %v", got, err)
	}
	file := filepath.Join(t.TempDir(), "custom.db")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := resolveSessionDBPath(file); err != nil || got != file {
		t.Fatalf("resolve existing file = %q, %v", got, err)
	}
	newFile := filepath.Join(t.TempDir(), "new.db")
	if got, err := resolveSessionDBPath(newFile); err != nil || got != newFile {
		t.Fatalf("resolve new db file = %q, %v", got, err)
	}
	newDir := filepath.Join(t.TempDir(), "new-store")
	if got, err := resolveSessionDBPath(newDir); err != nil || got != filepath.Join(newDir, "sessions.db") {
		t.Fatalf("resolve new dir = %q, %v", got, err)
	}
	if _, err := resolveSessionDBPath(" "); err == nil {
		t.Fatal("empty store path accepted")
	}

	if err := validatePlayerSessionBackupConfig("", "", 0, 0); err != nil {
		t.Fatalf("backup disabled config error = %v", err)
	}
	if err := validatePlayerSessionBackupConfig("", "/tmp/backups", time.Hour, 7); err == nil {
		t.Fatal("backup dir without player session store accepted")
	}
	if err := validatePlayerSessionBackupConfig("sessions", "/tmp/backups", 0, 7); err == nil {
		t.Fatal("zero backup interval accepted")
	}
	if err := validatePlayerSessionBackupConfig("sessions", "/tmp/backups", time.Hour, 0); err == nil {
		t.Fatal("zero backup retention accepted")
	}
	if err := validatePlayerSessionBackupConfig("sessions", "/tmp/backups", time.Hour, 1001); err == nil {
		t.Fatal("oversized backup retention accepted")
	}
	if err := validatePlayerSessionBackupConfig("sessions", "/tmp/backups", time.Minute, 1); err != nil {
		t.Fatalf("valid backup config error = %v", err)
	}
	err := runRegionAuthority([]string{"--store", t.TempDir(), "--player-session-backup-dir", t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "player-session-store") {
		t.Fatalf("runRegionAuthority backup dir without player session store error = %v", err)
	}
}

func TestPlayerSessionBackupVerifyRestoreCLI(t *testing.T) {
	root := t.TempDir()
	store, err := session.Open(root)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := store.Acquire(context.Background(), "node-a", backupCLIPlayer); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	backup := filepath.Join(t.TempDir(), "sessions-backup.db")
	if err := run([]string{"backup-player-sessions", "--store", root, "--output", backup}); err != nil {
		t.Fatalf("backup CLI: %v", err)
	}
	if _, err := os.Stat(backup); err != nil {
		t.Fatalf("backup CLI did not create backup: %v", err)
	}
	if _, err := os.Stat(session.DefaultBackupMetadataPath(backup)); err != nil {
		t.Fatalf("backup CLI did not create metadata: %v", err)
	}
	if err := run([]string{"verify-player-sessions", "--backup", backup}); err != nil {
		t.Fatalf("verify backup CLI: %v", err)
	}

	restoreRoot := filepath.Join(t.TempDir(), "restored-store")
	if err := run([]string{"restore-player-sessions", "--backup", backup, "--store", restoreRoot}); err != nil {
		t.Fatalf("restore CLI: %v", err)
	}
	restored, err := session.Open(restoreRoot)
	if err != nil {
		t.Fatalf("Open restored CLI target: %v", err)
	}
	if _, err := restored.Query(context.Background(), "node-a", backupCLIPlayer); err != nil {
		_ = restored.Close()
		t.Fatalf("Query restored CLI target: %v", err)
	}
	if err := restored.Close(); err != nil {
		t.Fatalf("Close restored CLI target: %v", err)
	}
	if err := run([]string{"verify-player-sessions", "--store", restoreRoot}); err != nil {
		t.Fatalf("verify store CLI: %v", err)
	}
	if err := run([]string{"restore-player-sessions", "--backup", backup, "--store", restoreRoot}); err == nil {
		t.Fatal("restore CLI overwrote an existing target without --replace")
	}
	if err := run([]string{"backup-player-sessions", "--store", root}); err == nil {
		t.Fatal("backup CLI accepted missing --output")
	}
	if err := run([]string{"verify-player-sessions"}); err == nil {
		t.Fatal("verify CLI accepted no selector")
	}
	if err := run([]string{"restore-player-sessions", "--backup", backup}); err == nil {
		t.Fatal("restore CLI accepted missing --store")
	}
}

func TestProbeBackupDirectory(t *testing.T) {
	directory := t.TempDir()
	if err := probeBackupDirectory(directory); err != nil {
		t.Fatalf("probe writable directory: %v", err)
	}
	entries, err := os.ReadDir(directory)
	if err != nil || len(entries) != 0 {
		t.Fatalf("probe left files: entries=%v err=%v", entries, err)
	}
	file := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := probeBackupDirectory(file); err == nil {
		t.Fatal("probeBackupDirectory accepted a regular file as directory")
	}
}

func TestPlayerSessionOnlineBackupLoopWritesInitialBackup(t *testing.T) {
	root := t.TempDir()
	store, err := session.Open(root)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer store.Close()
	if _, err := store.Acquire(context.Background(), "node-a", backupCLIPlayer); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	backupDir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runPlayerSessionBackups(ctx, store, backupDir, time.Hour, 2)
	}()
	deadline := time.Now().Add(5 * time.Second)
	var backupPath string
	for time.Now().Before(deadline) {
		entries, readErr := os.ReadDir(backupDir)
		if readErr != nil {
			t.Fatalf("ReadDir: %v", readErr)
		}
		for _, entry := range entries {
			if strings.HasPrefix(entry.Name(), "sessions-") && strings.HasSuffix(entry.Name(), ".db") {
				backupPath = filepath.Join(backupDir, entry.Name())
				break
			}
		}
		if backupPath != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if backupPath == "" {
		t.Fatal("online backup loop did not write an initial backup")
	}
	if _, err := session.VerifyBackup(context.Background(), backupPath, ""); err != nil {
		t.Fatalf("verify loop backup: %v", err)
	}
}
