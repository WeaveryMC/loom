package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
)

const (
	defaultPlayerSessionBackupInterval  = time.Hour
	defaultPlayerSessionBackupRetention = 24
)

// resolveSessionDBPath accepts either a player-session store directory or the
// sessions.db file itself. An existing directory maps to dir/sessions.db; a
// path ending in .db names the database file; other nonexistent paths are
// treated as store directories for restore/create.
func resolveSessionDBPath(value string) (string, error) {
	if strings.TrimSpace(value) == "" {
		return "", errors.New("--store is required")
	}
	info, err := os.Stat(value)
	if err == nil {
		if info.IsDir() {
			return filepath.Join(value, "sessions.db"), nil
		}
		return value, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	if strings.HasSuffix(value, ".db") {
		return value, nil
	}
	return filepath.Join(value, "sessions.db"), nil
}

func runBackupPlayerSessions(arguments []string) error {
	flags := flag.NewFlagSet("backup-player-sessions", flag.ContinueOnError)
	store := flags.String("store", "", "player-session store directory or sessions.db path (must be offline; live node uses --player-session-backup-dir)")
	output := flags.String("output", "", "backup snapshot output file")
	metadata := flags.String("metadata", "", "backup metadata sidecar output path (default: <output>.meta.json)")
	overwrite := flags.Bool("overwrite", false, "replace an existing output/metadata pair")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("backup-player-sessions takes flags only")
	}
	if *store == "" || *output == "" {
		return errors.New("--store and --output are required")
	}
	databasePath, err := resolveSessionDBPath(*store)
	if err != nil {
		return err
	}
	result, err := session.BackupFile(context.Background(), databasePath, *output, *metadata, *overwrite)
	if err != nil {
		return err
	}
	return writeJSON(result)
}

func runVerifyPlayerSessions(arguments []string) error {
	flags := flag.NewFlagSet("verify-player-sessions", flag.ContinueOnError)
	backup := flags.String("backup", "", "backup snapshot file to verify")
	metadata := flags.String("metadata", "", "backup metadata sidecar path (default: <backup>.meta.json)")
	store := flags.String("store", "", "offline player-session store directory or sessions.db path to verify instead of a backup")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("verify-player-sessions takes flags only")
	}
	if (*backup == "") == (*store == "") {
		return errors.New("exactly one of --backup or --store is required")
	}
	if *backup != "" {
		result, err := session.VerifyBackup(context.Background(), *backup, *metadata)
		if err != nil {
			return err
		}
		return writeJSON(result)
	}
	databasePath, err := resolveSessionDBPath(*store)
	if err != nil {
		return err
	}
	result, err := session.VerifyStore(context.Background(), databasePath)
	if err != nil {
		return err
	}
	return writeJSON(result)
}

func runRestorePlayerSessions(arguments []string) error {
	flags := flag.NewFlagSet("restore-player-sessions", flag.ContinueOnError)
	backup := flags.String("backup", "", "verified backup snapshot file")
	metadata := flags.String("metadata", "", "backup metadata sidecar path (default: <backup>.meta.json)")
	store := flags.String("store", "", "offline target player-session store directory or sessions.db path (coordinator must be stopped)")
	replace := flags.Bool("replace", false, "move an existing offline target aside to .pre-restore-<timestamp> before installing the backup")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("restore-player-sessions takes flags only")
	}
	if *backup == "" || *store == "" {
		return errors.New("--backup and --store are required")
	}
	targetPath, err := resolveSessionDBPath(*store)
	if err != nil {
		return err
	}
	result, err := session.RestoreBackup(context.Background(), *backup, *metadata, targetPath, *replace)
	if err != nil {
		return err
	}
	return writeJSON(result)
}

func validatePlayerSessionBackupConfig(playerSessionRoot, backupDir string, interval time.Duration, retention int) error {
	if backupDir == "" {
		return nil
	}
	if playerSessionRoot == "" {
		return errors.New("--player-session-backup-dir requires --player-session-store")
	}
	if interval <= 0 {
		return errors.New("--player-session-backup-interval must be positive")
	}
	if retention < 1 || retention > 1000 {
		return errors.New("--player-session-backup-retention must be between 1 and 1000")
	}
	return nil
}

// runPlayerSessionBackups performs an initial online backup immediately and
// then one per interval until ctx is canceled. Backups run inside the store's
// bbolt read transaction, so a live coordinator does not need to stop writers.
// Failures are logged to stderr and retried at the next interval; they never
// terminate the coordinator.
func probeBackupDirectory(directory string) error {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	probe, err := os.CreateTemp(directory, ".sessions-backup-probe-*")
	if err != nil {
		return err
	}
	probePath := probe.Name()
	if err := probe.Chmod(0o600); err != nil {
		_ = probe.Close()
		_ = os.Remove(probePath)
		return err
	}
	if err := probe.Close(); err != nil {
		_ = os.Remove(probePath)
		return err
	}
	return os.Remove(probePath)
}

func runPlayerSessionBackups(ctx context.Context, store *session.Store, directory string, interval time.Duration, retention int) {
	if err := probeBackupDirectory(directory); err != nil {
		log.Printf("player-session online backup directory check failed: %v", err)
	}
	log.Printf("player-session online backup enabled dir=%s interval=%s retention=%d", directory, interval, retention)
	backup := func() {
		metadata, err := store.BackupOnlineToDirectory(ctx, directory, retention)
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("player-session online backup failed: %v", err)
			}
			return
		}
		log.Printf("player-session online backup complete mode=%s size=%d sha256=%s", metadata.Mode, metadata.SizeBytes, metadata.SHA256)
	}
	backup()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			backup()
		}
	}
}
