package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
	bolt "go.etcd.io/bbolt"
)

const (
	// BackupFormatVersion identifies the sidecar metadata format. The backup
	// payload remains a normal bbolt database file that can be opened by bbolt
	// or restored as sessions.db.
	BackupFormatVersion = 1
	// BackupMetadataSuffix is appended to the backup file name when no explicit
	// metadata path is supplied.
	BackupMetadataSuffix = ".meta.json"
	BackupModeOffline    = "offline_read_only"
	BackupModeOnline     = "online_read_tx"
	backupLockTimeout    = time.Second
	backupDirPrefix      = "sessions-"
	backupFileSuffix     = ".db"
)

var requiredBackupBuckets = [][]byte{
	recordsBucket, snapshotBucket, playerDataBucket,
	playerDataSnapshotBucket, playerDataPreviousBucket, playerDataPreviousSnapshotBucket,
}

// BackupMetadata is written next to a player-session backup. SHA256 and
// SizeBytes cover the exact backup file bytes; Buckets contains key counts
// used to detect a backup that was successfully copied but later altered or
// replaced. A backup is only accepted together with its matching metadata.
type BackupMetadata struct {
	FormatVersion              int            `json:"format_version"`
	CreatedAt                  string         `json:"created_at"`
	Source                     string         `json:"source"`
	Mode                       string         `json:"mode"`
	SizeBytes                  int64          `json:"size_bytes"`
	SHA256                     string         `json:"sha256"`
	BoltTxID                   int            `json:"bolt_tx_id"`
	SessionRecordFormatVersion uint64         `json:"session_record_format_version"`
	PlayerDataFormatVersion    uint64         `json:"player_data_format_version"`
	Buckets                    map[string]int `json:"bucket_records"`
}

// BackupVerification reports the result of verifying a backup artifact or an
// offline sessions.db store.
type BackupVerification struct {
	Valid         bool            `json:"valid"`
	StorePath     string          `json:"store_path,omitempty"`
	BackupPath    string          `json:"backup_path,omitempty"`
	MetadataPath  string          `json:"metadata_path,omitempty"`
	SizeBytes     int64           `json:"size_bytes"`
	SHA256        string          `json:"sha256"`
	BucketRecords map[string]int  `json:"bucket_records"`
	Metadata      *BackupMetadata `json:"metadata,omitempty"`
}

// RestoreResult describes a verified, offline restore.
type RestoreResult struct {
	Restored           bool           `json:"restored"`
	TargetPath         string         `json:"target_path"`
	BackupPath         string         `json:"backup_path"`
	SizeBytes          int64          `json:"size_bytes"`
	SHA256             string         `json:"sha256"`
	PreviousTargetPath string         `json:"previous_target_path,omitempty"`
	BucketRecords      map[string]int `json:"bucket_records"`
	Metadata           BackupMetadata `json:"backup_metadata"`
}

// DefaultBackupMetadataPath returns the sidecar path used by backup/verify/restore.
func DefaultBackupMetadataPath(backupPath string) string {
	return backupPath + BackupMetadataSuffix
}

func newBackupMetadata(source, mode string, txID int, counts map[string]int, size int64, sha string) BackupMetadata {
	return BackupMetadata{
		FormatVersion:              BackupFormatVersion,
		CreatedAt:                  time.Now().UTC().Format(time.RFC3339Nano),
		Source:                     source,
		Mode:                       mode,
		SizeBytes:                  size,
		SHA256:                     sha,
		BoltTxID:                   txID,
		SessionRecordFormatVersion: formatVersion,
		PlayerDataFormatVersion:    playerDataFormatVersion,
		Buckets:                    counts,
	}
}

// BackupFile takes an offline consistent snapshot of a sessions.db file. It
// opens the source with bbolt's read-only shared lock, so a live coordinator
// (which owns the exclusive bbolt lock) makes it fail instead of copying a
// mutating file. The snapshot is produced inside one bbolt read transaction
// and copied to a temporary file, fsynced, then atomically installed together
// with its checksum metadata sidecar.
func BackupFile(ctx context.Context, databasePath, outputPath, metadataPath string, overwrite bool) (BackupMetadata, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if databasePath == "" || outputPath == "" {
		return BackupMetadata{}, errors.New("database path and output path are required")
	}
	if metadataPath == "" {
		metadataPath = DefaultBackupMetadataPath(outputPath)
	}
	databasePath, outputPath, metadataPath = filepath.Clean(databasePath), filepath.Clean(outputPath), filepath.Clean(metadataPath)
	if err := validateBackupDestinations(databasePath, outputPath, metadataPath, overwrite); err != nil {
		return BackupMetadata{}, err
	}
	if _, err := os.Stat(databasePath); err != nil {
		return BackupMetadata{}, fmt.Errorf("stat player session database: %w", err)
	}
	temp, err := newBackupTemp(filepath.Dir(outputPath))
	if err != nil {
		return BackupMetadata{}, err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	db, err := bolt.Open(databasePath, 0o400, &bolt.Options{ReadOnly: true, Timeout: backupLockTimeout})
	if err != nil {
		_ = temp.Close()
		return BackupMetadata{}, fmt.Errorf("open player session database read-only for offline backup (the coordinator must be stopped because it holds the bbolt write lock; for a live node use --player-session-backup-dir): %w", err)
	}
	var metadata BackupMetadata
	err = db.View(func(tx *bolt.Tx) error {
		counts, validateErr := validateAndCountDatabaseTx(tx)
		if validateErr != nil {
			return fmt.Errorf("validate player session database: %w", validateErr)
		}
		size, sha, writeErr := writeTxSnapshot(ctx, tx, temp)
		if writeErr != nil {
			return writeErr
		}
		metadata = newBackupMetadata(databasePath, BackupModeOffline, tx.ID(), counts, size, sha)
		return nil
	})
	closeErr := db.Close()
	if err != nil {
		_ = temp.Close()
		return BackupMetadata{}, err
	}
	if closeErr != nil {
		_ = temp.Close()
		return BackupMetadata{}, fmt.Errorf("close player session database after backup: %w", closeErr)
	}
	if err := finalizeBackup(temp, metadata, outputPath, metadataPath, overwrite); err != nil {
		return BackupMetadata{}, err
	}
	return metadata, nil
}

// BackupOnline takes a consistent snapshot from a live Store inside one bbolt
// read transaction. Writers continue during the copy; bbolt retains pages
// referenced by the read transaction until it closes. The copied snapshot is
// staged in a temp file and atomically installed with a checksum sidecar.
func (store *Store) BackupOnline(ctx context.Context, outputPath, metadataPath string, overwrite bool) (BackupMetadata, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if outputPath == "" {
		return BackupMetadata{}, errors.New("backup output path is required")
	}
	if metadataPath == "" {
		metadataPath = DefaultBackupMetadataPath(outputPath)
	}
	outputPath, metadataPath = filepath.Clean(outputPath), filepath.Clean(metadataPath)
	if err := validateBackupDestinations(store.path, outputPath, metadataPath, overwrite); err != nil {
		return BackupMetadata{}, err
	}
	temp, err := newBackupTemp(filepath.Dir(outputPath))
	if err != nil {
		return BackupMetadata{}, err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	var metadata BackupMetadata
	err = store.withTx(ctx, false, func(tx *bolt.Tx) error {
		counts, validateErr := validateAndCountDatabaseTx(tx)
		if validateErr != nil {
			return fmt.Errorf("validate player session store: %w", validateErr)
		}
		size, sha, writeErr := writeTxSnapshot(ctx, tx, temp)
		if writeErr != nil {
			return writeErr
		}
		metadata = newBackupMetadata(store.path, BackupModeOnline, tx.ID(), counts, size, sha)
		return nil
	})
	if err != nil {
		_ = temp.Close()
		return BackupMetadata{}, err
	}
	if err := finalizeBackup(temp, metadata, outputPath, metadataPath, overwrite); err != nil {
		return BackupMetadata{}, err
	}
	return metadata, nil
}

// BackupOnlineToDirectory writes a timestamped online backup into directory
// and prunes backups beyond retention (oldest first, together with sidecars).
// It is used by the coordinator's periodic backup loop.
func (store *Store) BackupOnlineToDirectory(ctx context.Context, directory string, retention int) (BackupMetadata, error) {
	if strings.TrimSpace(directory) == "" {
		return BackupMetadata{}, errors.New("backup directory is required")
	}
	if retention < 1 || retention > 1000 {
		return BackupMetadata{}, errors.New("backup retention must be between 1 and 1000")
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return BackupMetadata{}, fmt.Errorf("create player session backup directory: %w", err)
	}
	outputPath := filepath.Join(directory, uniqueBackupFileName(directory))
	metadataPath := DefaultBackupMetadataPath(outputPath)
	metadata, err := store.BackupOnline(ctx, outputPath, metadataPath, false)
	if err != nil {
		return BackupMetadata{}, err
	}
	if err := pruneBackups(directory, retention, filepath.Base(outputPath)); err != nil {
		return metadata, fmt.Errorf("prune old player session backups: %w", err)
	}
	return metadata, nil
}

// VerifyBackup verifies the backup bytes against sidecar metadata and opens
// the bbolt snapshot read-only to validate its schema and record invariants.
func VerifyBackup(ctx context.Context, backupPath, metadataPath string) (BackupVerification, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if backupPath == "" {
		return BackupVerification{}, errors.New("backup path is required")
	}
	if metadataPath == "" {
		metadataPath = DefaultBackupMetadataPath(backupPath)
	}
	backupPath, metadataPath = filepath.Clean(backupPath), filepath.Clean(metadataPath)
	metadata, err := readBackupMetadata(metadataPath)
	if err != nil {
		return BackupVerification{}, err
	}
	// Open with bbolt's read-only shared lock first, then validate and hash while
	// that lock is still held. A concurrent writer cannot mutate the snapshot
	// in place between the schema check and the checksum check.
	db, err := bolt.Open(backupPath, 0o400, &bolt.Options{ReadOnly: true, Timeout: backupLockTimeout})
	if err != nil {
		return BackupVerification{}, fmt.Errorf("open backup as bbolt database: %w", err)
	}
	var counts map[string]int
	viewErr := db.View(func(tx *bolt.Tx) error {
		txID := tx.ID()
		var validateErr error
		counts, validateErr = validateAndCountDatabaseTx(tx)
		if validateErr != nil {
			return fmt.Errorf("validate backup database: %w", validateErr)
		}
		if txID != metadata.BoltTxID {
			return fmt.Errorf("validate backup database: bbolt tx id %d does not match metadata bolt_tx_id %d",
				txID, metadata.BoltTxID)
		}
		if !equalBucketCounts(counts, metadata.Buckets) {
			return errors.New("validate backup database: bucket counts do not match metadata")
		}
		return nil
	})
	if viewErr != nil {
		_ = db.Close()
		return BackupVerification{}, viewErr
	}
	size, sha, hashErr := hashFile(ctx, backupPath)
	closeErr := db.Close()
	if hashErr != nil {
		return BackupVerification{}, hashErr
	}
	if closeErr != nil {
		return BackupVerification{}, fmt.Errorf("close backup database after verification: %w", closeErr)
	}
	if size != metadata.SizeBytes || sha != metadata.SHA256 {
		return BackupVerification{}, fmt.Errorf("backup checksum mismatch: file size=%d sha256=%s metadata size=%d sha256=%s",
			size, sha, metadata.SizeBytes, metadata.SHA256)
	}
	return BackupVerification{
		Valid: true, BackupPath: backupPath, MetadataPath: metadataPath,
		SizeBytes: size, SHA256: sha, BucketRecords: counts, Metadata: &metadata,
	}, nil
}

// VerifyStore validates an offline player-session store without modifying it.
// It uses the bbolt read-only shared lock, so a live coordinator makes it fail
// instead of racing with writes; hashing happens while that lock is held.
func VerifyStore(ctx context.Context, databasePath string) (BackupVerification, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if databasePath == "" {
		return BackupVerification{}, errors.New("store path is required")
	}
	databasePath = filepath.Clean(databasePath)
	db, err := bolt.Open(databasePath, 0o400, &bolt.Options{ReadOnly: true, Timeout: backupLockTimeout})
	if err != nil {
		return BackupVerification{}, fmt.Errorf("open player session database read-only (stop the coordinator first): %w", err)
	}
	var counts map[string]int
	viewErr := db.View(func(tx *bolt.Tx) error {
		var validateErr error
		counts, validateErr = validateAndCountDatabaseTx(tx)
		if validateErr != nil {
			return fmt.Errorf("validate player session database: %w", validateErr)
		}
		return nil
	})
	if viewErr != nil {
		_ = db.Close()
		return BackupVerification{}, viewErr
	}
	size, sha, hashErr := hashFile(ctx, databasePath)
	closeErr := db.Close()
	if hashErr != nil {
		return BackupVerification{}, hashErr
	}
	if closeErr != nil {
		return BackupVerification{}, fmt.Errorf("close player session database after verification: %w", closeErr)
	}
	return BackupVerification{Valid: true, StorePath: databasePath, SizeBytes: size, SHA256: sha, BucketRecords: counts}, nil
}

// RestoreBackup validates backup, then installs it at targetPath without ever
// overwriting a live store. It holds the coordinator-honored .sessions.lock path
// lock for the target store and an exclusive flock on the staged snapshot inode
// (which follows that inode through rename). A running coordinator, a restore
// in progress, and a coordinator started concurrently against the target are
// therefore excluded by the path lock; the existing target is additionally
// locked before it is moved aside, and the newly installed target remains
// locked until this function returns.
func RestoreBackup(ctx context.Context, backupPath, metadataPath, targetPath string, replace bool) (RestoreResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if backupPath == "" || targetPath == "" {
		return RestoreResult{}, errors.New("backup path and target store path are required")
	}
	backupPath, targetPath = filepath.Clean(backupPath), filepath.Clean(targetPath)
	if pathsReferToSameFile(backupPath, targetPath) {
		return RestoreResult{}, fmt.Errorf("backup path %s and restore target %s must differ", backupPath, targetPath)
	}
	verification, err := VerifyBackup(ctx, backupPath, metadataPath)
	if err != nil {
		return RestoreResult{}, err
	}
	if verification.MetadataPath != "" {
		metadataPath = verification.MetadataPath
	}
	backupPath = verification.BackupPath
	if pathsReferToSameFile(backupPath, targetPath) {
		return RestoreResult{}, fmt.Errorf("backup path %s and restore target %s must differ", backupPath, targetPath)
	}
	parent := filepath.Dir(targetPath)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return RestoreResult{}, fmt.Errorf("create restore target directory: %w", err)
	}
	storeLock, err := lockSessionStore(parent)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("restore target store %s is locked (stop the coordinator before restore): %w", parent, err)
	}
	defer storeLock.Close()
	targetExists := false
	if info, statErr := os.Stat(targetPath); statErr == nil {
		if info.IsDir() {
			return RestoreResult{}, fmt.Errorf("restore target %s is a directory; --store must name sessions.db or a store directory", targetPath)
		}
		targetExists = true
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return RestoreResult{}, fmt.Errorf("stat restore target: %w", statErr)
	}
	if targetExists && !replace {
		return RestoreResult{}, fmt.Errorf("restore target %s already exists; refusing to overwrite it (stop the coordinator and pass --replace to move it aside first)", targetPath)
	}
	var targetLock *os.File
	if targetExists {
		locked, lockErr := persist.LockDirectory(targetPath)
		if lockErr != nil {
			return RestoreResult{}, fmt.Errorf("restore target %s is locked by another process (stop the coordinator before restore): %w", targetPath, lockErr)
		}
		targetLock = locked
		defer targetLock.Close()
	}
	temp, err := newBackupTemp(parent)
	if err != nil {
		return RestoreResult{}, err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	if err := copyVerifiedBackup(ctx, backupPath, temp, verification.SizeBytes, verification.SHA256); err != nil {
		_ = temp.Close()
		return RestoreResult{}, err
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return RestoreResult{}, fmt.Errorf("sync staged restore: %w", err)
	}
	if err := temp.Close(); err != nil {
		return RestoreResult{}, fmt.Errorf("close staged restore: %w", err)
	}
	metadata := *verification.Metadata
	if counts, err := verifyDatabaseFile(tempPath, metadata); err != nil {
		return RestoreResult{}, fmt.Errorf("validate staged restore: %w", err)
	} else if !equalBucketCounts(counts, verification.BucketRecords) {
		return RestoreResult{}, errors.New("staged restore bucket counts changed unexpectedly")
	}
	// Lock the staged inode BEFORE rename. The exclusive flock follows the inode
	// to targetPath, so the installed database cannot be opened for writing by
	// another process while this restore is completing.
	newFileLock, err := persist.LockDirectory(tempPath)
	if err != nil {
		return RestoreResult{}, fmt.Errorf("lock staged restore target: %w", err)
	}
	defer newFileLock.Close()
	if !targetExists {
		if _, statErr := os.Stat(targetPath); statErr == nil {
			return RestoreResult{}, fmt.Errorf("restore target %s appeared during restore; refusing to overwrite it", targetPath)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return RestoreResult{}, fmt.Errorf("stat restore target before install: %w", statErr)
		}
	}
	previous := ""
	if targetExists {
		previous = uniquePreRestorePath(targetPath)
		if err := os.Rename(targetPath, previous); err != nil {
			return RestoreResult{}, fmt.Errorf("move existing store aside: %w", err)
		}
	}
	if err := os.Rename(tempPath, targetPath); err != nil {
		if previous != "" {
			_ = os.Rename(previous, targetPath)
		}
		return RestoreResult{}, fmt.Errorf("install restored store: %w", err)
	}
	if err := syncDirectory(parent); err != nil {
		_ = os.Remove(targetPath)
		if previous != "" {
			_ = os.Rename(previous, targetPath)
		}
		return RestoreResult{}, fmt.Errorf("sync restore target directory (restore rolled back): %w", err)
	}
	// The staged snapshot was fully validated before rename and the installed
	// inode is still exclusively locked by newFileLock (plus the path lock);
	// re-opening it read-only here would conflict with that lock, so the lock
	// protocol itself is the final guarantee that no writer raced the install.
	return RestoreResult{
		Restored: true, TargetPath: targetPath, BackupPath: backupPath,
		SizeBytes: verification.SizeBytes, SHA256: verification.SHA256,
		PreviousTargetPath: previous, BucketRecords: verification.BucketRecords, Metadata: metadata,
	}, nil
}

const sessionStoreLockName = ".sessions.lock"

func sessionStoreLockPath(root string) string {
	return filepath.Join(root, sessionStoreLockName)
}

// lockSessionStore takes the coordinator-honored path lock for a player-session
// store. session.Open holds this lock for the Store lifetime and RestoreBackup
// holds it while staging/installing, so a coordinator cannot start against a
// target that is being restored (including a target that does not yet exist).
func lockSessionStore(root string) (*os.File, error) {
	lock, err := persist.LockDirectory(sessionStoreLockPath(root))
	if err != nil {
		return nil, fmt.Errorf("lock player session store (another coordinator or restore may be using it): %w", err)
	}
	return lock, nil
}

// pathsReferToSameFile compares absolute paths and existing inodes (including
// symlinks and hard links), so overwrite/restore cannot target a live database
// or the backup being restored through an alias.
func pathsReferToSameFile(left, right string) bool {
	leftAbs, leftErr := filepath.Abs(left)
	rightAbs, rightErr := filepath.Abs(right)
	if leftErr == nil && rightErr == nil && leftAbs == rightAbs {
		return true
	}
	leftInfo, leftStatErr := os.Stat(left)
	rightInfo, rightStatErr := os.Stat(right)
	return leftStatErr == nil && rightStatErr == nil && os.SameFile(leftInfo, rightInfo)
}

func validateBackupDestinations(databasePath, outputPath, metadataPath string, overwrite bool) error {
	if pathsReferToSameFile(outputPath, metadataPath) {
		return errors.New("backup output and metadata paths must differ")
	}
	if databasePath != "" &&
		(pathsReferToSameFile(outputPath, databasePath) || pathsReferToSameFile(metadataPath, databasePath)) {
		return fmt.Errorf("backup output/metadata paths must not equal or alias the source database path %s", databasePath)
	}
	if overwrite {
		return nil
	}
	for _, path := range []string{outputPath, metadataPath} {
		if _, err := os.Stat(path); err == nil {
			return fmt.Errorf("backup path %s already exists; refusing to overwrite it without --overwrite", path)
		} else if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("stat backup path %s: %w", path, err)
		}
	}
	return nil
}

func newBackupTemp(directory string) (*os.File, error) {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return nil, fmt.Errorf("create backup directory: %w", err)
	}
	file, err := os.CreateTemp(directory, ".sessions-backup-*")
	if err != nil {
		return nil, fmt.Errorf("create backup temp file: %w", err)
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		_ = os.Remove(file.Name())
		return nil, fmt.Errorf("set backup temp permissions: %w", err)
	}
	return file, nil
}

func writeTxSnapshot(ctx context.Context, tx *bolt.Tx, file *os.File) (int64, string, error) {
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	hash := sha256.New()
	size, err := tx.WriteTo(io.MultiWriter(file, hash))
	if err != nil {
		return 0, "", fmt.Errorf("copy bbolt snapshot: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return 0, "", err
	}
	return size, hex.EncodeToString(hash.Sum(nil)), nil
}

func finalizeBackup(temp *os.File, metadata BackupMetadata, outputPath, metadataPath string, overwrite bool) error {
	tempPath := temp.Name()
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return fmt.Errorf("sync backup snapshot: %w", err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("close backup snapshot: %w", err)
	}
	metaBytes, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		return fmt.Errorf("encode backup metadata: %w", err)
	}
	metaBytes = append(metaBytes, '\n')
	metaTemp, err := newBackupTemp(filepath.Dir(metadataPath))
	if err != nil {
		return err
	}
	metaTempPath := metaTemp.Name()
	defer os.Remove(metaTempPath)
	if _, err := metaTemp.Write(metaBytes); err != nil {
		_ = metaTemp.Close()
		return fmt.Errorf("write backup metadata: %w", err)
	}
	if err := metaTemp.Sync(); err != nil {
		_ = metaTemp.Close()
		return fmt.Errorf("sync backup metadata: %w", err)
	}
	if err := metaTemp.Close(); err != nil {
		return fmt.Errorf("close backup metadata: %w", err)
	}
	if !overwrite {
		for _, path := range []string{outputPath, metadataPath} {
			if _, err := os.Stat(path); err == nil {
				return fmt.Errorf("backup path %s appeared before commit; refusing to overwrite", path)
			} else if !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("stat backup path %s: %w", path, err)
			}
		}
	}
	var oldOutput, oldMetadata string
	if overwrite {
		oldOutput, err = stashExistingFile(outputPath)
		if err != nil {
			return fmt.Errorf("stage existing backup snapshot: %w", err)
		}
		oldMetadata, err = stashExistingFile(metadataPath)
		if err != nil {
			if oldOutput != "" {
				_ = os.Rename(oldOutput, outputPath)
			}
			return fmt.Errorf("stage existing backup metadata: %w", err)
		}
	}
	restoreOld := func() {
		_ = os.Remove(outputPath)
		_ = os.Remove(metadataPath)
		if oldOutput != "" {
			_ = os.Rename(oldOutput, outputPath)
		}
		if oldMetadata != "" {
			_ = os.Rename(oldMetadata, metadataPath)
		}
	}
	if err := os.Rename(tempPath, outputPath); err != nil {
		restoreOld()
		return fmt.Errorf("install backup snapshot: %w", err)
	}
	if err := os.Rename(metaTempPath, metadataPath); err != nil {
		restoreOld()
		return fmt.Errorf("install backup metadata: %w", err)
	}
	if err := syncDirectory(filepath.Dir(outputPath)); err != nil {
		restoreOld()
		return fmt.Errorf("sync backup directory (previous backup pair restored): %w", err)
	}
	if filepath.Dir(metadataPath) != filepath.Dir(outputPath) {
		if err := syncDirectory(filepath.Dir(metadataPath)); err != nil {
			restoreOld()
			return fmt.Errorf("sync backup metadata directory (previous backup pair restored): %w", err)
		}
	}
	if oldOutput != "" {
		_ = os.Remove(oldOutput)
	}
	if oldMetadata != "" {
		_ = os.Remove(oldMetadata)
	}
	return nil
}

// stashExistingFile moves an existing regular file to a unique hidden path in
// the same directory so an overwrite can be rolled back as a pair. Directories
// are rejected rather than moved aside.
func stashExistingFile(path string) (string, error) {
	info, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return "", fmt.Errorf("backup path %s is a directory", path)
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".sessions-old-*")
	if err != nil {
		return "", err
	}
	oldPath := file.Name()
	if err := file.Close(); err != nil {
		_ = os.Remove(oldPath)
		return "", err
	}
	if err := os.Remove(oldPath); err != nil {
		_ = os.Remove(oldPath)
		return "", err
	}
	if err := os.Rename(path, oldPath); err != nil {
		return "", err
	}
	return oldPath, nil
}

func readBackupMetadata(path string) (BackupMetadata, error) {
	file, err := os.Open(path)
	if err != nil {
		return BackupMetadata{}, fmt.Errorf("open player session backup metadata: %w", err)
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var metadata BackupMetadata
	if err := decoder.Decode(&metadata); err != nil {
		return BackupMetadata{}, fmt.Errorf("decode player session backup metadata: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return BackupMetadata{}, errors.New("player session backup metadata contains multiple JSON values")
	}
	if err := validateBackupMetadata(metadata); err != nil {
		return BackupMetadata{}, err
	}
	return metadata, nil
}

func validateBackupMetadata(metadata BackupMetadata) error {
	if metadata.FormatVersion != BackupFormatVersion {
		return fmt.Errorf("unsupported player session backup metadata format %d", metadata.FormatVersion)
	}
	if _, err := time.Parse(time.RFC3339Nano, metadata.CreatedAt); err != nil {
		return fmt.Errorf("invalid backup created_at: %w", err)
	}
	if metadata.Source == "" {
		return errors.New("backup metadata source is required")
	}
	if metadata.Mode != BackupModeOffline && metadata.Mode != BackupModeOnline {
		return fmt.Errorf("unknown backup mode %q", metadata.Mode)
	}
	if metadata.SizeBytes <= 0 || !validLowerHex(metadata.SHA256, 64) {
		return errors.New("invalid backup size or checksum metadata")
	}
	if metadata.SessionRecordFormatVersion != formatVersion || metadata.PlayerDataFormatVersion != playerDataFormatVersion {
		return fmt.Errorf("unsupported session schema versions record=%d player_data=%d",
			metadata.SessionRecordFormatVersion, metadata.PlayerDataFormatVersion)
	}
	for _, bucket := range requiredBackupBuckets {
		count, found := metadata.Buckets[string(bucket)]
		if !found || count < 0 || len(metadata.Buckets) != len(requiredBackupBuckets) {
			return errors.New("backup metadata bucket counts are missing or extra")
		}
	}
	return nil
}

func verifyDatabaseFile(path string, metadata BackupMetadata) (map[string]int, error) {
	db, err := bolt.Open(path, 0o400, &bolt.Options{ReadOnly: true, Timeout: backupLockTimeout})
	if err != nil {
		return nil, fmt.Errorf("open backup as bbolt database: %w", err)
	}
	var counts map[string]int
	err = db.View(func(tx *bolt.Tx) error {
		var validateErr error
		counts, validateErr = validateAndCountDatabaseTx(tx)
		if validateErr != nil {
			return fmt.Errorf("validate backup database: %w", validateErr)
		}
		if !equalBucketCounts(counts, metadata.Buckets) {
			return errors.New("backup bucket counts do not match metadata")
		}
		return nil
	})
	closeErr := db.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close backup database: %w", closeErr)
	}
	return counts, nil
}

func validateAndCountDatabaseTx(tx *bolt.Tx) (map[string]int, error) {
	if tx == nil {
		return nil, errors.New("nil bbolt transaction")
	}
	counts := make(map[string]int, len(requiredBackupBuckets))
	for _, name := range requiredBackupBuckets {
		bucket := tx.Bucket(name)
		if bucket == nil {
			return nil, fmt.Errorf("required bucket %q is missing", name)
		}
		count := 0
		if err := bucket.ForEach(func(_, _ []byte) error {
			count++
			return nil
		}); err != nil {
			return nil, fmt.Errorf("scan bucket %q: %w", name, err)
		}
		counts[string(name)] = count
	}
	records := tx.Bucket(recordsBucket)
	if err := records.ForEach(func(key, _ []byte) error {
		record, found, err := loadRecord(records, key)
		if err != nil {
			return fmt.Errorf("records[%q]: %w", key, err)
		}
		if !found {
			return nil
		}
		if record.SnapshotChecksum != "" {
			snapshot := tx.Bucket(snapshotBucket).Get(key)
			if snapshot == nil || int64(len(snapshot)) != record.SnapshotSize {
				return fmt.Errorf("records[%q]: snapshot is missing or has the wrong size", key)
			}
			sum := sha256.Sum256(snapshot)
			if hex.EncodeToString(sum[:]) != record.SnapshotChecksum {
				return fmt.Errorf("records[%q]: snapshot checksum mismatch", key)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	for _, pair := range []struct {
		records   string
		snapshots []byte
	}{
		{string(playerDataBucket), playerDataSnapshotBucket},
		{string(playerDataPreviousBucket), playerDataPreviousSnapshotBucket},
	} {
		bucket := tx.Bucket([]byte(pair.records))
		snapshots := tx.Bucket(pair.snapshots)
		if err := bucket.ForEach(func(key, _ []byte) error {
			record, found, err := loadPlayerDataRecord(bucket, key)
			if err != nil {
				return fmt.Errorf("%s[%q]: %w", pair.records, key, err)
			}
			if !found {
				return nil
			}
			if _, err := verifiedPlayerDataSnapshot(snapshots, key, record); err != nil {
				return fmt.Errorf("%s[%q]: %w", pair.records, key, err)
			}
			return nil
		}); err != nil {
			return nil, err
		}
	}
	return counts, nil
}

func equalBucketCounts(left, right map[string]int) bool {
	if len(left) != len(right) {
		return false
	}
	for name, count := range left {
		if right[name] != count {
			return false
		}
	}
	return true
}

func hashFile(ctx context.Context, path string) (int64, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, "", fmt.Errorf("open backup file: %w", err)
	}
	defer file.Close()
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, "", err
		}
	}
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	if err != nil {
		return 0, "", fmt.Errorf("hash backup file: %w", err)
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return 0, "", err
		}
	}
	return size, hex.EncodeToString(hash.Sum(nil)), nil
}

func copyVerifiedBackup(ctx context.Context, sourcePath string, target *os.File, expectSize int64, expectSHA string) error {
	source, err := os.Open(sourcePath)
	if err != nil {
		return fmt.Errorf("open backup file: %w", err)
	}
	defer source.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(target, hash), source)
	if err != nil {
		return fmt.Errorf("copy backup file: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if size != expectSize || hex.EncodeToString(hash.Sum(nil)) != expectSHA {
		return errors.New("backup changed while restoring")
	}
	return nil
}

func uniqueBackupFileName(directory string) string {
	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	name := backupDirPrefix + stamp + backupFileSuffix
	for suffix := 1; ; suffix++ {
		_, err := os.Stat(filepath.Join(directory, name))
		if err == nil {
			name = fmt.Sprintf("%s%s-%d%s", backupDirPrefix, stamp, suffix, backupFileSuffix)
			continue
		}
		if errors.Is(err, os.ErrNotExist) {
			return name
		}
		return name
	}
}

func pruneBackups(directory string, retention int, keep string) error {
	entries, err := os.ReadDir(directory)
	if err != nil {
		return err
	}
	var backups []string
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, backupDirPrefix) || !strings.HasSuffix(name, backupFileSuffix) {
			continue
		}
		backups = append(backups, name)
	}
	sort.Strings(backups)
	candidates := make([]string, 0, len(backups))
	for _, name := range backups {
		if name != keep {
			candidates = append(candidates, name)
		}
	}
	remove := len(backups) - retention
	if remove > len(candidates) {
		remove = len(candidates)
	}
	for i := 0; i < remove; i++ {
		path := filepath.Join(directory, candidates[i])
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.Remove(DefaultBackupMetadataPath(path)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	// Remove sidecars whose .db file no longer exists (for example after an
	// interrupted manual cleanup) without touching unrelated files.
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasPrefix(name, backupDirPrefix) || !strings.HasSuffix(name, BackupMetadataSuffix) {
			continue
		}
		dbPath := filepath.Join(directory, strings.TrimSuffix(name, BackupMetadataSuffix))
		if _, err := os.Stat(dbPath); errors.Is(err, os.ErrNotExist) {
			_ = os.Remove(filepath.Join(directory, name))
		}
	}
	return nil
}

func uniquePreRestorePath(targetPath string) string {
	stamp := time.Now().UTC().Format("20060102T150405.000000000Z")
	path := targetPath + ".pre-restore-" + stamp
	for suffix := 1; ; suffix++ {
		_, err := os.Stat(path)
		if err == nil {
			path = fmt.Sprintf("%s.pre-restore-%s-%d", targetPath, stamp, suffix)
			continue
		}
		return path
	}
}

func syncDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}
