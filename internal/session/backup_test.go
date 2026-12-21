package session_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

func makeBackupFixture(t *testing.T) (string, string, session.BackupMetadata) {
	t.Helper()
	root := t.TempDir()
	store, err := session.Open(root)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	sealedForTest(t, store, testPlayer, strings.Repeat("b", 32), []byte("sealed-player-snapshot"))
	acquireForTest(t, store, nodeA, secondPlayer)
	snapshot := []byte("published-player-data-snapshot")
	putPlayerDataForTest(t, store, secondPlayer, nodeA, 1, 0, snapshot, playerRegion)
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	backupPath := filepath.Join(t.TempDir(), "sessions-backup.db")
	metadata, err := session.BackupFile(context.Background(), filepath.Join(root, "sessions.db"), backupPath, "", false)
	if err != nil {
		t.Fatalf("BackupFile: %v", err)
	}
	return root, backupPath, metadata
}

func TestOfflineBackupVerifyRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	_, backupPath, metadata := makeBackupFixture(t)
	if metadata.Mode != session.BackupModeOffline || metadata.FormatVersion != session.BackupFormatVersion {
		t.Fatalf("unexpected metadata header: %+v", metadata)
	}
	if len(metadata.SHA256) != 64 || metadata.SizeBytes <= 0 || metadata.Buckets["records"] != 2 ||
		metadata.Buckets["player_data"] != 1 {
		t.Fatalf("unexpected metadata: %+v", metadata)
	}
	if _, err := time.Parse(time.RFC3339Nano, metadata.CreatedAt); err != nil {
		t.Fatalf("invalid CreatedAt: %v", err)
	}
	if _, err := os.Stat(session.DefaultBackupMetadataPath(backupPath)); err != nil {
		t.Fatalf("metadata sidecar missing: %v", err)
	}

	verification, err := session.VerifyBackup(ctx, backupPath, "")
	if err != nil {
		t.Fatalf("VerifyBackup: %v", err)
	}
	if !verification.Valid || verification.SHA256 != metadata.SHA256 || verification.Metadata == nil ||
		verification.BucketRecords["records"] != 2 {
		t.Fatalf("unexpected verification: %+v", verification)
	}

	targetDir := t.TempDir()
	targetPath := filepath.Join(targetDir, "sessions.db")
	restored, err := session.RestoreBackup(ctx, backupPath, "", targetPath, false)
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	if !restored.Restored || restored.TargetPath != targetPath || restored.PreviousTargetPath != "" ||
		restored.SHA256 != metadata.SHA256 {
		t.Fatalf("unexpected restore result: %+v", restored)
	}
	reopened, err := session.Open(targetDir)
	if err != nil {
		t.Fatalf("Open restored store: %v", err)
	}
	defer reopened.Close()
	record, err := reopened.Query(ctx, nodeA, testPlayer)
	if err != nil || record.State != session.Sealed {
		t.Fatalf("restored sealed record = %+v, err=%v", record, err)
	}
	playerData, snapshot, err := reopened.GetPlayerData(ctx, nodeA, secondPlayer, 1)
	if err != nil || string(snapshot) != "published-player-data-snapshot" || playerData.SnapshotChecksum != checksumOf(snapshot) {
		t.Fatalf("restored player data = %+v snapshot=%q err=%v", playerData, snapshot, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close restored: %v", err)
	}
	storeVerification, err := session.VerifyStore(ctx, targetPath)
	if err != nil || !storeVerification.Valid || storeVerification.BucketRecords["records"] != 2 {
		t.Fatalf("VerifyStore restored = %+v, err=%v", storeVerification, err)
	}
}

func TestOfflineBackupAndVerifyRequireStoppedWriter(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store := openTestStore(t, root)
	acquireForTest(t, store, nodeA, testPlayer)
	output := filepath.Join(t.TempDir(), "live-backup.db")
	if _, err := session.BackupFile(ctx, filepath.Join(root, "sessions.db"), output, "", false); err == nil {
		t.Fatal("offline BackupFile succeeded while the store writer lock was held")
	}
	if _, err := os.Stat(output); err == nil {
		t.Fatal("failed live offline backup left an output artifact")
	}
	if _, err := session.VerifyStore(ctx, filepath.Join(root, "sessions.db")); err == nil {
		t.Fatal("VerifyStore succeeded while the store writer lock was held")
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := session.BackupFile(ctx, filepath.Join(root, "sessions.db"), output, "", false); err != nil {
		t.Fatalf("offline BackupFile after close: %v", err)
	}
	if _, err := session.VerifyStore(ctx, filepath.Join(root, "sessions.db")); err != nil {
		t.Fatalf("VerifyStore after close: %v", err)
	}
}

func TestOnlineBackupDuringConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store := openTestStore(t, root)
	acquired := acquireForTest(t, store, nodeA, testPlayer)
	progress := make(chan struct{}, 1)
	stop := make(chan struct{})
	writerErr := make(chan error, 1)
	go func() {
		expected := uint64(0)
		for i := 0; ; i++ {
			select {
			case <-stop:
				writerErr <- nil
				return
			default:
			}
			snapshot := []byte(fmt.Sprintf("online-player-snapshot-%d", i))
			if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, acquired.SessionEpoch, expected, snapshot, checksumOf(snapshot), playerRegion); err != nil {
				writerErr <- err
				return
			}
			expected++
			if i == 2 {
				select {
				case progress <- struct{}{}:
				default:
				}
			}
		}
	}()
	<-progress
	backupDir := t.TempDir()
	backups := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		output := filepath.Join(backupDir, fmt.Sprintf("online-%d.db", i))
		metadata, err := store.BackupOnline(ctx, output, "", false)
		if err != nil {
			t.Fatalf("BackupOnline during writes: %v", err)
		}
		if metadata.Mode != session.BackupModeOnline || metadata.Buckets["player_data"] != 1 {
			t.Fatalf("unexpected online metadata: %+v", metadata)
		}
		verification, err := session.VerifyBackup(ctx, output, "")
		if err != nil || !verification.Valid {
			t.Fatalf("VerifyBackup online backup = %+v, err=%v", verification, err)
		}
		backups = append(backups, output)
	}
	close(stop)
	if err := <-writerErr; err != nil {
		t.Fatalf("concurrent writer: %v", err)
	}

	targetDir := t.TempDir()
	restored, err := session.RestoreBackup(ctx, backups[len(backups)-1], "", filepath.Join(targetDir, "sessions.db"), false)
	if err != nil || !restored.Restored {
		t.Fatalf("RestoreBackup online backup = %+v, err=%v", restored, err)
	}
	reopened, err := session.Open(targetDir)
	if err != nil {
		t.Fatalf("Open restored online backup: %v", err)
	}
	defer reopened.Close()
	record, snapshot, err := reopened.GetPlayerData(ctx, nodeA, testPlayer, acquired.SessionEpoch)
	if err != nil {
		t.Fatalf("GetPlayerData from restored online backup: %v", err)
	}
	if record.Version == 0 || record.SnapshotChecksum != checksumOf(snapshot) {
		t.Fatalf("restored online player data invalid: record=%+v snapshot=%q", record, snapshot)
	}
}

func TestOnlineBackupDirectoryRetention(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store := openTestStore(t, root)
	acquireForTest(t, store, nodeA, testPlayer)
	directory := t.TempDir()
	for i := 0; i < 3; i++ {
		if _, err := store.BackupOnlineToDirectory(ctx, directory, 2); err != nil {
			t.Fatalf("BackupOnlineToDirectory %d: %v", i, err)
		}
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	dbCount, metaCount := 0, 0
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, "sessions-") && strings.HasSuffix(name, ".db") {
			dbCount++
			if _, err := session.VerifyBackup(ctx, filepath.Join(directory, name), ""); err != nil {
				t.Fatalf("VerifyBackup retained %s: %v", name, err)
			}
		}
		if strings.HasPrefix(name, "sessions-") && strings.HasSuffix(name, ".meta.json") {
			metaCount++
		}
	}
	if dbCount != 2 || metaCount != 2 {
		t.Fatalf("retention kept db=%d meta=%d, want 2/2; entries=%v", dbCount, metaCount, entries)
	}
	if _, err := store.BackupOnlineToDirectory(ctx, directory, 1001); err == nil {
		t.Fatal("BackupOnlineToDirectory accepted retention > 1000")
	}
}

func TestVerifyBackupRejectsTruncatedCorruptAndInvalid(t *testing.T) {
	ctx := context.Background()
	_, backupPath, metadata := makeBackupFixture(t)
	metadataPath := session.DefaultBackupMetadataPath(backupPath)
	backupBytes, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	truncated := filepath.Join(t.TempDir(), "truncated.db")
	if err := os.WriteFile(truncated, backupBytes[:len(backupBytes)-16], 0o600); err != nil {
		t.Fatalf("write truncated: %v", err)
	}
	if _, err := session.VerifyBackup(ctx, truncated, metadataPath); err == nil {
		t.Fatal("VerifyBackup accepted a truncated backup")
	}
	target := filepath.Join(t.TempDir(), "sessions.db")
	if _, err := session.RestoreBackup(ctx, truncated, metadataPath, target, false); err == nil {
		t.Fatal("RestoreBackup accepted a truncated backup")
	}
	if _, err := os.Stat(target); err == nil {
		t.Fatal("rejected restore created a target")
	}

	corrupt := filepath.Join(t.TempDir(), "corrupt.db")
	corruptBytes := append([]byte(nil), backupBytes...)
	corruptBytes[len(corruptBytes)/2] ^= 0xff
	if err := os.WriteFile(corrupt, corruptBytes, 0o600); err != nil {
		t.Fatalf("write corrupt: %v", err)
	}
	if _, err := session.VerifyBackup(ctx, corrupt, metadataPath); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("VerifyBackup corrupt error = %v, want checksum mismatch", err)
	}

	missingMeta := filepath.Join(t.TempDir(), "missing-meta.db")
	if err := os.WriteFile(missingMeta, backupBytes, 0o600); err != nil {
		t.Fatalf("write missing metadata backup: %v", err)
	}
	if _, err := session.VerifyBackup(ctx, missingMeta, ""); err == nil {
		t.Fatal("VerifyBackup accepted a backup without metadata")
	}

	invalid := filepath.Join(t.TempDir(), "not-bbolt.db")
	invalidBytes := []byte("this is not a bbolt database")
	if err := os.WriteFile(invalid, invalidBytes, 0o600); err != nil {
		t.Fatalf("write invalid: %v", err)
	}
	invalidMeta := metadata
	sum := sha256.Sum256(invalidBytes)
	invalidMeta.SizeBytes = int64(len(invalidBytes))
	invalidMeta.SHA256 = hex.EncodeToString(sum[:])
	writeBackupMetadataForTest(t, session.DefaultBackupMetadataPath(invalid), invalidMeta)
	if _, err := session.VerifyBackup(ctx, invalid, ""); err == nil {
		t.Fatal("VerifyBackup accepted non-bbolt bytes with matching checksum")
	}

	schemaInvalid := filepath.Join(t.TempDir(), "schema-invalid.db")
	if err := os.WriteFile(schemaInvalid, backupBytes, 0o600); err != nil {
		t.Fatalf("write schema-invalid copy: %v", err)
	}
	db, err := bolt.Open(schemaInvalid, 0o600, nil)
	if err != nil {
		t.Fatalf("open schema-invalid: %v", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("records")).Put([]byte(testPlayer), []byte("{not-json"))
	}); err != nil {
		_ = db.Close()
		t.Fatalf("corrupt record: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close schema-invalid: %v", err)
	}
	schemaBytes, err := os.ReadFile(schemaInvalid)
	if err != nil {
		t.Fatalf("read schema-invalid: %v", err)
	}
	schemaMeta := metadata
	sum = sha256.Sum256(schemaBytes)
	schemaMeta.SizeBytes = int64(len(schemaBytes))
	schemaMeta.SHA256 = hex.EncodeToString(sum[:])
	writeBackupMetadataForTest(t, session.DefaultBackupMetadataPath(schemaInvalid), schemaMeta)
	if _, err := session.VerifyBackup(ctx, schemaInvalid, ""); err == nil || !strings.Contains(err.Error(), "validate backup") {
		t.Fatalf("VerifyBackup schema-invalid error = %v, want validation failure", err)
	}
}

func TestRestoreRefusesLiveOrExistingTargetUnlessReplacedOffline(t *testing.T) {
	ctx := context.Background()
	_, backupPath, _ := makeBackupFixture(t)
	existingRoot := t.TempDir()
	existing, err := session.Open(existingRoot)
	if err != nil {
		t.Fatalf("Open existing: %v", err)
	}
	acquireForTest(t, existing, nodeB, testPlayer)
	if err := existing.Close(); err != nil {
		t.Fatalf("Close existing: %v", err)
	}
	target := filepath.Join(existingRoot, "sessions.db")
	before, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read existing: %v", err)
	}

	if _, err := session.RestoreBackup(ctx, backupPath, "", target, false); err == nil {
		t.Fatal("RestoreBackup overwrote an existing target without replace")
	}
	afterRefusal, err := os.ReadFile(target)
	if err != nil || string(afterRefusal) != string(before) {
		t.Fatal("refused restore modified the existing target")
	}

	live, err := session.Open(existingRoot)
	if err != nil {
		t.Fatalf("reopen existing live: %v", err)
	}
	// session.Open runs an idempotent bucket-init write transaction, so capture
	// the bytes after the live writer has opened and before the restore attempt.
	beforeLive, err := os.ReadFile(target)
	if err != nil {
		_ = live.Close()
		t.Fatalf("read live target: %v", err)
	}
	if _, err := session.RestoreBackup(ctx, backupPath, "", target, true); err == nil || !strings.Contains(err.Error(), "locked") {
		_ = live.Close()
		t.Fatalf("RestoreBackup replace while live error = %v, want locked refusal", err)
	}
	if err := live.Close(); err != nil {
		t.Fatalf("close live: %v", err)
	}
	stillAfterLive, err := os.ReadFile(target)
	if err != nil || string(stillAfterLive) != string(beforeLive) {
		t.Fatal("live refusal modified the existing target")
	}

	restored, err := session.RestoreBackup(ctx, backupPath, "", target, true)
	if err != nil {
		t.Fatalf("RestoreBackup replace offline: %v", err)
	}
	if restored.PreviousTargetPath == "" {
		t.Fatal("replace restore did not report the previous target path")
	}
	previousBytes, err := os.ReadFile(restored.PreviousTargetPath)
	if err != nil || string(previousBytes) != string(beforeLive) {
		t.Fatalf("previous target was not preserved: %v", err)
	}
	reopened, err := session.Open(existingRoot)
	if err != nil {
		t.Fatalf("Open replaced target: %v", err)
	}
	defer reopened.Close()
	if _, err := reopened.Query(ctx, nodeA, testPlayer); err != nil {
		t.Fatalf("restored target does not contain backup data: %v", err)
	}
}

func TestOnlineBackupRejectsLiveStoreAliases(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store := openTestStore(t, root)
	acquireForTest(t, store, nodeA, testPlayer)
	storePath := filepath.Join(root, "sessions.db")

	if _, err := store.BackupOnline(ctx, storePath, "", true); err == nil {
		t.Fatal("BackupOnline overwrote live store via output path")
	}
	if _, err := store.BackupOnline(ctx, filepath.Join(t.TempDir(), "out.db"), storePath, true); err == nil {
		t.Fatal("BackupOnline overwrote live store via metadata path")
	}
	alias := filepath.Join(t.TempDir(), "store-alias.db")
	if err := os.Symlink(storePath, alias); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := store.BackupOnline(ctx, alias, "", true); err == nil || !strings.Contains(err.Error(), "alias") {
		t.Fatalf("BackupOnline symlink alias error = %v, want alias rejection", err)
	}
	if _, err := store.Query(ctx, nodeA, testPlayer); err != nil {
		t.Fatalf("live store unreadable after rejected backups: %v", err)
	}
	if _, err := session.BackupFile(ctx, storePath, storePath, "", true); err == nil {
		t.Fatal("BackupFile overwrote source database")
	}
}

func TestStorePathLockExcludesSecondOpenAndRestore(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	store := openTestStore(t, root)
	acquireForTest(t, store, nodeA, testPlayer)
	if second, err := session.Open(root); err == nil {
		_ = second.Close()
		t.Fatal("second session.Open succeeded while the store path lock was held")
	}
	_, backupPath, _ := makeBackupFixture(t)
	target := filepath.Join(root, "sessions.db")
	if _, err := session.RestoreBackup(ctx, backupPath, "", target, true); err == nil || !strings.Contains(err.Error(), "locked") {
		t.Fatalf("RestoreBackup while coordinator lock held error = %v, want locked", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := session.RestoreBackup(ctx, backupPath, "", target, true); err != nil {
		t.Fatalf("RestoreBackup after store close: %v", err)
	}

	// A target that does not exist yet is also protected by the store path lock:
	// a coordinator honors .sessions.lock in session.Open, and restore holds it
	// before staging/installing.
	absentRoot := t.TempDir()
	lock, err := persist.LockDirectory(filepath.Join(absentRoot, ".sessions.lock"))
	if err != nil {
		t.Fatalf("hold test path lock: %v", err)
	}
	absentTarget := filepath.Join(absentRoot, "sessions.db")
	if _, err := session.RestoreBackup(ctx, backupPath, "", absentTarget, false); err == nil || !strings.Contains(err.Error(), "locked") {
		_ = lock.Close()
		t.Fatalf("RestoreBackup to absent target with path lock held error = %v, want locked", err)
	}
	if err := lock.Close(); err != nil {
		t.Fatalf("release test path lock: %v", err)
	}
	if _, err := session.RestoreBackup(ctx, backupPath, "", absentTarget, false); err != nil {
		t.Fatalf("RestoreBackup after path lock release: %v", err)
	}
	reopened, err := session.Open(absentRoot)
	if err != nil {
		t.Fatalf("Open restored target after lock release: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close restored target: %v", err)
	}
}

func TestRestoreRejectsBackupPathEqualToTarget(t *testing.T) {
	ctx := context.Background()
	_, backupPath, _ := makeBackupFixture(t)
	before, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("read backup: %v", err)
	}
	if _, err := session.RestoreBackup(ctx, backupPath, "", backupPath, true); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("RestoreBackup backup==target error = %v, want must differ", err)
	}
	after, err := os.ReadFile(backupPath)
	if err != nil || string(after) != string(before) {
		t.Fatal("rejected backup==target restore modified the backup")
	}
	alias := filepath.Join(t.TempDir(), "target-alias.db")
	if err := os.Symlink(backupPath, alias); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := session.RestoreBackup(ctx, backupPath, "", alias, true); err == nil || !strings.Contains(err.Error(), "must differ") {
		t.Fatalf("RestoreBackup backup==symlink target error = %v, want must differ", err)
	}
	if _, err := session.VerifyBackup(ctx, backupPath, ""); err != nil {
		t.Fatalf("backup invalid after rejected restores: %v", err)
	}
}

func TestOverwriteBackupPairRollbackAndReplacement(t *testing.T) {
	ctx := context.Background()
	sourceRoot, backupPath, _ := makeBackupFixture(t)
	sourceDB := filepath.Join(sourceRoot, "sessions.db")
	oldBytes, err := os.ReadFile(backupPath)
	if err != nil {
		t.Fatalf("read old backup: %v", err)
	}
	metadataDir := t.TempDir()
	// metadataPath is a directory, so staging metadata fails after the old output
	// was moved aside; the old output must be restored byte-for-byte and the old
	// sidecar pair must remain valid.
	if _, err := session.BackupFile(ctx, sourceDB, backupPath, metadataDir, true); err == nil {
		t.Fatal("BackupFile overwrite with metadata path as directory succeeded")
	}
	after, err := os.ReadFile(backupPath)
	if err != nil || string(after) != string(oldBytes) {
		t.Fatal("failed overwrite lost or modified the old backup output")
	}
	if _, err := session.VerifyBackup(ctx, backupPath, ""); err != nil {
		t.Fatalf("old backup pair no longer verifies after failed overwrite: %v", err)
	}

	if _, err := session.BackupFile(ctx, sourceDB, backupPath, "", true); err != nil {
		t.Fatalf("overwrite backup replacement failed: %v", err)
	}
	if _, err := session.VerifyBackup(ctx, backupPath, ""); err != nil {
		t.Fatalf("replaced backup pair does not verify: %v", err)
	}
	entries, err := os.ReadDir(filepath.Dir(backupPath))
	if err != nil {
		t.Fatalf("read backup dir: %v", err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".sessions-old-") {
			t.Fatalf("overwrite left old backup staging file %s", entry.Name())
		}
	}
}

func TestVerifyBackupRejectsMetadataTxIDMismatch(t *testing.T) {
	ctx := context.Background()
	_, backupPath, metadata := makeBackupFixture(t)
	metadata.BoltTxID++
	tampered := filepath.Join(t.TempDir(), "tampered.meta.json")
	writeBackupMetadataForTest(t, tampered, metadata)
	if _, err := session.VerifyBackup(ctx, backupPath, tampered); err == nil || !strings.Contains(err.Error(), "bolt_tx_id") {
		t.Fatalf("VerifyBackup txid mismatch error = %v, want bolt_tx_id rejection", err)
	}
}

func writeBackupMetadataForTest(t *testing.T, path string, metadata session.BackupMetadata) {
	t.Helper()
	encoded, err := json.MarshalIndent(metadata, "", "  ")
	if err != nil {
		t.Fatalf("marshal metadata: %v", err)
	}
	if err := os.WriteFile(path, append(encoded, '\n'), 0o600); err != nil {
		t.Fatalf("write metadata: %v", err)
	}
}
