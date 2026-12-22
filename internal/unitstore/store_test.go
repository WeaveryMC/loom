package unitstore

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

func testID(epoch uint64) Identity {
	return Identity{UnitID: "U1", World: "world", OwnershipEpoch: epoch}
}

func record(seq uint64, payload string) Record {
	return Record{Seq: seq, Region: Region{X: 100, Z: 100}, Cell: "c1", OpID: "op-" + payload, Type: "chunk", Payload: []byte(payload)}
}

func mustOpen(t *testing.T, dir string, id Identity, opts ...Options) *Store {
	t.Helper()
	s, err := Open(dir, id, opts...)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return s
}

func TestGroupCommitFsyncAckAndRecovery(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	hooks := &Hooks{GroupWindow: 80 * time.Millisecond, OnGroup: func(int) {}}
	s := mustOpen(t, dir, id, Options{MaxGroup: 16, Hooks: hooks})
	const n = 8
	var wg sync.WaitGroup
	results := make([]CommitResult, n)
	errs := make([]error, n)
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = s.Commit([]Record{record(0, "v"+string(rune('a'+i)))})
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("commit %d: %v", i, err)
		}
	}
	sort.Slice(results, func(i, j int) bool { return results[i].CommitSeq < results[j].CommitSeq })
	for i, r := range results {
		if r.CommitSeq != uint64(i+1) || r.FirstSeq != uint64(i+1) || r.Count != 1 {
			t.Fatalf("result %d: %+v", i, r)
		}
	}
	if got := s.FsyncCount(); got != 1 {
		t.Fatalf("group commit fsync count=%d want 1", got)
	}
	if got := s.GroupCount(); got != 1 {
		t.Fatalf("group count=%d want 1", got)
	}
	if got := s.MaxGroupSize(); got != n {
		t.Fatalf("max group=%d want %d", got, n)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir, id)
	defer s2.Close()
	rec := s2.Recovery()
	if rec.CommittedSeq != n || len(rec.Records) != n {
		t.Fatalf("recovery seq=%d records=%d", rec.CommittedSeq, len(rec.Records))
	}
	for i, r := range rec.Records {
		if r.Seq != uint64(i+1) || r.PayloadHash != hashPayload(r.Payload) {
			t.Fatalf("record %d: %+v", i, r)
		}
	}
	if s2.Manifest().CommittedChecksum != results[len(results)-1].Checksum {
		t.Fatalf("manifest checksum mismatch")
	}
}

func TestWALRawFormatIdentityAndNoBbolt(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "payload-1")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, walDir, walFile))
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) == 0 {
		t.Fatal("empty WAL")
	}
	records, res, end, err := DecodeBatchAt(raw, 0, id)
	if err != nil || res.CommitSeq != 1 || res.Count != 1 || end != len(raw) {
		t.Fatalf("decode: %+v end=%d err=%v", res, end, err)
	}
	if records[0].PayloadHash != hashPayload(records[0].Payload) {
		t.Fatalf("payload hash: %+v", records[0])
	}
	if _, _, _, err := DecodeBatchAt(raw, 0, testID(2)); !errors.Is(err, ErrEpochMismatch) {
		t.Fatalf("epoch mismatch decode err=%v", err)
	}
	wrong := id
	wrong.UnitID = "U2"
	if _, _, _, err := DecodeBatchAt(raw, 0, wrong); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("identity mismatch decode err=%v", err)
	}
	// No central bbolt / .db artifact in the unit store.
	err = filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if !info.IsDir() && (filepath.Ext(path) == ".db" || filepath.Ext(path) == ".bolt") {
			t.Errorf("unexpected bbolt artifact: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, manifestFile)); err != nil {
		t.Fatal("manifest missing")
	}
}

func TestUncommittedTailTruncated(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// A complete batch beyond manifest.committed_seq is uncommitted and must be discarded on recovery.
	raw2, _, err := EncodeBatch(id, []Record{{Seq: 2, Region: Region{X: 100, Z: 100}, Cell: "c1", OpID: "op-uncommitted", Type: "chunk", Payload: []byte("uncommitted"), PayloadHash: hashPayload([]byte("uncommitted"))}})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, walDir, walFile), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(raw2); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir, id)
	defer s2.Close()
	rec := s2.Recovery()
	if rec.CommittedSeq != 1 || len(rec.Records) != 1 || rec.Records[0].Payload[0] != 'c' {
		t.Fatalf("recovery: %+v", rec)
	}
	if rec.TruncatedTailBytes != int64(len(raw2)) {
		t.Fatalf("truncated=%d want %d", rec.TruncatedTailBytes, len(raw2))
	}
	st, _ := os.Stat(filepath.Join(dir, walDir, walFile))
	if st.Size() == 0 {
		t.Fatal("WAL not preserved after truncation")
	}
}

func TestPartialTrailingBytesTruncated(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, walDir, walFile), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	junk := []byte("LOOMUWAL\x00\x00")
	if _, err := f.Write(junk); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir, id)
	defer s2.Close()
	rec := s2.Recovery()
	if rec.CommittedSeq != 1 || len(rec.Records) != 1 || rec.TruncatedTailBytes != int64(len(junk)) {
		t.Fatalf("partial tail recovery: %+v", rec)
	}
}

func TestCorruptCommittedFailsClosed(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, walDir, walFile)
	raw, _ := os.ReadFile(walPath)
	raw[len(raw)-1] ^= 0xff // batch CRC corruption in committed batch
	if err := os.WriteFile(walPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, id); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt committed WAL err=%v", err)
	}
	info, _ := os.Stat(walPath)
	if info.Size() != int64(len(raw)) {
		t.Fatal("committed WAL was truncated during failed open")
	}
}

func TestCorruptManifestFailsClosed(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, manifestFile), []byte("{bad json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, id); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt manifest err=%v", err)
	}
}

func TestFailureBoundariesNoAckAndRecovery(t *testing.T) {
	for _, tc := range []struct {
		name  string
		hooks *Hooks
	}{
		{"fail-write", &Hooks{FailWrite: errors.New("injected-write")}},
		{"fail-fsync", &Hooks{FailFsync: errors.New("injected-fsync")}},
		{"fail-after-wal-fsync", &Hooks{AfterWALFsync: func() error { return errors.New("injected-crash-after-fsync") }}},
		{"fail-manifest", &Hooks{FailManifest: errors.New("injected-manifest")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			id := testID(1)
			s := mustOpen(t, dir, id)
			if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
				t.Fatal(err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s2 := mustOpen(t, dir, id, Options{Hooks: tc.hooks})
			if _, err := s2.Commit([]Record{record(0, "unacked")}); !errors.Is(err, ErrFailed) {
				t.Fatalf("commit error=%v want ErrFailed", err)
			}
			// A failed store must fail closed until reopen, and no manifest advance may be acked.
			if _, err := s2.Commit([]Record{record(0, "after-fail")}); !errors.Is(err, ErrFailed) {
				t.Fatalf("post-failure commit error=%v", err)
			}
			_ = s2.Close()
			s3 := mustOpen(t, dir, id)
			defer s3.Close()
			rec := s3.Recovery()
			if rec.CommittedSeq != 1 || len(rec.Records) != 1 {
				t.Fatalf("recovery after failure: %+v", rec)
			}
			if s3.Manifest().CommittedSeq != 1 {
				t.Fatalf("manifest committed=%d", s3.Manifest().CommittedSeq)
			}
		})
	}
}

func TestCheckpointRecoveryAndCorruptCheckpoint(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Checkpoint([]byte("empty")); !errors.Is(err, ErrInvalid) {
		t.Fatalf("checkpoint before commit err=%v", err)
	}
	for i := 1; i <= 5; i++ {
		if _, err := s.Commit([]Record{record(0, "v"+string(rune('0'+i)))}); err != nil {
			t.Fatal(err)
		}
	}
	payload := []byte("snapshot-at-5")
	cp, err := s.Checkpoint(payload)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(payload)
	if cp.Seq != 5 || cp.Checksum != hex.EncodeToString(sum[:]) || cp.File == "" {
		t.Fatalf("checkpoint: %+v", cp)
	}
	if s.Manifest().CheckpointSeq != 5 {
		t.Fatalf("manifest checkpoint=%d", s.Manifest().CheckpointSeq)
	}
	for i := 6; i <= 8; i++ {
		if _, err := s.Commit([]Record{record(0, "v"+string(rune('0'+i)))}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir, id)
	rec := s2.Recovery()
	if rec.CheckpointSeq != 5 || string(rec.CheckpointPayload) != string(payload) || rec.CommittedSeq != 8 {
		t.Fatalf("checkpoint recovery: %+v", rec)
	}
	if len(rec.Records) != 3 || rec.Records[0].Seq != 6 || rec.Records[2].Seq != 8 {
		t.Fatalf("checkpoint replay records: %+v", rec.Records)
	}
	_ = s2.Close()
	// Corrupt checkpoint file must fail closed rather than replay past it.
	cpPath := filepath.Join(dir, checkpointDir, formatCheckpointFile(5))
	raw, _ := os.ReadFile(cpPath)
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(cpPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, id); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("corrupt checkpoint err=%v", err)
	}
}

func TestIdentityEpochLockIsolation(t *testing.T) {
	root := t.TempDir()
	dir1, err := UnitDir(root, "U1")
	if err != nil {
		t.Fatal(err)
	}
	dir2, err := UnitDir(root, "U2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := UnitDir(root, "../escape"); !errors.Is(err, ErrInvalid) {
		t.Fatal("unsafe UnitDir accepted")
	}
	id := testID(1)
	id2 := Identity{UnitID: "U2", World: "world", OwnershipEpoch: 1}
	s1 := mustOpen(t, dir1, id)
	if _, err := Open(dir1, id); !errors.Is(err, ErrLocked) {
		t.Fatalf("second opener err=%v", err)
	}
	if _, err := s1.Commit([]Record{record(0, "u1")}); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir2, id2)
	if _, err := s2.Commit([]Record{record(0, "u2")}); err != nil {
		t.Fatal(err)
	}
	// Close before checking identity/epoch manifest mismatches (directory lock is acquired first).
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir2, Identity{UnitID: "U1", World: "world", OwnershipEpoch: 1}); !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("identity mismatch err=%v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir1, testID(2)); !errors.Is(err, ErrEpochMismatch) {
		t.Fatalf("epoch mismatch err=%v", err)
	}
	// Reopen U1 succeeds after release; its records remain intact while U2's failure did not leak.
	s1b := mustOpen(t, dir1, id)
	if rec := s1b.Recovery(); rec.CommittedSeq != 1 || string(rec.Records[0].Payload) != "u1" {
		t.Fatalf("U1 isolation: %+v", rec)
	}
	_ = s1b.Close()
	// epoch mismatch at WAL level via wrong identity decode is covered in raw format test.
	s2b := mustOpen(t, dir2, id2)
	if rec := s2b.Recovery(); rec.CommittedSeq != 1 || string(rec.Records[0].Payload) != "u2" {
		t.Fatalf("U2 isolation: %+v", rec)
	}
	_ = s2b.Close()
}

func TestCheckpointManifestFailureFailsClosed(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir, id, Options{Hooks: &Hooks{FailManifest: errors.New("injected-checkpoint-manifest")}})
	if _, err := s2.Checkpoint([]byte("snapshot")); !errors.Is(err, ErrFailed) {
		t.Fatalf("checkpoint error=%v want ErrFailed", err)
	}
	_ = s2.Close()
	s3 := mustOpen(t, dir, id)
	defer s3.Close()
	if s3.Manifest().CheckpointSeq != 0 {
		t.Fatalf("checkpoint committed despite manifest failure: %+v", s3.Manifest())
	}
	rec := s3.Recovery()
	if rec.CommittedSeq != 1 || rec.CheckpointSeq != 0 || len(rec.Records) != 1 {
		t.Fatalf("recovery after checkpoint failure: %+v", rec)
	}
}

func TestMissingManifestWithExistingWALFailsClosedNoDataLoss(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, walDir, walFile)
	before, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(dir, manifestFile)
	if err := os.Remove(manifestPath); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, id); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open with missing manifest err=%v want ErrCorrupt", err)
	}
	if _, err := os.Stat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("Open recreated manifest despite existing WAL: %v", err)
	}
	after, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(before) != string(after) {
		t.Fatalf("WAL changed on failed Open: before=%d after=%d", len(before), len(after))
	}
	if len(after) == 0 {
		t.Fatal("committed WAL data was lost")
	}
	// A fresh empty directory still has the normal create path.
	empty := t.TempDir()
	fresh := mustOpen(t, empty, id)
	if _, err := fresh.Commit([]Record{record(0, "fresh")}); err != nil {
		t.Fatal(err)
	}
	_ = fresh.Close()
}

func TestMissingManifestWithCheckpointOnlyFailsClosed(t *testing.T) {
	dir := t.TempDir()
	id := testID(1)
	s := mustOpen(t, dir, id)
	if _, err := s.Commit([]Record{record(0, "committed")}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Checkpoint([]byte("snapshot")); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(dir, manifestFile)
	if err := os.Remove(manifestPath); err != nil {
		t.Fatal(err)
	}
	// Even with an empty WAL, a checkpoint without a manifest is not a fresh store.
	if err := os.Truncate(filepath.Join(dir, walDir, walFile), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, id); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("missing manifest + checkpoint err=%v want ErrCorrupt", err)
	}
	if _, err := os.Stat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("manifest created despite checkpoint: %v", err)
	}
}
