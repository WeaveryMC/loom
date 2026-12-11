package worldstore

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	bolt "go.etcd.io/bbolt"

	"github.com/WeaveryMC/loom/internal/region"
)

func snapshotTestRegion() region.ID {
	return region.ID{World: "minecraft:overworld", X: -1, Z: 2}
}

func snapshotTestWrite(id region.ID, epoch uint64, operation byte, previous uint64, payload string) SnapshotWrite {
	return SnapshotWrite{
		Region:           id,
		Writer:           "node-a",
		Epoch:            epoch,
		OperationID:      [16]byte{operation},
		PreviousSequence: previous,
		ChunkCount:       RegionChunks,
		Payload:          []byte(payload),
	}
}

func TestSnapshotContractConstants(t *testing.T) {
	if SnapshotFormatV1 != "moonrise-region-checkpoint-v1" {
		t.Fatalf("unexpected snapshot format: %q", SnapshotFormatV1)
	}
	if MaxSnapshotBytes != 64<<20 {
		t.Fatalf("unexpected snapshot limit: %d", MaxSnapshotBytes)
	}
	if RegionChunks != 64 {
		t.Fatalf("unexpected full-Region chunk count: %d", RegionChunks)
	}
}

func TestSnapshotCommitsAsOneRegionSequence(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	id := snapshotTestRegion()
	permit := func() error { return nil }

	first := snapshotTestWrite(id, 1, 1, 0, "first full Region")
	firstReceipt, err := store.AppendSnapshot(ctx, first, permit)
	if err != nil {
		t.Fatal(err)
	}
	if firstReceipt.Sequence != 1 {
		t.Fatalf("a full snapshot consumed %d sequences", firstReceipt.Sequence)
	}
	if firstReceipt.Region != id || firstReceipt.Writer != first.Writer || firstReceipt.Epoch != first.Epoch ||
		firstReceipt.OperationID != first.OperationID || firstReceipt.ChunkCount != RegionChunks {
		t.Fatalf("unexpected snapshot receipt: %+v", firstReceipt)
	}
	if firstReceipt.Checksum != sha256.Sum256(first.Payload) {
		t.Fatal("snapshot receipt does not checksum the payload")
	}

	second := first
	second.OperationID = [16]byte{2}
	second.PreviousSequence = firstReceipt.Sequence
	second.Payload = []byte("second full Region")
	secondReceipt, err := store.AppendSnapshot(ctx, second, permit)
	if err != nil || secondReceipt.Sequence != 2 {
		t.Fatalf("the next snapshot did not have sequence 2: %+v, %v", secondReceipt, err)
	}

	latest, err := store.LatestSnapshot(ctx, id, permit)
	if err != nil || latest.Receipt != secondReceipt || !bytes.Equal(latest.Write.Payload, second.Payload) {
		t.Fatalf("latest snapshot mismatch: %+v, %v", latest, err)
	}
	latest.Write.Payload[0] = 'X'
	latest, err = store.LatestSnapshot(ctx, id, permit)
	if err != nil || !bytes.Equal(latest.Write.Payload, second.Payload) {
		t.Fatal("snapshot read response mutated stored data")
	}

	chunk := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	chunkWrite := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{3}, Payload: []byte("chunk")}
	chunkReceipt, err := store.Append(ctx, chunkWrite, permit)
	if err != nil || chunkReceipt.Sequence != 3 {
		t.Fatalf("chunk write did not continue the shared sequence: %+v, %v", chunkReceipt, err)
	}
	third := second
	third.OperationID = [16]byte{4}
	third.PreviousSequence = secondReceipt.Sequence
	third.Payload = []byte("third full Region")
	thirdReceipt, err := store.AppendSnapshot(ctx, third, permit)
	if err != nil || thirdReceipt.Sequence != 4 {
		t.Fatalf("snapshot after a chunk write did not share the sequence: %+v, %v", thirdReceipt, err)
	}
	entry, err := store.Latest(ctx, chunk, permit)
	if err != nil || entry.Receipt != chunkReceipt {
		t.Fatalf("chunk lookup changed after snapshots: %+v, %v", entry, err)
	}
}

func TestSnapshotDeduplicatesAcrossRestart(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	instance := store.ID()
	id := snapshotTestRegion()
	permit := func() error { return nil }

	first := snapshotTestWrite(id, 1, 1, 0, "first")
	firstReceipt, err := store.AppendSnapshot(ctx, first, permit)
	if err != nil {
		t.Fatal(err)
	}
	second := first
	second.OperationID = [16]byte{2}
	second.PreviousSequence = firstReceipt.Sequence
	second.Payload = []byte("second")
	secondReceipt, err := store.AppendSnapshot(ctx, second, permit)
	if err != nil || secondReceipt.Sequence != 2 {
		t.Fatalf("second snapshot: %+v, %v", secondReceipt, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store = openJournal(t, path)
	if store.ID() != instance {
		t.Fatal("journal identity changed on restart")
	}
	if receipt, err := store.AppendSnapshot(ctx, first, permit); err != nil || receipt != firstReceipt {
		t.Fatalf("lost snapshot reply retry: %+v, %v", receipt, err)
	}
	if receipt, err := store.AppendSnapshot(ctx, second, permit); err != nil || receipt != secondReceipt {
		t.Fatalf("latest snapshot retry: %+v, %v", receipt, err)
	}

	conflict := first
	conflict.Payload = []byte("different bytes")
	if _, err := store.AppendSnapshot(ctx, conflict, permit); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("snapshot operation ID reused with different bytes: %v", err)
	}
	conflict = second
	conflict.PreviousSequence = 0
	if _, err := store.AppendSnapshot(ctx, conflict, permit); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("snapshot operation ID reused with different metadata: %v", err)
	}

	denied := errors.New("lease expired at transaction entry")
	if _, err := store.AppendSnapshot(ctx, second, func() error { return denied }); !errors.Is(err, denied) {
		t.Fatalf("snapshot deduplication bypassed the lease check: %v", err)
	}

	latest, err := store.LatestSnapshot(ctx, id, permit)
	if err != nil || latest.Receipt != secondReceipt || !bytes.Equal(latest.Write.Payload, second.Payload) {
		t.Fatalf("restart did not preserve the latest snapshot: %+v, %v", latest, err)
	}
	third := second
	third.OperationID = [16]byte{3}
	third.PreviousSequence = secondReceipt.Sequence
	third.Payload = []byte("third")
	if receipt, err := store.AppendSnapshot(ctx, third, permit); err != nil || receipt.Sequence != 3 {
		t.Fatalf("rejected retries consumed a sequence: %+v, %v", receipt, err)
	}
}

func TestSnapshotRejectsBadPreviousAndEpochRegression(t *testing.T) {
	ctx := t.Context()
	id := snapshotTestRegion()
	path := t.TempDir()
	store := openJournal(t, path)
	permit := func() error { return nil }

	first := snapshotTestWrite(id, 2, 1, 0, "epoch two")
	firstReceipt, err := store.AppendSnapshot(ctx, first, permit)
	if err != nil || firstReceipt.Sequence != 1 {
		t.Fatalf("first snapshot: %+v, %v", firstReceipt, err)
	}

	badPrevious := first
	badPrevious.OperationID = [16]byte{2}
	badPrevious.PreviousSequence = 0
	badPrevious.Payload = []byte("bad predecessor")
	if _, err := store.AppendSnapshot(ctx, badPrevious, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("bad snapshot predecessor was accepted: %v", err)
	}

	epochRegression := badPrevious
	epochRegression.Epoch = 1
	epochRegression.PreviousSequence = firstReceipt.Sequence
	if _, err := store.AppendSnapshot(ctx, epochRegression, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("snapshot epoch regression was accepted: %v", err)
	}

	writerSwitch := epochRegression
	writerSwitch.Epoch = 2
	writerSwitch.Writer = "node-b"
	if _, err := store.AppendSnapshot(ctx, writerSwitch, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("snapshot writer changed at the same epoch: %v", err)
	}

	handoff := writerSwitch
	handoff.Epoch = 3
	handoffReceipt, err := store.AppendSnapshot(ctx, handoff, permit)
	if err != nil || handoffReceipt.Sequence != 2 {
		t.Fatalf("snapshot handoff: %+v, %v", handoffReceipt, err)
	}

	staleWriter := snapshotTestWrite(id, 2, 3, handoffReceipt.Sequence, "stale writer")
	if _, err := store.AppendSnapshot(ctx, staleWriter, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("snapshot epoch regressed after handoff: %v", err)
	}
	next := snapshotTestWrite(id, 3, 3, handoffReceipt.Sequence, "next")
	next.Writer = "node-b"
	if receipt, err := store.AppendSnapshot(ctx, next, permit); err != nil || receipt.Sequence != 3 {
		t.Fatalf("refused retries consumed a sequence: %+v, %v", receipt, err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openJournal(t, path)
	latest, err := store.LatestSnapshot(ctx, id, permit)
	if err != nil || latest.Receipt.Sequence != 3 {
		t.Fatalf("fenced snapshot history did not reopen: %+v, %v", latest, err)
	}
}

func TestChunkAndSnapshotShareRegionFencing(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	id := snapshotTestRegion()
	store := openJournal(t, path)
	permit := func() error { return nil }

	chunk := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	chunkFirst := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("chunk one")}
	chunkReceipt, err := store.Append(ctx, chunkFirst, permit)
	if err != nil || chunkReceipt.Sequence != 1 {
		t.Fatalf("first chunk: %+v, %v", chunkReceipt, err)
	}
	snapshotFirst := snapshotTestWrite(id, 1, 1, 0, "snapshot one")
	snapshotReceipt, err := store.AppendSnapshot(ctx, snapshotFirst, permit)
	if err != nil || snapshotReceipt.Sequence != 2 {
		t.Fatalf("snapshot after chunk: %+v, %v", snapshotReceipt, err)
	}
	chunkSecond := chunkFirst
	chunkSecond.OperationID = [16]byte{2}
	chunkSecond.PreviousSequence = chunkReceipt.Sequence
	chunkSecond.Payload = []byte("chunk two")
	secondChunkReceipt, err := store.Append(ctx, chunkSecond, permit)
	if err != nil || secondChunkReceipt.Sequence != 3 {
		t.Fatalf("chunk previous sequence is not chunk-scoped: %+v, %v", secondChunkReceipt, err)
	}
	if receipt, err := store.Append(ctx, chunkFirst, permit); err != nil || receipt != chunkReceipt {
		t.Fatalf("chunk retry after snapshots: %+v, %v", receipt, err)
	}

	writerSwitch := snapshotFirst
	writerSwitch.OperationID = [16]byte{2}
	writerSwitch.Writer = "node-b"
	writerSwitch.PreviousSequence = snapshotReceipt.Sequence
	writerSwitch.Payload = []byte("snapshot two")
	if _, err := store.AppendSnapshot(ctx, writerSwitch, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("snapshot bypassed chunk epoch fencing: %v", err)
	}
	writerSwitch.Epoch = 2
	secondSnapshotReceipt, err := store.AppendSnapshot(ctx, writerSwitch, permit)
	if err != nil || secondSnapshotReceipt.Sequence != 4 {
		t.Fatalf("snapshot handoff: %+v, %v", secondSnapshotReceipt, err)
	}

	chunkThird := chunkSecond
	chunkThird.OperationID = [16]byte{3}
	chunkThird.PreviousSequence = secondChunkReceipt.Sequence
	chunkThird.Payload = []byte("chunk three")
	chunkThird.Epoch = 2
	if _, err := store.Append(ctx, chunkThird, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("chunk bypassed snapshot writer fencing: %v", err)
	}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openJournal(t, path)
	latestSnapshot, err := store.LatestSnapshot(ctx, id, permit)
	if err != nil || latestSnapshot.Receipt != secondSnapshotReceipt {
		t.Fatalf("restored snapshot: %+v, %v", latestSnapshot, err)
	}
	entry, err := store.Latest(ctx, chunk, permit)
	if err != nil || entry.Receipt != secondChunkReceipt {
		t.Fatalf("restored chunk: %+v, %v", entry, err)
	}
	afterRestart := snapshotTestWrite(id, 2, 3, secondSnapshotReceipt.Sequence, "after restart")
	afterRestart.Writer = "node-b"
	if receipt, err := store.AppendSnapshot(ctx, afterRestart, permit); err != nil || receipt.Sequence != 5 {
		t.Fatalf("snapshot after restart: %+v, %v", receipt, err)
	}
}

func TestSnapshotReopenRejectsCorruption(t *testing.T) {
	for _, testCase := range []struct {
		name    string
		corrupt func(*bolt.Tx, SnapshotWrite) error
	}{
		{"deleted snapshot operation index", func(tx *bolt.Tx, write SnapshotWrite) error {
			return tx.Bucket([]byte(bucketSnapshotOperations)).
				Delete(encodeOperationKey(write.Region, write.Writer, write.OperationID))
		}},
		{"deleted snapshot head index", func(tx *bolt.Tx, write SnapshotWrite) error {
			return tx.Bucket([]byte(bucketSnapshotHeads)).Delete(encodeRegionKey(write.Region))
		}},
		{"corrupt snapshot head index", func(tx *bolt.Tx, write SnapshotWrite) error {
			heads := tx.Bucket([]byte(bucketSnapshotHeads))
			key := encodeRegionKey(write.Region)
			value := bytes.Clone(heads.Get(key))
			value[len(value)-1] ^= 1
			return heads.Put(key, value)
		}},
		{"deleted snapshot entry", func(tx *bolt.Tx, write SnapshotWrite) error {
			return tx.Bucket([]byte(bucketSnapshotEntries)).
				Delete(encodeEntryKey(encodeRegionKey(write.Region), 1))
		}},
		{"deleted Region index", func(tx *bolt.Tx, write SnapshotWrite) error {
			return tx.Bucket([]byte(bucketRegions)).Delete(encodeRegionKey(write.Region))
		}},
		{"changed snapshot payload", func(tx *bolt.Tx, write SnapshotWrite) error {
			entries := tx.Bucket([]byte(bucketSnapshotEntries))
			key := encodeEntryKey(encodeRegionKey(write.Region), 1)
			value := bytes.Clone(entries.Get(key))
			value[snapshotEntryHeaderSize+len(write.Writer)] ^= 1
			return entries.Put(key, value)
		}},
		{"changed snapshot chunk count", func(tx *bolt.Tx, write SnapshotWrite) error {
			entries := tx.Bucket([]byte(bucketSnapshotEntries))
			key := encodeEntryKey(encodeRegionKey(write.Region), 1)
			value := bytes.Clone(entries.Get(key))
			value[snapshotEntryChunkCountOffset] ^= 1
			return entries.Put(key, value)
		}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			path := t.TempDir()
			store := openJournal(t, path)
			write := snapshotTestWrite(snapshotTestRegion(), 1, 1, 0, "valid snapshot")
			_, appendErr := store.AppendSnapshot(t.Context(), write, func() error { return nil })
			if err := errors.Join(appendErr, store.Close()); err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(path, dbFileName)
			db, err := bolt.Open(file, 0o600, nil)
			if err != nil {
				t.Fatal(err)
			}
			mutationErr := db.Update(func(tx *bolt.Tx) error { return testCase.corrupt(tx, write) })
			if err := errors.Join(mutationErr, db.Close()); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
				if opened != nil {
					_ = opened.Close()
				}
				t.Fatalf("damaged snapshot journal was not refused: %v", err)
			}
			after, err := os.ReadFile(file)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("failed startup modified the damaged journal")
			}
		})
	}
}

func TestLegacyChunkJournalUpgradesForSnapshots(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	id := snapshotTestRegion()
	permit := func() error { return nil }
	store := openJournal(t, path)
	chunk := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	chunkWrite := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("legacy chunk")}
	chunkReceipt, err := store.Append(ctx, chunkWrite, permit)
	if err != nil || chunkReceipt.Sequence != 1 {
		t.Fatalf("legacy chunk: %+v, %v", chunkReceipt, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := bolt.Open(filepath.Join(path, dbFileName), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	downgradeErr := db.Update(func(tx *bolt.Tx) error {
		for _, name := range snapshotBuckets {
			if err := tx.DeleteBucket([]byte(name)); err != nil {
				return err
			}
		}
		return nil
	})
	if err := errors.Join(downgradeErr, db.Close()); err != nil {
		t.Fatal(err)
	}

	store, err = OpenExisting(path)
	if err != nil {
		t.Fatalf("legacy journal did not upgrade: %v", err)
	}
	if entry, err := store.Latest(ctx, chunk, permit); err != nil || entry.Receipt != chunkReceipt {
		t.Fatalf("legacy chunk was not preserved: %+v, %v", entry, err)
	}
	snapshot := snapshotTestWrite(id, 1, 1, 0, "snapshot after upgrade")
	snapshotReceipt, err := store.AppendSnapshot(ctx, snapshot, permit)
	if err != nil || snapshotReceipt.Sequence != 2 {
		t.Fatalf("snapshot after upgrade: %+v, %v", snapshotReceipt, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = OpenExisting(path)
	if err != nil {
		t.Fatal(err)
	}
	if latest, err := store.LatestSnapshot(ctx, id, permit); err != nil || latest.Receipt != snapshotReceipt {
		t.Fatalf("upgraded snapshot did not reopen: %+v, %v", latest, err)
	}
}

func TestSnapshotPrimaryLock(t *testing.T) {
	path := t.TempDir()
	store := openJournal(t, path)
	write := snapshotTestWrite(snapshotTestRegion(), 1, 1, 0, "primary")
	if _, err := store.AppendSnapshot(t.Context(), write, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	if reopened, err := Open(path); !errors.Is(err, bolt.ErrTimeout) {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("second snapshot primary unexpectedly opened: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_ = openJournal(t, path)
}

func TestSnapshotValidation(t *testing.T) {
	id := snapshotTestRegion()
	valid := snapshotTestWrite(id, 1, 1, 0, "payload")
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid snapshot was refused: %v", err)
	}
	for _, testCase := range []struct {
		name   string
		mutate func(*SnapshotWrite)
	}{
		{"zero chunk count", func(write *SnapshotWrite) { write.ChunkCount = 0 }},
		{"short chunk count", func(write *SnapshotWrite) { write.ChunkCount = RegionChunks - 1 }},
		{"long chunk count", func(write *SnapshotWrite) { write.ChunkCount = RegionChunks + 1 }},
		{"empty payload", func(write *SnapshotWrite) { write.Payload = nil }},
		{"empty writer", func(write *SnapshotWrite) { write.Writer = "" }},
		{"long writer", func(write *SnapshotWrite) { write.Writer = string(bytes.Repeat([]byte("w"), maxWriterBytes+1)) }},
		{"zero epoch", func(write *SnapshotWrite) { write.Epoch = 0 }},
		{"zero operation ID", func(write *SnapshotWrite) { write.OperationID = [16]byte{} }},
		{"large previous", func(write *SnapshotWrite) { write.PreviousSequence = math.MaxInt64 + 1 }},
		{"unsafe world", func(write *SnapshotWrite) { write.Region.World = "../overworld" }},
		{"empty world", func(write *SnapshotWrite) { write.Region.World = "" }},
		{"long world", func(write *SnapshotWrite) { write.Region.World = string(bytes.Repeat([]byte("w"), maxWorldBytes+1)) }},
		{"large Region coordinate", func(write *SnapshotWrite) { write.Region.X = int(int64(math.MaxInt32) + 1) }},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			write := valid
			testCase.mutate(&write)
			if err := write.Validate(); !errors.Is(err, ErrInvalid) {
				t.Fatalf("invalid snapshot was accepted: %v", err)
			}
		})
	}

	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	permit := func() error { return nil }
	if _, err := store.LatestSnapshot(ctx, id, permit); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty snapshot journal did not report not found: %v", err)
	}
	if _, err := store.AppendSnapshot(ctx, valid, nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil authorize callback was accepted: %v", err)
	}
	if _, err := store.AppendSnapshot(nil, valid, permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("nil context was accepted: %v", err)
	}
	if _, err := store.LatestSnapshot(ctx, region.ID{World: "../bad"}, permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid snapshot Region was accepted: %v", err)
	}
}

func TestConcurrentSnapshotRetriesHaveOneSequence(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	id := snapshotTestRegion()
	write := snapshotTestWrite(id, 1, 1, 0, "one actual snapshot")
	permit := func() error { return nil }
	var workers sync.WaitGroup
	for i := 0; i < 16; i++ {
		workers.Go(func() {
			if receipt, err := store.AppendSnapshot(ctx, write, permit); err != nil || receipt.Sequence != 1 {
				t.Errorf("snapshot retry consumed another sequence: %+v, %v", receipt, err)
			}
		})
	}
	workers.Wait()
	write.OperationID = [16]byte{2}
	write.PreviousSequence = 1
	write.Payload = []byte("next snapshot")
	if receipt, err := store.AppendSnapshot(ctx, write, permit); err != nil || receipt.Sequence != 2 {
		t.Fatalf("the next snapshot did not have sequence 2: %+v, %v", receipt, err)
	}
}
