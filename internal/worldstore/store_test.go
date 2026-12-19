package worldstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/WeaveryMC/loom/internal/region"
	bolt "go.etcd.io/bbolt"
)

func TestJournalDeduplicatesAcrossRestart(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	instance := store.ID()
	chunk := Chunk{Region: region.ID{World: "minecraft:overworld", X: -1}, X: -1}
	first := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("first")}
	permit := func() error { return nil }
	firstReceipt, err := store.Append(ctx, first, permit)
	if err != nil || firstReceipt.Sequence != 1 {
		t.Fatalf("first version: %+v, %v", firstReceipt, err)
	}
	neighbor := first
	neighbor.Chunk.X--
	neighbor.OperationID = [16]byte{2}
	neighborReceipt, err := store.Append(ctx, neighbor, permit)
	if err != nil || neighborReceipt.Sequence != 2 {
		t.Fatalf("independent chunk predecessor: %+v, %v", neighborReceipt, err)
	}
	last := first
	last.OperationID = [16]byte{3}
	last.PreviousSequence = firstReceipt.Sequence
	last.Payload = []byte("latest")
	lastReceipt, err := store.Append(ctx, last, permit)
	if err != nil || lastReceipt.Sequence != 3 {
		t.Fatalf("update has the next Region sequence: %+v, %v", lastReceipt, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store = openJournal(t, path)
	if store.ID() != instance {
		t.Fatal("journal identity changed on restart")
	}
	if receipt, err := store.Append(ctx, first, permit); err != nil || receipt != firstReceipt {
		t.Fatalf("lost reply retry: %+v, %v", receipt, err)
	}
	conflict := first
	conflict.Payload = []byte("different bytes")
	if _, err := store.Append(ctx, conflict, permit); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("operation ID reused with different contents: %v", err)
	}
	conflict.OperationID = [16]byte{4}
	if _, err := store.Append(ctx, conflict, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("out-of-order request was not refused: %v", err)
	}
	denied := errors.New("lease expired at transaction entry")
	if _, err := store.Append(ctx, last, func() error { return denied }); !errors.Is(err, denied) {
		t.Fatalf("deduplication bypassed the lease check: %v", err)
	}
	entry, err := store.Latest(ctx, chunk, permit)
	if err != nil || entry.Receipt != lastReceipt || !bytes.Equal(entry.Write.Payload, last.Payload) {
		t.Fatalf("restart did not return the last accepted chunk: %+v, %v", entry, err)
	}
	entry.Write.Payload[0] = 'X'
	entry, err = store.Latest(ctx, chunk, permit)
	if err != nil || !bytes.Equal(entry.Write.Payload, last.Payload) {
		t.Fatal("read response mutated stored data")
	}
}

func TestConcurrentRetriesHaveOneSequence(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	write := Write{Chunk: Chunk{Region: region.ID{World: "minecraft:overworld"}}, Writer: "node-a", Epoch: 1,
		OperationID: [16]byte{1}, Payload: []byte("one actual update")}
	permit := func() error { return nil }
	var workers sync.WaitGroup
	for i := 0; i < 16; i++ {
		workers.Go(func() {
			if receipt, err := store.Append(ctx, write, permit); err != nil || receipt.Sequence != 1 {
				t.Errorf("retry consumed another sequence: %+v, %v", receipt, err)
			}
		})
	}
	workers.Wait()
	write.OperationID = [16]byte{2}
	write.PreviousSequence = 1
	if receipt, err := store.Append(ctx, write, permit); err != nil || receipt.Sequence != 2 {
		t.Fatalf("the next real write did not have sequence 2: %+v, %v", receipt, err)
	}
}

func TestOpenRejectsCorruptHistoryWithoutRewritingIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt func(*bolt.Tx, Write) error
	}{
		{"deleted operation index", func(tx *bolt.Tx, write Write) error {
			return tx.Bucket([]byte(bucketOperations)).Delete(encodeOperationKey(write.Chunk.Region, write.Writer, write.OperationID))
		}},
		{"changed payload bytes", func(tx *bolt.Tx, write Write) error {
			entries := tx.Bucket([]byte(bucketEntries))
			key := encodeEntryKey(encodeRegionKey(write.Chunk.Region), 1)
			value := bytes.Clone(entries.Get(key))
			value[entryHeaderSize+len(write.Writer)] ^= 1
			return entries.Put(key, value)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			store := openJournal(t, path)
			write := Write{Chunk: Chunk{Region: region.ID{World: "minecraft:overworld"}}, Writer: "node-a", Epoch: 1,
				OperationID: [16]byte{1}, Payload: []byte("valid payload")}
			_, appendErr := store.Append(t.Context(), write, func() error { return nil })
			if err := errors.Join(appendErr, store.Close()); err != nil {
				t.Fatal(err)
			}
			file := filepath.Join(path, dbFileName)
			db, err := bolt.Open(file, 0o600, nil)
			if err != nil {
				t.Fatal(err)
			}
			mutationErr := db.Update(func(tx *bolt.Tx) error { return tc.corrupt(tx, write) })
			if err := errors.Join(mutationErr, db.Close()); err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if opened, err := Open(path); !errors.Is(err, ErrCorrupt) {
				if opened != nil {
					_ = opened.Close()
				}
				t.Fatalf("damaged journal was not refused: %v", err)
			}
			after, err := os.ReadFile(file)
			if err != nil || !bytes.Equal(before, after) {
				t.Fatal("failed startup modified the damaged journal")
			}
		})
	}
}

func TestJournalFencesWriterAcrossEpochs(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	chunk := Chunk{Region: region.ID{World: "minecraft:overworld"}}
	permit := func() error { return nil }
	original := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("old")}
	if _, err := store.Append(ctx, original, permit); err != nil {
		t.Fatal(err)
	}
	next := Write{Chunk: chunk, Writer: "node-b", Epoch: 1, OperationID: [16]byte{1}, PreviousSequence: 1, Payload: []byte("new")}
	if _, err := store.Append(ctx, next, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("a second writer used the same epoch: %v", err)
	}
	next.Epoch = 2
	if receipt, err := store.Append(ctx, next, permit); err != nil || receipt.Sequence != 2 {
		t.Fatalf("handoff did not advance sequence: %+v, %v", receipt, err)
	}
	original.PreviousSequence = 2
	original.OperationID = [16]byte{2}
	if _, err := store.Append(ctx, original, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("journal allowed an epoch regression: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openJournal(t, path)
	entry, err := store.Latest(ctx, chunk, permit)
	if err != nil || entry.Write.Writer != "node-b" || entry.Write.Epoch != 2 || entry.Receipt.Sequence != 2 {
		t.Fatalf("unexpected restored owner version: %+v, %v", entry, err)
	}
}

func TestReopeningAMissingJournalDoesNotCreateOne(t *testing.T) {
	path := t.TempDir()
	if store, err := OpenExisting(path); !errors.Is(err, os.ErrNotExist) {
		if store != nil {
			_ = store.Close()
		}
		t.Fatalf("paired journal was not missing: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(path, dbFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused reopen created a database: %v", err)
	}
}

func TestExclusiveJournalPrimary(t *testing.T) {
	path := t.TempDir()
	store := openJournal(t, path)
	if reopened, err := Open(path); !errors.Is(err, bolt.ErrTimeout) {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("second primary unexpectedly opened: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	_ = openJournal(t, path)
}

func openJournal(t *testing.T, path string) *Store {
	t.Helper()
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestChunkTypesHaveIndependentChunkHeads(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	id := region.ID{World: "minecraft:overworld", X: 2, Z: -1}
	base := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	permit := func() error { return nil }
	receipts := make(map[ChunkType]uint64)
	for i, kind := range []ChunkType{ChunkData, EntityData, POIData} {
		chunk := base
		chunk.Type = kind
		write := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{byte(i + 1)}, Payload: []byte(kind.String())}
		receipt, err := store.Append(ctx, write, permit)
		if err != nil || receipt.Sequence != uint64(i+1) {
			t.Fatalf("first %s version: %+v, %v", kind, receipt, err)
		}
		receipts[kind] = receipt.Sequence
	}
	entity := base
	entity.Type = EntityData
	entityWrite := Write{Chunk: entity, Writer: "node-a", Epoch: 1, OperationID: [16]byte{9},
		PreviousSequence: receipts[EntityData], Payload: []byte("entity second")}
	entityReceipt, err := store.Append(ctx, entityWrite, permit)
	if err != nil || entityReceipt.Sequence != 4 {
		t.Fatalf("second entity version: %+v, %v", entityReceipt, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openJournal(t, path)
	for _, kind := range []ChunkType{ChunkData, EntityData, POIData} {
		chunk := base
		chunk.Type = kind
		entry, err := store.Latest(ctx, chunk, permit)
		if err != nil {
			t.Fatalf("latest %s after restart: %v", kind, err)
		}
		if entry.Write.Chunk.Type != kind || !bytes.Equal(entry.Write.Payload, []byte(kind.String())) && kind != EntityData {
			t.Fatalf("latest %s = %+v", kind, entry)
		}
		if kind == EntityData && (entry.Receipt.Sequence != 4 || !bytes.Equal(entry.Write.Payload, []byte("entity second"))) {
			t.Fatalf("latest entity after restart = %+v", entry)
		}
	}
	invalid := base
	invalid.Type = ChunkType(99)
	if _, err := store.Append(ctx, Write{Chunk: invalid, Writer: "node-a", Epoch: 1, OperationID: [16]byte{10}, Payload: []byte("bad")}, permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unsupported chunk type was accepted: %v", err)
	}
	nonCanonical := append(encodeChunkKey(base), byte(ChunkData))
	if _, err := decodeChunkKey(nonCanonical); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("non-canonical CHUNK_DATA key was accepted: %v", err)
	}
}

func TestLegacyV1EntryDecodesAsChunkData(t *testing.T) {
	instance := [16]byte{1, 2, 3}
	id := region.ID{World: "minecraft:overworld", X: -1, Z: -1}
	chunk := Chunk{Region: id, X: -8, Z: -8}
	write := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{7}, Payload: []byte("legacy")}
	body := []byte{entryFormatV1, byte(len(write.Writer))}
	body = binary.BigEndian.AppendUint32(body, uint32(chunk.X))
	body = binary.BigEndian.AppendUint32(body, uint32(chunk.Z))
	body = binary.BigEndian.AppendUint64(body, write.Epoch)
	body = binary.BigEndian.AppendUint64(body, write.PreviousSequence)
	body = append(body, write.OperationID[:]...)
	body = append(body, write.Writer...)
	body = append(body, write.Payload...)
	raw := withDigest(instance, entryDomain, encodeEntryKey(encodeRegionKey(id), 1), body)
	entry, err := decodeEntry(instance, id, 1, raw, &chunk)
	if err != nil || !sameWrite(entry.Write, write) || entry.Receipt.Sequence != 1 {
		t.Fatalf("legacy v1 entry did not decode as CHUNK_DATA: %+v, %v", entry, err)
	}
	other := chunk
	other.Type = EntityData
	if _, err := decodeEntry(instance, id, 1, raw, &other); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("legacy entry was accepted as a different chunk type: %v", err)
	}
}

func TestRegionHeadAndChunkHeadAPIs(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	id := snapshotTestRegion()
	permit := func() error { return nil }
	head, err := store.ReadRegionHead(ctx, id, permit)
	if err != nil || head.Sequence != 0 || head.SnapshotSequence != 0 {
		t.Fatalf("empty Region head: %+v, %v", head, err)
	}
	emptyHead, chunks, err := store.ListRegionChunkHeads(ctx, id, permit)
	if err != nil || len(chunks) != 0 || emptyHead.Sequence != 0 {
		t.Fatalf("empty chunk head list: %+v %+v, %v", emptyHead, chunks, err)
	}
	base := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	for i, kind := range []ChunkType{ChunkData, EntityData, POIData} {
		chunk := base
		chunk.Type = kind
		write := Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{byte(i + 1)}, Payload: []byte(kind.String())}
		if _, err := store.Append(ctx, write, permit); err != nil {
			t.Fatalf("append %s: %v", kind, err)
		}
	}
	entity := base
	entity.Type = EntityData
	if _, err := store.Append(ctx, Write{Chunk: entity, Writer: "node-a", Epoch: 1, OperationID: [16]byte{9},
		PreviousSequence: 2, Payload: []byte("entity second")}, permit); err != nil {
		t.Fatalf("append second entity: %v", err)
	}
	snapshot := snapshotTestWrite(id, 1, 10, 0, "snapshot")
	if _, err := store.AppendSnapshot(ctx, snapshot, permit); err != nil {
		t.Fatalf("append snapshot: %v", err)
	}
	head, err = store.ReadRegionHead(ctx, id, permit)
	if err != nil || head.Sequence != 5 || head.SnapshotSequence != 5 || head.WrittenEpoch != 1 || head.Writer != "node-a" {
		t.Fatalf("Region head after snapshot: %+v, %v", head, err)
	}
	listedHead, listed, err := store.ListRegionChunkHeads(ctx, id, permit)
	if err != nil || listedHead.Sequence != 5 || listedHead.SnapshotSequence != 5 || len(listed) != 3 {
		t.Fatalf("chunk heads after snapshot: %+v %+v, %v", listedHead, listed, err)
	}
	byType := make(map[ChunkType]ChunkHead)
	for _, chunk := range listed {
		byType[chunk.Chunk.Type] = chunk
	}
	if byType[ChunkData].Sequence != 1 || byType[EntityData].Sequence != 4 || byType[POIData].Sequence != 3 {
		t.Fatalf("chunk head sequences: %+v", byType)
	}
}
