package worldstore

import (
	"bytes"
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
