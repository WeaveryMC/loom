package worldstore

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"sync"
	"testing"

	bolt "go.etcd.io/bbolt"

	"github.com/WeaveryMC/loom/internal/region"
)

func worldDataTestWrite(world, name, writer string, epoch, previous uint64, operation byte, payload string) WorldDataWrite {
	return WorldDataWrite{
		World: world, Name: name, Writer: writer, Epoch: epoch,
		OperationID: [16]byte{operation}, PreviousSequence: previous, Payload: []byte(payload),
	}
}

func TestWorldDataCommitReadHeadAndEmptyWorld(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	permit := func() error { return nil }
	world := "minecraft:overworld"
	first := worldDataTestWrite(world, "level.dat", "node-a", 1, 0, 1, "level-v1")
	r1, err := store.AppendWorldData(ctx, first, permit)
	if err != nil {
		t.Fatal(err)
	}
	if r1.Sequence != 1 || r1.Version != 1 || r1.Epoch != 1 || r1.Checksum != sha256.Sum256(first.Payload) {
		t.Fatalf("unexpected first receipt: %+v", r1)
	}
	second := worldDataTestWrite(world, "data/chunks.dat", "node-a", 1, 0, 2, "chunks-v1")
	r2, err := store.AppendWorldData(ctx, second, permit)
	if err != nil || r2.Sequence != 1 || r2.Version != 2 {
		t.Fatalf("second receipt: %+v, %v", r2, err)
	}
	third := worldDataTestWrite(world, "level.dat", "node-a", 2, 1, 3, "level-v2")
	r3, err := store.AppendWorldData(ctx, third, permit)
	if err != nil || r3.Sequence != 2 || r3.Version != 3 {
		t.Fatalf("third receipt: %+v, %v", r3, err)
	}
	read, err := store.ReadWorldData(ctx, world, "level.dat", permit)
	if err != nil || read.Receipt != r3 || !bytes.Equal(read.Write.Payload, third.Payload) {
		t.Fatalf("latest level data: %+v, %v", read, err)
	}
	read.Write.Payload[0] = 'X'
	again, err := store.ReadWorldData(ctx, world, "level.dat", permit)
	if err != nil || !bytes.Equal(again.Write.Payload, third.Payload) {
		t.Fatal("read response mutated stored metadata")
	}
	head, err := store.ReadWorldHead(ctx, world, permit)
	if err != nil {
		t.Fatal(err)
	}
	if head.World != world || head.Version != 3 || head.WrittenEpoch != 2 || head.Writer != "node-a" {
		t.Fatalf("unexpected world head: %+v", head)
	}
	if len(head.Entries) != 2 {
		t.Fatalf("unexpected world head entries: %+v", head.Entries)
	}
	if head.Entries[0].Name != "data/chunks.dat" || head.Entries[0].Sequence != 1 || head.Entries[0].Version != 2 ||
		head.Entries[1].Name != "level.dat" || head.Entries[1].Sequence != 2 || head.Entries[1].Version != 3 {
		t.Fatalf("unexpected sorted world heads: %+v", head.Entries)
	}
	if head.Entries[1].Checksum != sha256.Sum256(third.Payload) {
		t.Fatal("world head checksum does not describe the payload")
	}
	empty, err := store.ReadWorldHead(ctx, "minecraft:the_end", permit)
	if err != nil || empty.World != "minecraft:the_end" || empty.Version != 0 || empty.WrittenEpoch != 0 || empty.Writer != "" || len(empty.Entries) != 0 {
		t.Fatalf("unexpected empty world head: %+v, %v", empty, err)
	}
	if _, err := store.ReadWorldData(ctx, world, "data/raids.dat", permit); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing world data was not ErrNotFound: %v", err)
	}
}

func TestWorldDataRetriesCASFenceAndLimits(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	permit := func() error { return nil }
	world := "minecraft:overworld"
	first := worldDataTestWrite(world, "level.dat", "node-a", 1, 0, 1, "level-v1")
	receipt, err := store.AppendWorldData(ctx, first, permit)
	if err != nil {
		t.Fatal(err)
	}
	if replay, err := store.AppendWorldData(ctx, first, permit); err != nil || replay != receipt {
		t.Fatalf("exact retry changed receipt: %+v vs %+v, %v", replay, receipt, err)
	}
	changed := first
	changed.Payload = []byte("changed bytes")
	if _, err := store.AppendWorldData(ctx, changed, permit); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("changed retry was not a conflict: %v", err)
	}
	differentName := first
	differentName.Name = "data/other.dat"
	if _, err := store.AppendWorldData(ctx, differentName, permit); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("operation ID reused for another name was not a conflict: %v", err)
	}
	wrongPrevious := worldDataTestWrite(world, "level.dat", "node-a", 1, 9, 2, "wrong precedent")
	if _, err := store.AppendWorldData(ctx, wrongPrevious, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("wrong previous sequence was not ErrVersionConflict: %v", err)
	}
	if _, err := store.AppendWorldData(ctx, worldDataTestWrite(world, "level.dat", "node-b", 1, 1, 3, "stale owner"), permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("same-epoch different writer was not fenced: %v", err)
	}
	if _, err := store.AppendWorldData(ctx, worldDataTestWrite(world, "level.dat", "node-a", 1, 0, 4, "stale epoch"), permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("epoch regression was not fenced: %v", err)
	}
	next := worldDataTestWrite(world, "level.dat", "node-b", 2, 1, 5, "new owner")
	r2, err := store.AppendWorldData(ctx, next, permit)
	if err != nil || r2.Sequence != 2 || r2.Version != 2 {
		t.Fatalf("new epoch did not append: %+v, %v", r2, err)
	}
	if _, err := store.AppendWorldData(ctx, worldDataTestWrite(world, "data/new.dat", "node-a", 1, 0, 6, "old owner new name"), permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("world-wide fence did not reject an old owner on a new name: %v", err)
	}
	for _, write := range []WorldDataWrite{
		{World: world, Name: "level.dat", Writer: "node-a", Epoch: 3, OperationID: [16]byte{7}, PreviousSequence: 0, Payload: nil},
		{World: world, Name: "level.dat", Writer: "node-a", Epoch: 3, OperationID: [16]byte{7}, PreviousSequence: 0, Payload: make([]byte, MaxWorldDataBytes+1)},
		{World: world, Name: "../level.dat", Writer: "node-a", Epoch: 3, OperationID: [16]byte{7}, PreviousSequence: 0, Payload: []byte("x")},
		{World: world, Name: "data//chunks.dat", Writer: "node-a", Epoch: 3, OperationID: [16]byte{7}, PreviousSequence: 0, Payload: []byte("x")},
		{World: "bad world", Name: "level.dat", Writer: "node-a", Epoch: 3, OperationID: [16]byte{7}, PreviousSequence: 0, Payload: []byte("x")},
		{World: world, Name: "level.dat", Writer: "node-a", Epoch: 3, OperationID: [16]byte{}, PreviousSequence: 0, Payload: []byte("x")},
	} {
		if _, err := store.AppendWorldData(ctx, write, permit); !errors.Is(err, ErrInvalid) {
			t.Fatalf("invalid world data was accepted or misclassified: %+v, %v", write, err)
		}
	}
	if head, err := store.ReadWorldHead(ctx, world, permit); err != nil || head.Version != 2 || head.WrittenEpoch != 2 || head.Writer != "node-b" {
		t.Fatalf("rejections mutated world head: %+v, %v", head, err)
	}
}

func TestWorldDataConcurrentCommitsAndIdempotentRetries(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	permit := func() error { return nil }
	world := "minecraft:overworld"
	const count = 12
	var wg sync.WaitGroup
	receipts := make([]WorldDataReceipt, count)
	errorsByIndex := make([]error, count)
	for index := 0; index < count; index++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			name := "data/concurrent-" + string(rune('a'+index)) + ".dat"
			write := worldDataTestWrite(world, name, "node-a", 1, 0, byte(index+1), "payload-"+name)
			receipt, err := store.AppendWorldData(ctx, write, permit)
			receipts[index], errorsByIndex[index] = receipt, err
			if err == nil {
				retry, retryErr := store.AppendWorldData(ctx, write, permit)
				if retryErr != nil || retry != receipt {
					t.Errorf("concurrent retry %d: %+v vs %+v, %v", index, retry, receipt, retryErr)
				}
			}
		}(index)
	}
	wg.Wait()
	versions := make(map[uint64]struct{}, count)
	for index, receipt := range receipts {
		if errorsByIndex[index] != nil {
			t.Fatalf("concurrent commit %d: %v", index, errorsByIndex[index])
		}
		if receipt.Sequence != 1 || receipt.Version == 0 {
			t.Fatalf("unexpected concurrent receipt %d: %+v", index, receipt)
		}
		if _, duplicate := versions[receipt.Version]; duplicate {
			t.Fatalf("duplicate world version %d", receipt.Version)
		}
		versions[receipt.Version] = struct{}{}
	}
	if len(versions) != count {
		t.Fatalf("unique versions = %d, want %d", len(versions), count)
	}
	head, err := store.ReadWorldHead(ctx, world, permit)
	if err != nil || len(head.Entries) != count || head.Version != count {
		t.Fatalf("concurrent head: %+v, %v", head, err)
	}
}

func TestWorldDataPersistsAcrossRestartAndAuthorization(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	instance := store.ID()
	permit := func() error { return nil }
	world := "minecraft:the_nether"
	first := worldDataTestWrite(world, "level.dat", "node-a", 1, 0, 1, "nether-level")
	firstReceipt, err := store.AppendWorldData(ctx, first, permit)
	if err != nil {
		t.Fatal(err)
	}
	denied := errors.New("world-data lease expired")
	if _, err := store.AppendWorldData(ctx, worldDataTestWrite(world, "data/raids.dat", "node-a", 1, 0, 2, "denied"), func() error { return denied }); !errors.Is(err, denied) {
		t.Fatalf("append bypassed authorization: %v", err)
	}
	if _, err := store.ReadWorldData(ctx, world, "level.dat", func() error { return denied }); !errors.Is(err, denied) {
		t.Fatalf("read bypassed authorization: %v", err)
	}
	if _, err := store.ReadWorldHead(ctx, world, func() error { return denied }); !errors.Is(err, denied) {
		t.Fatalf("head read bypassed authorization: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenExisting(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if store.ID() != instance {
		t.Fatal("worldstore identity changed on restart")
	}
	if replay, err := store.AppendWorldData(ctx, first, permit); err != nil || replay != firstReceipt {
		t.Fatalf("retry after restart: %+v vs %+v, %v", replay, firstReceipt, err)
	}
	second := worldDataTestWrite(world, "level.dat", "node-a", 2, 1, 3, "nether-level-2")
	secondReceipt, err := store.AppendWorldData(ctx, second, permit)
	if err != nil || secondReceipt.Sequence != 2 || secondReceipt.Version != 2 {
		t.Fatalf("append after restart: %+v, %v", secondReceipt, err)
	}
	head, err := store.ReadWorldHead(ctx, world, permit)
	if err != nil || head.Version != 2 || len(head.Entries) != 1 || head.Entries[0].Sequence != 2 {
		t.Fatalf("head after restart: %+v, %v", head, err)
	}
}

func TestWorldDataCorruptionIsRefused(t *testing.T) {
	ctx := t.Context()
	cases := []struct {
		name   string
		mutate func(tx *bolt.Tx) error
	}{
		{"entry-truncated", func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte(bucketWorldDataEntries))
			key, raw := bucket.Cursor().First()
			return bucket.Put(key, raw[:len(raw)-1])
		}},
		{"entry-removed", func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte(bucketWorldDataEntries))
			key, _ := bucket.Cursor().First()
			return bucket.Delete(key)
		}},
		{"head-truncated", func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte(bucketWorldDataHeads))
			key, raw := bucket.Cursor().First()
			return bucket.Put(key, raw[:len(raw)-1])
		}},
		{"operation-truncated", func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte(bucketWorldDataOperations))
			key, raw := bucket.Cursor().First()
			return bucket.Put(key, raw[:len(raw)-1])
		}},
		{"world-truncated", func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte(bucketWorldDataWorlds))
			key, raw := bucket.Cursor().First()
			return bucket.Put(key, raw[:len(raw)-1])
		}},
		{"head-removed", func(tx *bolt.Tx) error {
			bucket := tx.Bucket([]byte(bucketWorldDataHeads))
			key, _ := bucket.Cursor().First()
			return bucket.Delete(key)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			store := openJournal(t, path)
			if _, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 1, "payload"), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
			if err != nil {
				t.Fatal(err)
			}
			mutationErr := db.Update(tc.mutate)
			if err := errors.Join(mutationErr, db.Close()); err != nil {
				t.Fatal(err)
			}
			opened, err := OpenExisting(path)
			if !errors.Is(err, ErrCorrupt) {
				if opened != nil {
					_ = opened.Close()
				}
				t.Fatalf("damaged world-data journal was not refused: %v", err)
			}
		})
	}
}

func TestLegacyJournalUpgradesForWorldData(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	permit := func() error { return nil }
	chunk := Chunk{Region: regionForWorldDataTest(), X: 0, Z: 0}
	chunkReceipt, err := store.Append(ctx, Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("legacy chunk")}, permit)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	removeErr := db.Update(func(tx *bolt.Tx) error {
		for _, name := range worldDataBuckets {
			if err := tx.DeleteBucket([]byte(name)); err != nil {
				return err
			}
		}
		return nil
	})
	if err := errors.Join(removeErr, db.Close()); err != nil {
		t.Fatal(err)
	}
	store, err = OpenExisting(path)
	if err != nil {
		t.Fatalf("legacy journal did not upgrade: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if entry, err := store.Latest(ctx, chunk, permit); err != nil || entry.Receipt != chunkReceipt {
		t.Fatalf("legacy chunk was not preserved: %+v, %v", entry, err)
	}
	receipt, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 2, "metadata"), permit)
	if err != nil || receipt.Sequence != 1 || receipt.Version != 1 {
		t.Fatalf("world data after upgrade: %+v, %v", receipt, err)
	}
}

func TestPartialWorldDataBucketsAreRefused(t *testing.T) {
	path := t.TempDir()
	store := openJournal(t, path)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	removeErr := db.Update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket([]byte(bucketWorldDataHeads))
	})
	if err := errors.Join(removeErr, db.Close()); err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatalf("partial world-data buckets were not refused: %v", err)
	}
}

func TestWorldDataContractConstantsAndIdentity(t *testing.T) {
	if MaxWorldDataBytes != 16<<20 {
		t.Fatalf("unexpected world-data limit: %d", MaxWorldDataBytes)
	}
	for _, testCase := range []struct {
		world, name string
		valid       bool
	}{
		{"minecraft:overworld", "level.dat", true},
		{"minecraft:the_nether", "data/chunks.dat", true},
		{"minecraft:the_end", "data/raids-1.dat", true},
		{"", "level.dat", false},
		{"bad world", "level.dat", false},
		{"minecraft:overworld", "", false},
		{"minecraft:overworld", "/level.dat", false},
		{"minecraft:overworld", "data/", false},
		{"minecraft:overworld", "data/../level.dat", false},
		{"minecraft:overworld", "data\\chunks.dat", false},
	} {
		err := ValidateWorldDataIdentity(testCase.world, testCase.name)
		if (err == nil) != testCase.valid {
			t.Fatalf("ValidateWorldDataIdentity(%q,%q) = %v, valid=%v", testCase.world, testCase.name, err, testCase.valid)
		}
	}
}

func regionForWorldDataTest() region.ID {
	return region.ID{World: "minecraft:overworld", X: 0, Z: 0}
}
