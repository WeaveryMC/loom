package worldstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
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
		return downgradeToV1PreMarker(tx)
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
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	// A true pre-marker legacy journal was upgraded to the feature marker; once
	// upgraded, deleting all buckets again must fail closed instead of repeating
	// the legacy initialization.
	db, err = bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	removeErr = db.Update(func(tx *bolt.Tx) error {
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
	if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatalf("upgraded journal accepted a wiped world-data bucket set: %v", err)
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

func deleteWorldDataMeta(tx *bolt.Tx) error {
	meta := tx.Bucket([]byte(bucketMeta))
	if meta == nil {
		return corruptf("meta bucket is missing")
	}
	if err := meta.Delete([]byte(metaWorldDataFeatureKey)); err != nil {
		return err
	}
	prefix := []byte(metaWorldDataManifestPrefix)
	var keys [][]byte
	cursor := meta.Cursor()
	for key, _ := cursor.Seek(prefix); key != nil && bytes.HasPrefix(key, prefix); key, _ = cursor.Next() {
		keys = append(keys, bytes.Clone(key))
	}
	for _, key := range keys {
		if err := meta.Delete(key); err != nil {
			return err
		}
	}
	return nil
}

func deleteWorldDataBuckets(tx *bolt.Tx) error {
	for _, name := range worldDataBuckets {
		if err := tx.DeleteBucket([]byte(name)); err != nil {
			return err
		}
	}
	return nil
}

func countWorldDataRecords(db *bolt.DB, bucket string) (int, error) {
	count := 0
	err := db.View(func(tx *bolt.Tx) error {
		var err error
		count, err = countBucketRecords(tx.Bucket([]byte(bucket)))
		return err
	})
	return count, err
}

func TestWorldDataFeatureMarkerRejectsWipedBuckets(t *testing.T) {
	ctx := t.Context()
	cases := []struct {
		name   string
		mutate func(tx *bolt.Tx) error
	}{
		{"fresh-store-buckets-deleted", func(tx *bolt.Tx) error { return deleteWorldDataBuckets(tx) }},
		{"used-store-buckets-deleted", func(tx *bolt.Tx) error { return deleteWorldDataBuckets(tx) }},
		{"used-store-buckets-and-feature-deleted", func(tx *bolt.Tx) error {
			if err := deleteWorldDataBuckets(tx); err != nil {
				return err
			}
			return tx.Bucket([]byte(bucketMeta)).Delete([]byte(metaWorldDataFeatureKey))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			store := openJournal(t, path)
			if tc.name != "fresh-store-buckets-deleted" {
				if _, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 1, "payload"), func() error { return nil }); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(db.Update(tc.mutate), db.Close()); err != nil {
				t.Fatal(err)
			}
			if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
				if opened != nil {
					_ = opened.Close()
				}
				t.Fatalf("wiped world-data buckets were not refused: %v", err)
			}
		})
	}
}

func deleteWorldDataWorldRecords(tx *bolt.Tx, world string) error {
	worldKey := encodeWorldDataWorldKey(world)
	for _, bucketName := range []string{bucketWorldDataEntries, bucketWorldDataHeads, bucketWorldDataOperations} {
		bucket := tx.Bucket([]byte(bucketName))
		var keys [][]byte
		cursor := bucket.Cursor()
		for key, _ := cursor.Seek(worldKey); key != nil && bytes.HasPrefix(key, worldKey); key, _ = cursor.Next() {
			keys = append(keys, bytes.Clone(key))
		}
		for _, key := range keys {
			if err := bucket.Delete(key); err != nil {
				return err
			}
		}
	}
	return tx.Bucket([]byte(bucketWorldDataWorlds)).Delete(worldKey)
}

func TestWorldDataSingleWorldDeletionIsRefused(t *testing.T) {
	ctx := t.Context()
	cases := []struct {
		name   string
		mutate func(tx *bolt.Tx) error
	}{
		{"records-only", func(tx *bolt.Tx) error { return deleteWorldDataWorldRecords(tx, "minecraft:overworld") }},
		{"records-and-manifest", func(tx *bolt.Tx) error {
			if err := deleteWorldDataWorldRecords(tx, "minecraft:overworld"); err != nil {
				return err
			}
			return tx.Bucket([]byte(bucketMeta)).Delete(worldDataManifestKey("minecraft:overworld"))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			store := openJournal(t, path)
			permit := func() error { return nil }
			if _, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 1, "overworld"), permit); err != nil {
				t.Fatal(err)
			}
			if _, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:the_nether", "level.dat", "node-a", 1, 0, 2, "nether"), permit); err != nil {
				t.Fatal(err)
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(db.Update(tc.mutate), db.Close()); err != nil {
				t.Fatal(err)
			}
			if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
				if opened != nil {
					_ = opened.Close()
				}
				t.Fatalf("deleted world records were not refused: %v", err)
			}
		})
	}
}

func TestWorldDataFeatureAndManifestCorruptionIsRefused(t *testing.T) {
	ctx := t.Context()
	cases := []struct {
		name   string
		mutate func(tx *bolt.Tx) error
	}{
		{"feature-truncated", func(tx *bolt.Tx) error {
			meta := tx.Bucket([]byte(bucketMeta))
			raw := meta.Get([]byte(metaWorldDataFeatureKey))
			return meta.Put([]byte(metaWorldDataFeatureKey), raw[:len(raw)-1])
		}},
		{"feature-removed", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte(bucketMeta)).Delete([]byte(metaWorldDataFeatureKey))
		}},
		{"manifest-truncated", func(tx *bolt.Tx) error {
			meta := tx.Bucket([]byte(bucketMeta))
			key := worldDataManifestKey("minecraft:overworld")
			raw := meta.Get(key)
			return meta.Put(key, raw[:len(raw)-1])
		}},
		{"manifest-removed", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte(bucketMeta)).Delete(worldDataManifestKey("minecraft:overworld"))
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
			if err := errors.Join(db.Update(tc.mutate), db.Close()); err != nil {
				t.Fatal(err)
			}
			if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
				if opened != nil {
					_ = opened.Close()
				}
				t.Fatalf("damaged world-data marker was not refused: %v", err)
			}
		})
	}
}

func TestWorldDataPreMarkerJournalMigratesManifests(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	permit := func() error { return nil }
	first, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 1, "level"), permit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:overworld", "data/chunks.dat", "node-a", 1, 0, 2, "chunks"), permit); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(db.Update(func(tx *bolt.Tx) error {
		if err := downgradeToV1PreMarker(tx); err != nil {
			return err
		}
		return nil
	}), db.Close()); err != nil {
		t.Fatal(err)
	}
	store, err = OpenExisting(path)
	if err != nil {
		t.Fatalf("pre-marker world-data journal did not migrate: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	read, err := store.ReadWorldData(ctx, "minecraft:overworld", "level.dat", permit)
	if err != nil || read.Receipt != first {
		t.Fatalf("migrated world data changed: %+v, %v", read, err)
	}
	if head, err := store.ReadWorldHead(ctx, "minecraft:overworld", permit); err != nil || head.Version != 2 || len(head.Entries) != 2 {
		t.Fatalf("migrated world head: %+v, %v", head, err)
	}
}

func TestWorldDataRetentionPrunesEntriesAndOperations(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	if _, err := OpenWithWorldDataRetention(t.TempDir(), 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("retention 0 was not invalid: %v", err)
	}
	if _, err := OpenWithWorldDataRetention(t.TempDir(), MaxWorldDataRetentionEntries+1); !errors.Is(err, ErrInvalid) {
		t.Fatalf("retention above maximum was not invalid: %v", err)
	}
	store, err := OpenWithWorldDataRetention(path, 3)
	if err != nil {
		t.Fatal(err)
	}
	permit := func() error { return nil }
	const versions = 6
	writes := make([]WorldDataWrite, 0, versions+1)
	receipts := make([]WorldDataReceipt, 0, versions+1)
	for index := 0; index < versions; index++ {
		write := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", uint64(index+1), uint64(index), byte(index+1), "payload-placeholder")
		// Use distinct payloads and real previous sequences.
		write.Payload = []byte("payload-" + string(rune('a'+index)))
		receipt, err := store.AppendWorldData(ctx, write, permit)
		if err != nil {
			t.Fatal(err)
		}
		if receipt.Sequence != uint64(index+1) || receipt.Version != uint64(index+1) {
			t.Fatalf("retention commit %d: %+v", index, receipt)
		}
		writes = append(writes, write)
		receipts = append(receipts, receipt)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	entries, operations, heads, err := func() (int, int, int, error) {
		defer db.Close()
		entryCount, err := countWorldDataRecords(db, bucketWorldDataEntries)
		if err != nil {
			return 0, 0, 0, err
		}
		operationCount, err := countWorldDataRecords(db, bucketWorldDataOperations)
		if err != nil {
			return 0, 0, 0, err
		}
		headCount, err := countWorldDataRecords(db, bucketWorldDataHeads)
		return entryCount, operationCount, headCount, err
	}()
	if err != nil {
		t.Fatal(err)
	}
	if entries != 3 || operations != 3 || heads != 1 {
		t.Fatalf("retention counts: entries=%d operations=%d heads=%d", entries, operations, heads)
	}
	store, err = OpenExistingWithWorldDataRetention(path, 3)
	if err != nil {
		t.Fatalf("retained store did not verify on reopen: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if replay, err := store.AppendWorldData(ctx, writes[4], permit); err != nil || replay != receipts[4] {
		t.Fatalf("retained operation replay: %+v vs %+v, %v", replay, receipts[4], err)
	}
	if head, err := store.ReadWorldHead(ctx, "minecraft:overworld", permit); err != nil || head.Version != 6 || head.Entries[0].Sequence != 6 {
		t.Fatalf("head advanced during replay: %+v, %v", head, err)
	}
	if _, err := store.AppendWorldData(ctx, writes[0], permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("pruned operation retry was not a version conflict: %v", err)
	}
	next := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 7, 6, 7, "payload-g")
	nextReceipt, err := store.AppendWorldData(ctx, next, permit)
	if err != nil || nextReceipt.Sequence != 7 || nextReceipt.Version != 7 {
		t.Fatalf("commit after retention replay: %+v, %v", nextReceipt, err)
	}
}

func TestWorldDataRetentionIsPerNameAndReopens(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store, err := OpenWithWorldDataRetention(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	permit := func() error { return nil }
	for round := 0; round < 4; round++ {
		for nameIndex, name := range []string{"level.dat", "data/chunks.dat"} {
			previous := uint64(round)
			write := worldDataTestWrite("minecraft:overworld", name, "node-a", uint64(round+1), previous,
				byte(round*2+nameIndex+1), "payload-placeholder")
			write.Payload = []byte("payload-" + string(rune('a'+round)) + name)
			if _, err := store.AppendWorldData(ctx, write, permit); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	entries, operations, heads, err := func() (int, int, int, error) {
		defer db.Close()
		entryCount, err := countWorldDataRecords(db, bucketWorldDataEntries)
		if err != nil {
			return 0, 0, 0, err
		}
		operationCount, err := countWorldDataRecords(db, bucketWorldDataOperations)
		if err != nil {
			return 0, 0, 0, err
		}
		headCount, err := countWorldDataRecords(db, bucketWorldDataHeads)
		return entryCount, operationCount, headCount, err
	}()
	if err != nil {
		t.Fatal(err)
	}
	if entries != 4 || operations != 4 || heads != 2 {
		t.Fatalf("per-name retention counts: entries=%d operations=%d heads=%d", entries, operations, heads)
	}
	store, err = OpenExistingWithWorldDataRetention(path, 2)
	if err != nil {
		t.Fatalf("per-name retained store did not verify: %v", err)
	}
	if head, err := store.ReadWorldHead(ctx, "minecraft:overworld", permit); err != nil || head.Version != 8 || len(head.Entries) != 2 {
		t.Fatalf("per-name retained head: %+v, %v", head, err)
	}
}

func TestWorldDataOperationReplayDoesNotAdvanceHead(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	permit := func() error { return nil }
	first := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 1, "first")
	firstReceipt, err := store.AppendWorldData(ctx, first, permit)
	if err != nil {
		t.Fatal(err)
	}
	second := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 1, 2, "second")
	secondReceipt, err := store.AppendWorldData(ctx, second, permit)
	if err != nil {
		t.Fatal(err)
	}
	if replay, err := store.AppendWorldData(ctx, first, permit); err != nil || replay != firstReceipt {
		t.Fatalf("operation replay: %+v vs %+v, %v", replay, firstReceipt, err)
	}
	head, err := store.ReadWorldHead(ctx, "minecraft:overworld", permit)
	if err != nil || head.Version != secondReceipt.Version || len(head.Entries) != 1 || head.Entries[0].Sequence != secondReceipt.Sequence {
		t.Fatalf("head changed from replay: %+v, %v", head, err)
	}
	read, err := store.ReadWorldData(ctx, "minecraft:overworld", "level.dat", permit)
	if err != nil || read.Receipt != secondReceipt || !bytes.Equal(read.Write.Payload, second.Payload) {
		t.Fatalf("latest data changed from replay: %+v, %v", read, err)
	}
}

func TestWorldDataMaxPayloadBoundary(t *testing.T) {
	ctx := t.Context()
	store := openJournal(t, t.TempDir())
	permit := func() error { return nil }
	payload := make([]byte, MaxWorldDataBytes)
	for index := range payload {
		payload[index] = byte(index)
	}
	write := WorldDataWrite{World: "minecraft:overworld", Name: "level.dat", Writer: "node-a", Epoch: 1,
		OperationID: [16]byte{1}, Payload: payload}
	receipt, err := store.AppendWorldData(ctx, write, permit)
	if err != nil || receipt.Sequence != 1 || receipt.Checksum != sha256.Sum256(payload) {
		t.Fatalf("maximum world-data payload was not accepted: %+v, %v", receipt, err)
	}
	read, err := store.ReadWorldData(ctx, "minecraft:overworld", "level.dat", permit)
	if err != nil || !bytes.Equal(read.Write.Payload, payload) {
		t.Fatalf("maximum world-data payload read failed: %v", err)
	}
	oversized := write
	oversized.OperationID = [16]byte{2}
	oversized.PreviousSequence = 1
	oversized.Payload = make([]byte, MaxWorldDataBytes+1)
	if _, err := store.AppendWorldData(ctx, oversized, permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized world-data payload was not invalid: %v", err)
	}
}

func setSchemaMagic(tx *bolt.Tx, magic string) error {
	meta := tx.Bucket([]byte(bucketMeta))
	if meta == nil {
		return corruptf("meta bucket is missing")
	}
	return meta.Put([]byte(metaSchemaKey), []byte(magic))
}

func downgradeToV1PreMarker(tx *bolt.Tx) error {
	if err := deleteWorldDataMeta(tx); err != nil {
		return err
	}
	return setSchemaMagic(tx, schemaMagicV1)
}

func legacyV1WouldOpen(tx *bolt.Tx) bool {
	meta := tx.Bucket([]byte(bucketMeta))
	return meta != nil && string(meta.Get([]byte(metaSchemaKey))) == schemaMagicV1
}

func clearWorldDataBuckets(tx *bolt.Tx) error {
	for _, name := range worldDataBuckets {
		bucket := tx.Bucket([]byte(name))
		if bucket == nil {
			return corruptf("world-data bucket %s is missing", name)
		}
		var keys [][]byte
		cursor := bucket.Cursor()
		for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
			keys = append(keys, bytes.Clone(key))
		}
		for _, key := range keys {
			if err := bucket.Delete(key); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestPreMarkerSuffixAndVersionGapsAreRefused(t *testing.T) {
	ctx := t.Context()
	cases := []struct {
		name   string
		mutate func(tx *bolt.Tx) error
	}{
		{"first-entry-removed", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte(bucketWorldDataEntries)).Delete(
				encodeWorldDataEntryKey("minecraft:overworld", "level.dat", 1))
		}},
		{"middle-entry-removed", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte(bucketWorldDataEntries)).Delete(
				encodeWorldDataEntryKey("minecraft:overworld", "level.dat", 2))
		}},
		{"last-entry-removed", func(tx *bolt.Tx) error {
			return tx.Bucket([]byte(bucketWorldDataEntries)).Delete(
				encodeWorldDataEntryKey("minecraft:overworld", "level.dat", 3))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			store := openJournal(t, path)
			permit := func() error { return nil }
			for sequence := 1; sequence <= 3; sequence++ {
				write := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1,
					uint64(sequence-1), byte(sequence), "payload")
				if _, err := store.AppendWorldData(ctx, write, permit); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := errors.Join(db.Update(func(tx *bolt.Tx) error {
				if err := downgradeToV1PreMarker(tx); err != nil {
					return err
				}
				return tc.mutate(tx)
			}), db.Close()); err != nil {
				t.Fatal(err)
			}
			if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
				if opened != nil {
					_ = opened.Close()
				}
				t.Fatalf("pre-marker suffix/gap was accepted: %v", err)
			}
		})
	}
}

func TestV1RetentionSuffixIsRefused(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store, err := OpenWithWorldDataRetention(path, 3)
	if err != nil {
		t.Fatal(err)
	}
	permit := func() error { return nil }
	for sequence := 1; sequence <= 6; sequence++ {
		write := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1,
			uint64(sequence-1), byte(sequence), "payload")
		if _, err := store.AppendWorldData(ctx, write, permit); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(db.Update(downgradeToV1PreMarker), db.Close()); err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatalf("pre-marker retention suffix was accepted: %v", err)
	}
}

func TestV1EmptyBucketsUpgradeAndV2RequiresFeatureMarker(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(db.Update(downgradeToV1PreMarker), db.Close()); err != nil {
		t.Fatal(err)
	}
	store, err = OpenExisting(path)
	if err != nil {
		t.Fatalf("empty v1 pre-marker store did not upgrade: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	var legacyOpens bool
	var schema string
	if err := errors.Join(db.View(func(tx *bolt.Tx) error {
		legacyOpens = legacyV1WouldOpen(tx)
		schema = string(tx.Bucket([]byte(bucketMeta)).Get([]byte(metaSchemaKey)))
		return nil
	}), db.Close()); err != nil {
		t.Fatal(err)
	}
	if legacyOpens || schema != schemaMagicV2 {
		t.Fatalf("empty v1 store was not upgraded to v2: schema=%q legacyOpens=%v", schema, legacyOpens)
	}
	// Simulate feature/manifests deletion from a v2 store while records are
	// cleared or only a suffix remains: schema v2 requires the feature marker.
	for _, recordsCleared := range []bool{false, true} {
		path := t.TempDir()
		store := openJournal(t, path)
		if recordsCleared {
			if _, err := store.AppendWorldData(ctx, worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 1, "payload"), func() error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
		if err := store.Close(); err != nil {
			t.Fatal(err)
		}
		db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(db.Update(func(tx *bolt.Tx) error {
			if err := deleteWorldDataMeta(tx); err != nil {
				return err
			}
			if recordsCleared {
				return clearWorldDataBuckets(tx)
			}
			return nil
		}), db.Close()); err != nil {
			t.Fatal(err)
		}
		if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
			if opened != nil {
				_ = opened.Close()
			}
			t.Fatalf("v2 feature deletion (recordsCleared=%v) was accepted: %v", recordsCleared, err)
		}
	}
}

func TestV2LegacyWriterAppendWithoutMarkersFailsClosed(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	instance := store.ID()
	permit := func() error { return nil }
	first := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 0, 1, "first")
	if _, err := store.AppendWorldData(ctx, first, permit); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate an old writer appending a raw entry without updating feature or
	// manifest counts. The new binary must fail closed instead of accepting it.
	if err := errors.Join(db.Update(func(tx *bolt.Tx) error {
		if err := setSchemaMagic(tx, schemaMagicV2); err != nil {
			return err
		}
		entryWrite := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1, 1, 2, "legacy-append")
		receipt := WorldDataReceipt{
			World: "minecraft:overworld", Name: "level.dat", Writer: "node-a", Epoch: 1,
			OperationID: entryWrite.OperationID, Sequence: 2, Version: 2, Checksum: sha256.Sum256(entryWrite.Payload),
		}
		encoded, err := encodeWorldDataEntry(instance, WorldData{Write: entryWrite, Receipt: receipt})
		if err != nil {
			return err
		}
		entries := tx.Bucket([]byte(bucketWorldDataEntries))
		heads := tx.Bucket([]byte(bucketWorldDataHeads))
		worlds := tx.Bucket([]byte(bucketWorldDataWorlds))
		operations := tx.Bucket([]byte(bucketWorldDataOperations))
		if err := entries.Put(encodeWorldDataEntryKey("minecraft:overworld", "level.dat", 2), encoded); err != nil {
			return err
		}
		headKey := encodeWorldDataKey("minecraft:overworld", "level.dat")
		if err := heads.Put(headKey, encodeIndex(instance, worldDataHeadDomain, headKey, 2)); err != nil {
			return err
		}
		worldKey := encodeWorldDataWorldKey("minecraft:overworld")
		if err := worlds.Put(worldKey, encodeWorldDataWorld(instance, worldKey, worldDataWorld{Version: 2, Epoch: 1, Writer: "node-a"})); err != nil {
			return err
		}
		operationKey := encodeWorldDataOperationKey("minecraft:overworld", "node-a", entryWrite.OperationID)
		return operations.Put(operationKey, encodeWorldDataOperation(instance, operationKey, "level.dat", 2))
	}), db.Close()); err != nil {
		t.Fatal(err)
	}
	if opened, err := OpenExisting(path); !errors.Is(err, ErrCorrupt) {
		if opened != nil {
			_ = opened.Close()
		}
		t.Fatalf("old-writer append without markers was accepted: %v", err)
	}
}

func TestWorldDataRetentionMaxEntries(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store, err := OpenWithWorldDataRetention(path, MaxWorldDataRetentionEntries)
	if err != nil {
		t.Fatal(err)
	}
	store.db.NoSync = true
	permit := func() error { return nil }
	commits := MaxWorldDataRetentionEntries + 2
	for sequence := 1; sequence <= commits; sequence++ {
		write := worldDataTestWrite("minecraft:overworld", "level.dat", "node-a", 1,
			uint64(sequence-1), 1, "x")
		binary.BigEndian.PutUint32(write.OperationID[:4], uint32(sequence))
		if _, err := store.AppendWorldData(ctx, write, permit); err != nil {
			t.Fatal(err)
		}
	}
	if head, err := store.ReadWorldHead(ctx, "minecraft:overworld", permit); err != nil || head.Version != uint64(commits) || head.Entries[0].Sequence != uint64(commits) {
		t.Fatalf("max-retention head: %+v, %v", head, err)
	}
	store.db.NoSync = false
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	entries, operations, err := func() (int, int, error) {
		defer db.Close()
		entryCount, err := countWorldDataRecords(db, bucketWorldDataEntries)
		if err != nil {
			return 0, 0, err
		}
		operationCount, err := countWorldDataRecords(db, bucketWorldDataOperations)
		return entryCount, operationCount, err
	}()
	if err != nil {
		t.Fatal(err)
	}
	if entries != MaxWorldDataRetentionEntries || operations != MaxWorldDataRetentionEntries {
		t.Fatalf("max retention counts: entries=%d operations=%d", entries, operations)
	}
	store, err = OpenExistingWithWorldDataRetention(path, MaxWorldDataRetentionEntries)
	if err != nil {
		t.Fatalf("max-retention store did not verify: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
}

func TestWorldDataLargeHead(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	store.db.NoSync = true
	permit := func() error { return nil }
	const names = 64
	for index := 0; index < names; index++ {
		name := "data/entry-" + string(rune('A'+index/26)) + string(rune('a'+index%26)) + ".dat"
		write := worldDataTestWrite("minecraft:overworld", name, "node-a", 1, 0, byte(index+1), "x")
		if _, err := store.AppendWorldData(ctx, write, permit); err != nil {
			t.Fatal(err)
		}
	}
	store.db.NoSync = false
	head, err := store.ReadWorldHead(ctx, "minecraft:overworld", permit)
	if err != nil || len(head.Entries) != names || head.Version != names {
		t.Fatalf("large head: entries=%d version=%d err=%v", len(head.Entries), head.Version, err)
	}
	for index := 1; index < len(head.Entries); index++ {
		if head.Entries[index-1].Name >= head.Entries[index].Name {
			t.Fatalf("large head is not sorted at %d", index)
		}
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenExisting(path)
	if err != nil {
		t.Fatalf("large-head store did not verify: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
}

func TestV1FeatureJournalUpgradesSchemaV2(t *testing.T) {
	ctx := t.Context()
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
	if err := errors.Join(db.Update(func(tx *bolt.Tx) error { return setSchemaMagic(tx, schemaMagicV1) }), db.Close()); err != nil {
		t.Fatal(err)
	}
	store, err = OpenExisting(path)
	if err != nil {
		t.Fatalf("v1 feature-bearing journal did not upgrade: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = bolt.Open(path+"/"+dbFileName, 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	var schema string
	var legacyOpens bool
	if err := errors.Join(db.View(func(tx *bolt.Tx) error {
		schema = string(tx.Bucket([]byte(bucketMeta)).Get([]byte(metaSchemaKey)))
		legacyOpens = legacyV1WouldOpen(tx)
		return nil
	}), db.Close()); err != nil {
		t.Fatal(err)
	}
	if schema != schemaMagicV2 || legacyOpens {
		t.Fatalf("v1 feature-bearing journal schema after upgrade: %q legacyOpens=%v", schema, legacyOpens)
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
