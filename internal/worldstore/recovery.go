package worldstore

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/WeaveryMC/loom/internal/region"
	bolt "go.etcd.io/bbolt"
)

type journalEntryKind uint8

const (
	chunkJournalEntry journalEntryKind = iota + 1
	snapshotJournalEntry
)

func (kind journalEntryKind) String() string {
	switch kind {
	case chunkJournalEntry:
		return "chunk"
	case snapshotJournalEntry:
		return "snapshot"
	default:
		return "unknown"
	}
}

// journalEntryCursor streams one entry bucket in key order. Chunk and snapshot
// buckets use the same Region-then-sequence key layout, so verification can
// merge them into the single Region history that the region index describes.
type journalEntryCursor struct {
	kind      journalEntryKind
	cursor    *bolt.Cursor
	key       []byte
	raw       []byte
	id        region.ID
	sequence  uint64
	regionKey []byte
}

func openJournalEntryCursor(bucket *bolt.Bucket, kind journalEntryKind) (*journalEntryCursor, error) {
	cursor := &journalEntryCursor{kind: kind}
	if bucket == nil {
		return cursor, nil
	}
	cursor.cursor = bucket.Cursor()
	cursor.key, cursor.raw = cursor.cursor.First()
	if cursor.key == nil {
		return cursor, nil
	}
	if err := cursor.parseKey(); err != nil {
		return nil, err
	}
	return cursor, nil
}

func (cursor *journalEntryCursor) valid() bool {
	return cursor.key != nil
}

func (cursor *journalEntryCursor) parseKey() error {
	if len(cursor.key) < 18 {
		return corruptf("truncated %s journal entry key", cursor.kind)
	}
	id, err := decodeRegionKey(cursor.key[:len(cursor.key)-8])
	if err != nil {
		return err
	}
	sequence := binary.BigEndian.Uint64(cursor.key[len(cursor.key)-8:])
	if sequence == 0 || sequence > math.MaxInt64 {
		return corruptf("invalid %s journal sequence %d", cursor.kind, sequence)
	}
	if cursor.raw == nil {
		return corruptf("%s journal entry bucket contains a nested bucket", cursor.kind)
	}
	cursor.id = id
	cursor.sequence = sequence
	cursor.regionKey = cursor.key[:len(cursor.key)-8]
	return nil
}

func (cursor *journalEntryCursor) advance() error {
	cursor.key, cursor.raw = cursor.cursor.Next()
	if cursor.key == nil {
		cursor.raw = nil
		cursor.regionKey = nil
		return nil
	}
	return cursor.parseKey()
}

func nextRegionID(chunks, snapshots *journalEntryCursor) (region.ID, bool, error) {
	switch {
	case !chunks.valid() && !snapshots.valid():
		return region.ID{}, false, nil
	case !chunks.valid():
		return snapshots.id, true, nil
	case !snapshots.valid():
		return chunks.id, true, nil
	}
	switch comparison := bytes.Compare(chunks.regionKey, snapshots.regionKey); {
	case comparison < 0:
		return chunks.id, true, nil
	case comparison > 0:
		return snapshots.id, true, nil
	default:
		if chunks.id != snapshots.id {
			return region.ID{}, false, corruptf("journal Region key decodes inconsistently")
		}
		return chunks.id, true, nil
	}
}

func nextRegionEntry(chunks, snapshots *journalEntryCursor, id region.ID) (*journalEntryCursor, error) {
	chunkReady := chunks.valid() && chunks.id == id
	snapshotReady := snapshots.valid() && snapshots.id == id
	switch {
	case chunkReady && snapshotReady:
		if chunks.sequence == snapshots.sequence {
			return nil, corruptf("Region %s sequence %d is committed by both entry types", id, chunks.sequence)
		}
		if chunks.sequence < snapshots.sequence {
			return chunks, nil
		}
		return snapshots, nil
	case chunkReady:
		return chunks, nil
	case snapshotReady:
		return snapshots, nil
	default:
		return nil, nil
	}
}

// verifyJournal reconstructs the committed heads on restart before serving. It
// merges chunk and snapshot entries into each Region's shared sequence and
// retains at most one Region's chunk heads in memory, not the NBT payloads.
func verifyJournal(tx *bolt.Tx, instance [16]byte, schema string) error {
	regions := tx.Bucket([]byte(bucketRegions))
	chunks := tx.Bucket([]byte(bucketChunks))
	entries := tx.Bucket([]byte(bucketEntries))
	operations := tx.Bucket([]byte(bucketOperations))
	snapshotEntries := tx.Bucket([]byte(bucketSnapshotEntries))
	snapshotHeads := tx.Bucket([]byte(bucketSnapshotHeads))
	snapshotOperations := tx.Bucket([]byte(bucketSnapshotOperations))

	present := 0
	for _, bucket := range []*bolt.Bucket{snapshotEntries, snapshotHeads, snapshotOperations} {
		if bucket != nil {
			present++
		}
	}
	if present != 0 && present != len(snapshotBuckets) {
		return corruptf("snapshot journal buckets are incomplete")
	}

	chunkCursor, err := openJournalEntryCursor(entries, chunkJournalEntry)
	if err != nil {
		return err
	}
	snapshotCursor, err := openJournalEntryCursor(snapshotEntries, snapshotJournalEntry)
	if err != nil {
		return err
	}

	var regionCount, chunkCount, operationCount, snapshotHeadCount, snapshotOperationCount int
	heads := make(map[Chunk]uint64)
	for {
		id, ok, err := nextRegionID(chunkCursor, snapshotCursor)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		clear(heads)
		var lastSequence, lastEpoch, snapshotHead uint64
		var lastWriter string
		for {
			cursor, err := nextRegionEntry(chunkCursor, snapshotCursor, id)
			if err != nil {
				return err
			}
			if cursor == nil {
				break
			}
			sequence := cursor.sequence
			if sequence != lastSequence+1 {
				return corruptf("Region %s has a sequence gap after %d", id, lastSequence)
			}
			var epoch uint64
			var writer string
			switch cursor.kind {
			case chunkJournalEntry:
				entry, err := decodeEntry(instance, id, sequence, cursor.raw, nil)
				if err != nil {
					return err
				}
				write := entry.Write
				if write.PreviousSequence != heads[write.Chunk] {
					return corruptf("chunk entry %d conflicts with committed Region history", sequence)
				}
				heads[write.Chunk] = sequence
				epoch, writer = write.Epoch, write.Writer
				operationKey := encodeOperationKey(id, writer, write.OperationID)
				indexed, err := decodeIndex(operations.Get(operationKey), instance, operationDomain, operationKey)
				if err != nil || indexed != sequence {
					return corruptf("operation index disagrees with journal sequence %d", sequence)
				}
				operationCount++
			case snapshotJournalEntry:
				entry, err := decodeSnapshotEntry(instance, id, sequence, cursor.raw)
				if err != nil {
					return err
				}
				write := entry.Write
				if write.PreviousSequence != snapshotHead {
					return corruptf("snapshot entry %d conflicts with committed Region history", sequence)
				}
				snapshotHead = sequence
				epoch, writer = write.Epoch, write.Writer
				operationKey := encodeOperationKey(id, writer, write.OperationID)
				indexed, err := decodeIndex(snapshotOperations.Get(operationKey), instance, snapshotOperationDomain, operationKey)
				if err != nil || indexed != sequence {
					return corruptf("snapshot operation index disagrees with journal sequence %d", sequence)
				}
				snapshotOperationCount++
			default:
				return corruptf("unknown journal entry type in Region %s", id)
			}
			if epoch < lastEpoch || epoch == lastEpoch && writer != lastWriter {
				return corruptf("entry %d conflicts with committed Region history", sequence)
			}
			lastSequence, lastEpoch, lastWriter = sequence, epoch, writer
			if err := cursor.advance(); err != nil {
				return err
			}
		}

		regionSequence, exists, err := loadRegionIndex(regions, instance, id)
		if err != nil {
			return err
		}
		if !exists || regionSequence != lastSequence {
			return corruptf("Region index disagrees with committed history for %s", id)
		}
		for chunk, expected := range heads {
			actual, exists, err := loadChunkIndex(chunks, instance, chunk)
			if err != nil {
				return err
			}
			if !exists || actual != expected {
				return corruptf("chunk index disagrees with committed history for %s at %d,%d", id, chunk.X, chunk.Z)
			}
		}
		storedHead, exists, err := loadSnapshotHead(snapshotHeads, instance, id)
		if err != nil {
			return err
		}
		if snapshotHead == 0 {
			if exists {
				return corruptf("snapshot head index is orphaned for %s", id)
			}
		} else if !exists || storedHead != snapshotHead {
			return corruptf("snapshot head index disagrees with committed history for %s", id)
		}
		regionCount++
		chunkCount += len(heads)
		if snapshotHead != 0 {
			snapshotHeadCount++
		}
	}

	for _, index := range []struct {
		name     string
		bucket   *bolt.Bucket
		expected int
	}{
		{bucketRegions, regions, regionCount},
		{bucketChunks, chunks, chunkCount},
		{bucketOperations, operations, operationCount},
		{bucketSnapshotHeads, snapshotHeads, snapshotHeadCount},
		{bucketSnapshotOperations, snapshotOperations, snapshotOperationCount},
	} {
		actual, err := countBucketRecords(index.bucket)
		if err != nil {
			return err
		}
		if actual != index.expected {
			return corruptf("journal has orphaned %s records", index.name)
		}
	}
	return verifyWorldData(tx, instance, schema)
}

func countBucketRecords(bucket *bolt.Bucket) (int, error) {
	if bucket == nil {
		return 0, nil
	}
	count := 0
	if err := bucket.ForEach(func(_, raw []byte) error {
		if raw == nil {
			return corruptf("unexpected bucket in journal index")
		}
		count++
		return nil
	}); err != nil {
		return 0, err
	}
	return count, nil
}
