package worldstore

import (
	"encoding/binary"

	"github.com/WeaveryMC/loom/internal/region"
	bolt "go.etcd.io/bbolt"
)

// verifyJournal reconstructs the committed heads on restart before serving. It
// retains at most one Region's chunk heads in memory, not the NBT payloads.
func verifyJournal(tx *bolt.Tx, instance [16]byte) error {
	regions := tx.Bucket([]byte(bucketRegions))
	chunks := tx.Bucket([]byte(bucketChunks))
	operations := tx.Bucket([]byte(bucketOperations))
	var regionCount, chunkCount, operationCount int
	var current region.ID
	var lastSequence, lastEpoch uint64
	var lastWriter string
	heads := make(map[Chunk]uint64)
	verifyHead := func() error {
		if lastSequence == 0 {
			return nil
		}
		sequence, exists, err := loadRegionIndex(regions, instance, current)
		if err != nil {
			return err
		}
		if !exists || sequence != lastSequence {
			return corruptf("Region index disagrees with committed history for %s", current)
		}
		for chunk, expected := range heads {
			actual, exists, err := loadChunkIndex(chunks, instance, chunk)
			if err != nil {
				return err
			}
			if !exists || actual != expected {
				return corruptf("chunk index disagrees with committed history for %s at %d,%d", current, chunk.X, chunk.Z)
			}
		}
		regionCount++
		chunkCount += len(heads)
		return nil
	}
	entries := tx.Bucket([]byte(bucketEntries))
	if err := entries.ForEach(func(key, raw []byte) error {
		if len(key) < 18 {
			return corruptf("truncated journal entry key")
		}
		id, err := decodeRegionKey(key[:len(key)-8])
		if err != nil {
			return err
		}
		if id != current {
			if err := verifyHead(); err != nil {
				return err
			}
			current, lastSequence, lastEpoch, lastWriter = id, 0, 0, ""
			clear(heads)
		}
		sequence := binary.BigEndian.Uint64(key[len(key)-8:])
		if sequence != lastSequence+1 {
			return corruptf("Region %s has a sequence gap after %d", id, lastSequence)
		}
		entry, err := decodeEntry(instance, id, sequence, raw, nil)
		if err != nil {
			return err
		}
		write := entry.Write
		if write.PreviousSequence != heads[write.Chunk] || write.Epoch < lastEpoch ||
			write.Epoch == lastEpoch && write.Writer != lastWriter {
			return corruptf("entry %d conflicts with committed Region history", sequence)
		}
		op := encodeOperationKey(id, write.Writer, write.OperationID)
		indexed, err := decodeIndex(operations.Get(op), instance, operationDomain, op)
		if err != nil || indexed != sequence {
			return corruptf("operation index disagrees with journal sequence %d", sequence)
		}
		heads[write.Chunk] = sequence
		lastSequence, lastEpoch, lastWriter = sequence, write.Epoch, write.Writer
		operationCount++
		return nil
	}); err != nil {
		return err
	}
	if err := verifyHead(); err != nil {
		return err
	}
	for _, index := range []struct {
		bucket *bolt.Bucket
		count  int
	}{{regions, regionCount}, {chunks, chunkCount}, {operations, operationCount}} {
		actual := 0
		if err := index.bucket.ForEach(func(_, raw []byte) error {
			if raw == nil {
				return corruptf("unexpected bucket in journal index")
			}
			actual++
			return nil
		}); err != nil {
			return err
		}
		if actual != index.count {
			return corruptf("journal has orphaned index records")
		}
	}
	return nil
}
