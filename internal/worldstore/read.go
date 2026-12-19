package worldstore

import (
	"bytes"
	"context"
	bolt "go.etcd.io/bbolt"

	"github.com/WeaveryMC/loom/internal/region"
)

// RegionHead describes the latest committed Region sequence and snapshot head.
type RegionHead struct {
	Region           region.ID
	Sequence         uint64
	SnapshotSequence uint64
	WrittenEpoch     uint64
	Writer           string
}

// ChunkHead is the latest committed version of one chunk payload kind.
type ChunkHead struct {
	Chunk        Chunk
	Sequence     uint64
	WrittenEpoch uint64
}

// ReadRegionHead returns the current Region and snapshot heads. An empty Region
// is valid and returns zero sequences. The read is admitted by authorize before
// any state is inspected.
func (store *Store) ReadRegionHead(ctx context.Context, id region.ID, authorize func() error) (RegionHead, error) {
	if err := validateRegionID(id); err != nil {
		return RegionHead{}, invalidf("Region: %v", err)
	}
	if authorize == nil {
		return RegionHead{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return RegionHead{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return RegionHead{}, err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return RegionHead{}, errClosed
	}
	var head RegionHead
	err := store.db.View(func(tx *bolt.Tx) error {
		if err := authorize(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := validateSchema(tx); err != nil {
			return err
		}
		regions := tx.Bucket([]byte(bucketRegions))
		regionSequence, regionExists, err := loadRegionIndex(regions, store.id, id)
		if err != nil {
			return err
		}
		snapshotSequence, snapshotExists, err := loadSnapshotHead(tx.Bucket([]byte(bucketSnapshotHeads)), store.id, id)
		if err != nil {
			return err
		}
		if !regionExists {
			if snapshotExists {
				return corruptf("snapshot head exists without a Region index")
			}
			head = RegionHead{Region: id}
			return nil
		}
		if snapshotExists && snapshotSequence > regionSequence {
			return corruptf("snapshot sequence %d exceeds Region sequence %d", snapshotSequence, regionSequence)
		}
		regionHead, err := loadRegionHead(tx, store.id, id, regionSequence)
		if err != nil {
			return err
		}
		head = RegionHead{Region: id, Sequence: regionSequence, SnapshotSequence: snapshotSequence,
			WrittenEpoch: regionHead.Epoch, Writer: regionHead.Writer}
		return nil
	})
	if err != nil {
		return RegionHead{}, err
	}
	return head, nil
}

// ListRegionChunkHeads returns every committed chunk payload head in id, in
// region-key order. The Region sequence is returned so a reader can confirm the
// same snapshot of history.
func (store *Store) ListRegionChunkHeads(ctx context.Context, id region.ID, authorize func() error) (RegionHead, []ChunkHead, error) {
	if err := validateRegionID(id); err != nil {
		return RegionHead{}, nil, invalidf("Region: %v", err)
	}
	if authorize == nil {
		return RegionHead{}, nil, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return RegionHead{}, nil, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return RegionHead{}, nil, err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return RegionHead{}, nil, errClosed
	}
	var heads []ChunkHead
	head := RegionHead{Region: id}
	err := store.db.View(func(tx *bolt.Tx) error {
		if err := authorize(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := validateSchema(tx); err != nil {
			return err
		}
		regions := tx.Bucket([]byte(bucketRegions))
		chunks := tx.Bucket([]byte(bucketChunks))
		sequence, exists, err := loadRegionIndex(regions, store.id, id)
		if err != nil {
			return err
		}
		snapshotSequence, snapshotExists, err := loadSnapshotHead(tx.Bucket([]byte(bucketSnapshotHeads)), store.id, id)
		if err != nil {
			return err
		}
		if !exists {
			if snapshotExists {
				return corruptf("snapshot head exists without a Region index")
			}
			return nil
		}
		if snapshotExists && snapshotSequence > sequence {
			return corruptf("snapshot sequence %d exceeds Region sequence %d", snapshotSequence, sequence)
		}
		regionHead, err := loadRegionHead(tx, store.id, id, sequence)
		if err != nil {
			return err
		}
		head = RegionHead{Region: id, Sequence: sequence, SnapshotSequence: snapshotSequence,
			WrittenEpoch: regionHead.Epoch, Writer: regionHead.Writer}
		regionSequence := sequence
		prefix := encodeRegionKey(id)
		cursor := chunks.Cursor()
		for key, raw := cursor.Seek(prefix); key != nil && bytes.HasPrefix(key, prefix); key, raw = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if raw == nil {
				return corruptf("chunk index contains a nested bucket")
			}
			chunk, err := decodeChunkKey(key)
			if err != nil {
				return err
			}
			if chunk.Region != id {
				return corruptf("chunk index key points outside Region %s", id)
			}
			chunkSequence, err := decodeIndex(raw, store.id, chunkDomain, key)
			if err != nil {
				return err
			}
			if chunkSequence > regionSequence {
				return corruptf("chunk sequence %d exceeds Region sequence %d", chunkSequence, regionSequence)
			}
			entry, err := loadEntry(tx, store.id, id, chunkSequence, &chunk)
			if err != nil {
				return err
			}
			heads = append(heads, ChunkHead{Chunk: chunk, Sequence: chunkSequence, WrittenEpoch: entry.Write.Epoch})
		}
		return nil
	})
	if err != nil {
		return RegionHead{}, nil, err
	}
	return head, heads, nil
}
