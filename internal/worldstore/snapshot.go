package worldstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"math"

	bolt "go.etcd.io/bbolt"

	"github.com/WeaveryMC/loom/internal/region"
)

const (
	// SnapshotFormatV1 identifies the full-Region checkpoint payload format
	// stored by a snapshot operation.
	SnapshotFormatV1 = "moonrise-region-checkpoint-v1"

	// MaxSnapshotBytes is the largest accepted full-Region checkpoint payload.
	MaxSnapshotBytes = 64 << 20

	// RegionChunks is the number of chunks in one full 8x8 Region.
	RegionChunks = 1 << (2 * RegionShift)
)

// SnapshotWrite is one requested full-Region checkpoint append. OperationID is
// unique within the (Region, Writer, OperationID) snapshot scope and makes
// retries idempotent. PreviousSequence is the prior snapshot sequence for the
// Region, or zero for the first snapshot; it is not the shared Region sequence.
type SnapshotWrite struct {
	Region           region.ID
	Writer           string
	Epoch            uint64
	OperationID      [16]byte
	PreviousSequence uint64
	ChunkCount       uint32
	Payload          []byte
}

// Validate checks all snapshot write fields, including the full-Region chunk
// count and persistent integer bounds.
func (write SnapshotWrite) Validate() error {
	if err := validateRegionID(write.Region); err != nil {
		return invalidf("snapshot Region: %v", err)
	}
	if err := validateWriter(write.Writer); err != nil {
		return err
	}
	if err := validateEpoch(write.Epoch); err != nil {
		return err
	}
	if err := validateOperationID(write.OperationID); err != nil {
		return err
	}
	if err := validatePreviousSequence(write.PreviousSequence); err != nil {
		return err
	}
	if write.ChunkCount != RegionChunks {
		return invalidf("snapshot chunk count must be %d", RegionChunks)
	}
	if len(write.Payload) == 0 || len(write.Payload) > MaxSnapshotBytes {
		return invalidf("snapshot payload must be 1..%d bytes", MaxSnapshotBytes)
	}
	return nil
}

// SnapshotReceipt is the committed identity of one full-Region snapshot.
type SnapshotReceipt struct {
	Region      region.ID
	Writer      string
	Epoch       uint64
	OperationID [16]byte
	Sequence    uint64
	ChunkCount  uint32
	Checksum    [32]byte
}

// Snapshot is one committed full-Region checkpoint and its receipt.
type Snapshot struct {
	Write   SnapshotWrite
	Receipt SnapshotReceipt
}

// AppendSnapshot commits a complete Region checkpoint as one journal sequence.
//
// The request is validated first. A write transaction is then acquired and the
// non-nil authorize callback is invoked before any state is read. The snapshot
// shares the Region-wide sequence with chunk appends and uses the same epoch and
// writer fencing: a lower epoch, or a different writer at the same epoch, is
// refused.
//
// Replaying an identical snapshot in the same (Region, Writer, OperationID)
// snapshot scope returns the original receipt. Reusing the scope with different
// metadata or payload returns ErrRequestConflict. A PreviousSequence other than
// the latest snapshot sequence returns ErrVersionConflict. Rejections consume
// no sequence; an interrupted commit or delivery of its receipt may leave an
// unknown outcome.
func (store *Store) AppendSnapshot(ctx context.Context, write SnapshotWrite, authorize func() error) (SnapshotReceipt, error) {
	if err := write.Validate(); err != nil {
		return SnapshotReceipt{}, err
	}
	if authorize == nil {
		return SnapshotReceipt{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return SnapshotReceipt{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return SnapshotReceipt{}, err
	}

	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return SnapshotReceipt{}, errClosed
	}

	var receipt SnapshotReceipt
	err := store.db.Update(func(tx *bolt.Tx) error {
		if err := authorize(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		committed, err := store.appendSnapshotTx(tx, write)
		if err != nil {
			return err
		}
		receipt = committed
		return nil
	})
	if err != nil {
		return SnapshotReceipt{}, err
	}
	return receipt, nil
}

// LatestSnapshot returns the latest committed full-Region checkpoint. The read
// runs in a bbolt view transaction after authorize succeeds, and the returned
// payload is a copy that remains valid after the transaction closes.
//
// ErrNotFound means a valid store has no snapshot for the Region. Damaged
// schema, index, or entry state is ErrCorrupt.
func (store *Store) LatestSnapshot(ctx context.Context, id region.ID, authorize func() error) (Snapshot, error) {
	if err := validateRegionID(id); err != nil {
		return Snapshot{}, invalidf("snapshot Region: %v", err)
	}
	if authorize == nil {
		return Snapshot{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return Snapshot{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return Snapshot{}, err
	}

	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return Snapshot{}, errClosed
	}

	var snapshot Snapshot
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
		heads := tx.Bucket([]byte(bucketSnapshotHeads))
		regionSequence, regionExists, err := loadRegionIndex(regions, store.id, id)
		if err != nil {
			return err
		}
		snapshotSequence, snapshotExists, err := loadSnapshotHead(heads, store.id, id)
		if err != nil {
			return err
		}
		if !snapshotExists {
			return ErrNotFound
		}
		if !regionExists || regionSequence < snapshotSequence {
			return corruptf("snapshot sequence %d exceeds Region sequence %d", snapshotSequence, regionSequence)
		}
		loaded, err := loadSnapshotEntry(tx, store.id, id, snapshotSequence)
		if err != nil {
			return err
		}
		loaded.Write.Payload = bytes.Clone(loaded.Write.Payload)
		snapshot = loaded
		return nil
	})
	if err != nil {
		return Snapshot{}, err
	}
	return snapshot, nil
}

// appendSnapshotTx performs the stateful snapshot append in the caller's write
// transaction.
func (store *Store) appendSnapshotTx(tx *bolt.Tx, write SnapshotWrite) (SnapshotReceipt, error) {
	if err := validateSchema(tx); err != nil {
		return SnapshotReceipt{}, err
	}
	regions := tx.Bucket([]byte(bucketRegions))
	regionsEntries := tx.Bucket([]byte(bucketEntries))
	snapshotEntries := tx.Bucket([]byte(bucketSnapshotEntries))
	snapshotHeads := tx.Bucket([]byte(bucketSnapshotHeads))
	snapshotOperations := tx.Bucket([]byte(bucketSnapshotOperations))

	regionKey := encodeRegionKey(write.Region)
	operationKey := encodeOperationKey(write.Region, write.Writer, write.OperationID)

	if raw := snapshotOperations.Get(operationKey); raw != nil {
		sequence, err := decodeIndex(raw, store.id, snapshotOperationDomain, operationKey)
		if err != nil {
			return SnapshotReceipt{}, err
		}
		entry, err := loadSnapshotEntry(tx, store.id, write.Region, sequence)
		if err != nil {
			return SnapshotReceipt{}, err
		}
		if entry.Write.Writer != write.Writer || entry.Write.OperationID != write.OperationID {
			return SnapshotReceipt{}, corruptf("snapshot operation index points to a different write")
		}
		if !sameSnapshotWrite(entry.Write, write) {
			return SnapshotReceipt{}, fmt.Errorf("%w: snapshot operation ID was already committed with different contents", ErrRequestConflict)
		}
		if err := checkRegionAtLeast(regions, store.id, write.Region, sequence); err != nil {
			return SnapshotReceipt{}, err
		}
		if err := checkSnapshotHeadAtLeast(snapshotHeads, store.id, write.Region, sequence); err != nil {
			return SnapshotReceipt{}, err
		}
		return entry.Receipt, nil
	}

	regionSequence, regionExists, err := loadRegionIndex(regions, store.id, write.Region)
	if err != nil {
		return SnapshotReceipt{}, err
	}
	snapshotSequence, snapshotExists, err := loadSnapshotHead(snapshotHeads, store.id, write.Region)
	if err != nil {
		return SnapshotReceipt{}, err
	}
	if snapshotExists {
		if !regionExists || regionSequence < snapshotSequence {
			return SnapshotReceipt{}, corruptf("snapshot sequence %d exceeds Region sequence %d", snapshotSequence, regionSequence)
		}
		if _, err := loadSnapshotEntry(tx, store.id, write.Region, snapshotSequence); err != nil {
			return SnapshotReceipt{}, err
		}
	}
	if regionExists {
		head, err := loadRegionHead(tx, store.id, write.Region, regionSequence)
		if err != nil {
			return SnapshotReceipt{}, err
		}
		if write.Epoch < head.Epoch || write.Epoch == head.Epoch && write.Writer != head.Writer {
			return SnapshotReceipt{}, fmt.Errorf("%w: Region journal is fenced at epoch %d", ErrVersionConflict, head.Epoch)
		}
	}
	if write.PreviousSequence != snapshotSequence {
		return SnapshotReceipt{}, fmt.Errorf("%w: snapshot is at sequence %d, request expects %d", ErrVersionConflict, snapshotSequence, write.PreviousSequence)
	}
	if regionSequence >= math.MaxInt64 {
		return SnapshotReceipt{}, fmt.Errorf("%w: Region sequence has reached %d", ErrExhausted, int64(math.MaxInt64))
	}
	sequence := regionSequence + 1

	entryKey := encodeEntryKey(regionKey, sequence)
	if regionsEntries.Get(entryKey) != nil || snapshotEntries.Get(entryKey) != nil {
		return SnapshotReceipt{}, corruptf("Region sequence %d is already occupied", sequence)
	}
	checksum := sha256.Sum256(write.Payload)
	entry := Snapshot{
		Write: write,
		Receipt: SnapshotReceipt{
			Region:      write.Region,
			Writer:      write.Writer,
			Epoch:       write.Epoch,
			OperationID: write.OperationID,
			Sequence:    sequence,
			ChunkCount:  write.ChunkCount,
			Checksum:    checksum,
		},
	}
	encoded, err := encodeSnapshotEntry(store.id, entry)
	if err != nil {
		return SnapshotReceipt{}, err
	}
	if err := snapshotEntries.Put(entryKey, encoded); err != nil {
		return SnapshotReceipt{}, fmt.Errorf("append snapshot entry: %w", err)
	}
	if err := snapshotHeads.Put(regionKey, encodeIndex(store.id, snapshotHeadDomain, regionKey, sequence)); err != nil {
		return SnapshotReceipt{}, fmt.Errorf("update snapshot head: %w", err)
	}
	if err := regions.Put(regionKey, encodeIndex(store.id, regionDomain, regionKey, sequence)); err != nil {
		return SnapshotReceipt{}, fmt.Errorf("update Region index: %w", err)
	}
	if err := snapshotOperations.Put(operationKey, encodeIndex(store.id, snapshotOperationDomain, operationKey, sequence)); err != nil {
		return SnapshotReceipt{}, fmt.Errorf("update snapshot operation index: %w", err)
	}
	return entry.Receipt, nil
}

func sameSnapshotWrite(a, b SnapshotWrite) bool {
	return a.Region == b.Region &&
		a.Writer == b.Writer &&
		a.Epoch == b.Epoch &&
		a.OperationID == b.OperationID &&
		a.PreviousSequence == b.PreviousSequence &&
		a.ChunkCount == b.ChunkCount &&
		bytes.Equal(a.Payload, b.Payload)
}

func checkSnapshotHeadAtLeast(bucket *bolt.Bucket, instanceID [16]byte, id region.ID, minimum uint64) error {
	sequence, exists, err := loadSnapshotHead(bucket, instanceID, id)
	if err != nil {
		return err
	}
	if !exists {
		return corruptf("snapshot head index is missing for a committed operation")
	}
	if sequence < minimum {
		return corruptf("snapshot sequence %d is behind committed entry %d", sequence, minimum)
	}
	return nil
}

func loadSnapshotHead(bucket *bolt.Bucket, instanceID [16]byte, id region.ID) (uint64, bool, error) {
	if bucket == nil {
		return 0, false, nil
	}
	key := encodeRegionKey(id)
	raw := bucket.Get(key)
	if raw == nil {
		return 0, false, nil
	}
	sequence, err := decodeIndex(raw, instanceID, snapshotHeadDomain, key)
	if err != nil {
		return 0, false, err
	}
	return sequence, true, nil
}

func loadSnapshotEntry(tx *bolt.Tx, instanceID [16]byte, id region.ID, sequence uint64) (Snapshot, error) {
	if sequence == 0 || sequence > math.MaxInt64 {
		return Snapshot{}, corruptf("snapshot sequence %d is invalid", sequence)
	}
	bucket := tx.Bucket([]byte(bucketSnapshotEntries))
	if bucket == nil {
		return Snapshot{}, corruptf("snapshot entries bucket is missing")
	}
	raw := bucket.Get(encodeEntryKey(encodeRegionKey(id), sequence))
	if raw == nil {
		return Snapshot{}, corruptf("snapshot entry for Region sequence %d is missing", sequence)
	}
	return decodeSnapshotEntry(instanceID, id, sequence, raw)
}

// regionHead is the fencing metadata of the latest committed entry in a Region,
// regardless of whether that entry is a chunk write or a full snapshot.
type regionHead struct {
	Epoch  uint64
	Writer string
}

func loadRegionHead(tx *bolt.Tx, instanceID [16]byte, id region.ID, sequence uint64) (regionHead, error) {
	key := encodeEntryKey(encodeRegionKey(id), sequence)
	chunks := tx.Bucket([]byte(bucketEntries))
	snapshots := tx.Bucket([]byte(bucketSnapshotEntries))
	if chunks == nil || snapshots == nil {
		return regionHead{}, corruptf("journal entry buckets are missing")
	}
	chunkRaw := chunks.Get(key)
	snapshotRaw := snapshots.Get(key)
	switch {
	case chunkRaw != nil && snapshotRaw != nil:
		return regionHead{}, corruptf("Region sequence %d contains both entry types", sequence)
	case chunkRaw != nil:
		entry, err := decodeEntry(instanceID, id, sequence, chunkRaw, nil)
		if err != nil {
			return regionHead{}, err
		}
		return regionHead{Epoch: entry.Write.Epoch, Writer: entry.Write.Writer}, nil
	case snapshotRaw != nil:
		head, err := decodeSnapshotEntryHead(sequence, snapshotRaw)
		if err != nil {
			return regionHead{}, err
		}
		return head, nil
	default:
		return regionHead{}, corruptf("entry for Region sequence %d is missing", sequence)
	}
}
