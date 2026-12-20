package worldstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"math"
	"strings"

	bolt "go.etcd.io/bbolt"

	"github.com/WeaveryMC/loom/internal/region"
)

const (
	// MaxWorldDataBytes is the largest accepted world metadata payload.
	MaxWorldDataBytes     = 16 << 20
	maxWorldDataNameBytes = 256
)

// WorldDataWrite requests one append for a (world, name) metadata record.
// OperationID is unique within (world, writer, operation_id) and makes retries
// idempotent. PreviousSequence is the previous per-(world,name) sequence, or
// zero for its first write. Version is assigned by the store as a world-wide
// revision incremented by every metadata commit.
type WorldDataWrite struct {
	World            string
	Name             string
	Writer           string
	Epoch            uint64
	OperationID      [16]byte
	PreviousSequence uint64
	Payload          []byte
}

func (write WorldDataWrite) Validate() error {
	if err := validateWorldDataWorld(write.World); err != nil {
		return invalidf("world-data world: %v", err)
	}
	if err := validateWorldDataName(write.Name); err != nil {
		return invalidf("world-data name: %v", err)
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
	if len(write.Payload) == 0 || len(write.Payload) > MaxWorldDataBytes {
		return invalidf("world-data payload must be 1..%d bytes", MaxWorldDataBytes)
	}
	return nil
}

// WorldDataReceipt is the committed identity of one world-data append.
type WorldDataReceipt struct {
	World       string
	Name        string
	Writer      string
	Epoch       uint64
	OperationID [16]byte
	Sequence    uint64
	Version     uint64
	Checksum    [32]byte
}

// WorldData is one committed metadata record and its receipt.
type WorldData struct {
	Write   WorldDataWrite
	Receipt WorldDataReceipt
}

// WorldDataHead is the current head of one (world, name) metadata record.
type WorldDataHead struct {
	World        string
	Name         string
	Sequence     uint64
	Version      uint64
	WrittenEpoch uint64
	Writer       string
	Checksum     [32]byte
}

// WorldHead is the current metadata head of one world across all stored names.
type WorldHead struct {
	World        string
	Version      uint64
	WrittenEpoch uint64
	Writer       string
	Entries      []WorldDataHead
}

// ValidateWorldDataWorld validates a world identifier used by the metadata journal.
func ValidateWorldDataWorld(world string) error { return validateWorldDataWorld(world) }

// ValidateWorldDataIdentity validates one world metadata key.
func ValidateWorldDataIdentity(world, name string) error {
	if err := validateWorldDataWorld(world); err != nil {
		return err
	}
	return validateWorldDataName(name)
}

// ValidateWorldDataName validates a relative metadata name such as level.dat.
func ValidateWorldDataName(name string) error { return validateWorldDataName(name) }

func validateWorldDataWorld(world string) error {
	if err := (region.ID{World: world}).Validate(); err != nil {
		return err
	}
	if len(world) > maxWorldBytes || world == "." || world == ".." {
		return fmt.Errorf("invalid world name for the metadata journal")
	}
	return nil
}

func validateWorldDataName(name string) error {
	if len(name) == 0 || len(name) > maxWorldDataNameBytes {
		return fmt.Errorf("name must be 1..%d bytes", maxWorldDataNameBytes)
	}
	for _, segment := range strings.Split(name, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return fmt.Errorf("name contains an unsafe path segment")
		}
	}
	for _, character := range name {
		if (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z') ||
			(character >= '0' && character <= '9') || character == '_' || character == '-' ||
			character == '.' || character == '/' {
			continue
		}
		return fmt.Errorf("name contains unsupported character %q", character)
	}
	return nil
}

// AppendWorldData commits one world metadata record. The request is validated
// first; a write transaction then runs authorize before reading state. The
// per-(world,name) sequence is checked with PreviousSequence (CAS), the
// world-wide epoch/writer fence rejects stale owners, and replaying the same
// (world, writer, operation_id) with identical contents returns the original
// receipt. Rejections consume no sequence or version.
func (store *Store) AppendWorldData(ctx context.Context, write WorldDataWrite, authorize func() error) (WorldDataReceipt, error) {
	if err := write.Validate(); err != nil {
		return WorldDataReceipt{}, err
	}
	if authorize == nil {
		return WorldDataReceipt{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return WorldDataReceipt{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return WorldDataReceipt{}, err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return WorldDataReceipt{}, errClosed
	}
	var receipt WorldDataReceipt
	err := store.db.Update(func(tx *bolt.Tx) error {
		if err := authorize(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		committed, err := store.appendWorldDataTx(tx, write)
		if err != nil {
			return err
		}
		receipt = committed
		return nil
	})
	if err != nil {
		return WorldDataReceipt{}, err
	}
	return receipt, nil
}

func (store *Store) appendWorldDataTx(tx *bolt.Tx, write WorldDataWrite) (WorldDataReceipt, error) {
	if err := validateSchema(tx); err != nil {
		return WorldDataReceipt{}, err
	}
	entries := tx.Bucket([]byte(bucketWorldDataEntries))
	heads := tx.Bucket([]byte(bucketWorldDataHeads))
	operations := tx.Bucket([]byte(bucketWorldDataOperations))
	worlds := tx.Bucket([]byte(bucketWorldDataWorlds))
	operationKey := encodeWorldDataOperationKey(write.World, write.Writer, write.OperationID)
	if raw := operations.Get(operationKey); raw != nil {
		name, sequence, err := decodeWorldDataOperation(store.id, operationKey, raw)
		if err != nil {
			return WorldDataReceipt{}, err
		}
		entry, err := loadWorldDataEntry(tx, store.id, write.World, name, sequence)
		if err != nil {
			return WorldDataReceipt{}, err
		}
		if entry.Write.Writer != write.Writer || entry.Write.OperationID != write.OperationID {
			return WorldDataReceipt{}, corruptf("world-data operation index points to a different write")
		}
		if !sameWorldDataWrite(entry.Write, write) {
			return WorldDataReceipt{}, fmt.Errorf("%w: world-data operation ID was already committed with different contents", ErrRequestConflict)
		}
		headSequence, exists, err := loadWorldDataHead(heads, store.id, write.World, name)
		if err != nil {
			return WorldDataReceipt{}, err
		}
		if !exists || headSequence < sequence {
			return WorldDataReceipt{}, corruptf("world-data head index is behind committed entry %d", sequence)
		}
		worldIndex, exists, err := loadWorldDataWorld(worlds, store.id, write.World)
		if err != nil {
			return WorldDataReceipt{}, err
		}
		if !exists || worldIndex.Version < entry.Receipt.Version {
			return WorldDataReceipt{}, corruptf("world-data world index is behind committed version %d", entry.Receipt.Version)
		}
		return entry.Receipt, nil
	}
	worldIndex, worldExists, err := loadWorldDataWorld(worlds, store.id, write.World)
	if err != nil {
		return WorldDataReceipt{}, err
	}
	headSequence, headExists, err := loadWorldDataHead(heads, store.id, write.World, write.Name)
	if err != nil {
		return WorldDataReceipt{}, err
	}
	if headExists {
		if !worldExists {
			return WorldDataReceipt{}, corruptf("world-data head exists without a world index")
		}
		if _, err := loadWorldDataEntry(tx, store.id, write.World, write.Name, headSequence); err != nil {
			return WorldDataReceipt{}, err
		}
	}
	if worldExists {
		if write.Epoch < worldIndex.Epoch || write.Epoch == worldIndex.Epoch && write.Writer != worldIndex.Writer {
			return WorldDataReceipt{}, fmt.Errorf("%w: world-data journal is fenced at epoch %d", ErrVersionConflict, worldIndex.Epoch)
		}
	} else if headExists {
		return WorldDataReceipt{}, corruptf("world-data world index is missing for a committed head")
	}
	if write.PreviousSequence != headSequence {
		return WorldDataReceipt{}, fmt.Errorf("%w: world data %s/%s is at sequence %d, request expects %d",
			ErrVersionConflict, write.World, write.Name, headSequence, write.PreviousSequence)
	}
	if headSequence >= math.MaxInt64 {
		return WorldDataReceipt{}, fmt.Errorf("%w: world-data sequence has reached %d", ErrExhausted, int64(math.MaxInt64))
	}
	if worldExists && worldIndex.Version >= math.MaxInt64 {
		return WorldDataReceipt{}, fmt.Errorf("%w: world-data version has reached %d", ErrExhausted, int64(math.MaxInt64))
	}
	sequence := headSequence + 1
	version := worldIndex.Version + 1
	entryKey := encodeWorldDataEntryKey(write.World, write.Name, sequence)
	if entries.Get(entryKey) != nil {
		return WorldDataReceipt{}, corruptf("world-data sequence %d is already occupied for %s/%s", sequence, write.World, write.Name)
	}
	checksum := sha256.Sum256(write.Payload)
	receipt := WorldDataReceipt{
		World: write.World, Name: write.Name, Writer: write.Writer, Epoch: write.Epoch,
		OperationID: write.OperationID, Sequence: sequence, Version: version, Checksum: checksum,
	}
	encoded, err := encodeWorldDataEntry(store.id, WorldData{Write: write, Receipt: receipt})
	if err != nil {
		return WorldDataReceipt{}, err
	}
	if err := entries.Put(entryKey, encoded); err != nil {
		return WorldDataReceipt{}, fmt.Errorf("append world-data entry: %w", err)
	}
	headsKey := encodeWorldDataKey(write.World, write.Name)
	if err := heads.Put(headsKey, encodeIndex(store.id, worldDataHeadDomain, headsKey, sequence)); err != nil {
		return WorldDataReceipt{}, fmt.Errorf("update world-data head: %w", err)
	}
	worldKey := encodeWorldDataWorldKey(write.World)
	if err := worlds.Put(worldKey, encodeWorldDataWorld(store.id, worldKey, worldDataWorld{
		Version: version, Epoch: write.Epoch, Writer: write.Writer})); err != nil {
		return WorldDataReceipt{}, fmt.Errorf("update world-data world index: %w", err)
	}
	if err := operations.Put(operationKey, encodeWorldDataOperation(store.id, operationKey, write.Name, sequence)); err != nil {
		return WorldDataReceipt{}, fmt.Errorf("update world-data operation index: %w", err)
	}
	return receipt, nil
}

func sameWorldDataWrite(a, b WorldDataWrite) bool {
	return a.World == b.World && a.Name == b.Name && a.Writer == b.Writer && a.Epoch == b.Epoch &&
		a.OperationID == b.OperationID && a.PreviousSequence == b.PreviousSequence && bytes.Equal(a.Payload, b.Payload)
}

// ReadWorldData returns the latest committed record for (world,name). An empty
// record is ErrNotFound; damaged state is ErrCorrupt. The returned payload is
// a copy that remains valid after the transaction closes.
func (store *Store) ReadWorldData(ctx context.Context, world, name string, authorize func() error) (WorldData, error) {
	if err := validateWorldDataWorld(world); err != nil {
		return WorldData{}, invalidf("world-data world: %v", err)
	}
	if err := validateWorldDataName(name); err != nil {
		return WorldData{}, invalidf("world-data name: %v", err)
	}
	if authorize == nil {
		return WorldData{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return WorldData{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return WorldData{}, err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return WorldData{}, errClosed
	}
	var record WorldData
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
		heads := tx.Bucket([]byte(bucketWorldDataHeads))
		sequence, exists, err := loadWorldDataHead(heads, store.id, world, name)
		if err != nil {
			return err
		}
		if !exists {
			return ErrNotFound
		}
		loaded, err := loadWorldDataEntry(tx, store.id, world, name, sequence)
		if err != nil {
			return err
		}
		loaded.Write.Payload = bytes.Clone(loaded.Write.Payload)
		record = loaded
		return nil
	})
	if err != nil {
		return WorldData{}, err
	}
	return record, nil
}

// ReadWorldHead returns the current head of every name stored for world, sorted
// by name, plus the world-wide version and latest epoch/writer fence. An empty
// world returns zero version/epoch and no entries.
func (store *Store) ReadWorldHead(ctx context.Context, world string, authorize func() error) (WorldHead, error) {
	if err := validateWorldDataWorld(world); err != nil {
		return WorldHead{}, invalidf("world-data world: %v", err)
	}
	if authorize == nil {
		return WorldHead{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return WorldHead{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return WorldHead{}, err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return WorldHead{}, errClosed
	}
	var head WorldHead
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
		worldIndex, worldExists, err := loadWorldDataWorld(tx.Bucket([]byte(bucketWorldDataWorlds)), store.id, world)
		if err != nil {
			return err
		}
		head = WorldHead{World: world, Version: worldIndex.Version, WrittenEpoch: worldIndex.Epoch, Writer: worldIndex.Writer}
		heads := tx.Bucket([]byte(bucketWorldDataHeads))
		worldKey := encodeWorldDataWorldKey(world)
		cursor := heads.Cursor()
		for key, raw := cursor.Seek(worldKey); key != nil && bytes.HasPrefix(key, worldKey); key, raw = cursor.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			if raw == nil {
				return corruptf("world-data head bucket contains a nested bucket")
			}
			keyWorld, name, err := decodeWorldDataKey(key)
			if err != nil {
				return err
			}
			if keyWorld != world {
				return corruptf("world-data head key points outside world %s", world)
			}
			sequence, err := decodeIndex(raw, store.id, worldDataHeadDomain, key)
			if err != nil {
				return err
			}
			if !worldExists {
				return corruptf("world-data head exists without a world index")
			}
			entry, err := loadWorldDataEntry(tx, store.id, world, name, sequence)
			if err != nil {
				return err
			}
			if entry.Receipt.Version > worldIndex.Version {
				return corruptf("world-data head version %d exceeds world version %d", entry.Receipt.Version, worldIndex.Version)
			}
			head.Entries = append(head.Entries, WorldDataHead{
				World: world, Name: name, Sequence: sequence, Version: entry.Receipt.Version,
				WrittenEpoch: entry.Write.Epoch, Writer: entry.Write.Writer, Checksum: entry.Receipt.Checksum,
			})
		}
		if worldExists && len(head.Entries) == 0 {
			return corruptf("world-data world index has no heads")
		}
		return nil
	})
	if err != nil {
		return WorldHead{}, err
	}
	return head, nil
}

func loadWorldDataHead(bucket *bolt.Bucket, instance [16]byte, world, name string) (uint64, bool, error) {
	if bucket == nil {
		return 0, false, corruptf("world-data head bucket is missing")
	}
	key := encodeWorldDataKey(world, name)
	raw := bucket.Get(key)
	if raw == nil {
		return 0, false, nil
	}
	sequence, err := decodeIndex(raw, instance, worldDataHeadDomain, key)
	if err != nil {
		return 0, false, err
	}
	return sequence, true, nil
}

func loadWorldDataEntry(tx *bolt.Tx, instance [16]byte, world, name string, sequence uint64) (WorldData, error) {
	if sequence == 0 || sequence > math.MaxInt64 {
		return WorldData{}, corruptf("world-data entry sequence %d is invalid", sequence)
	}
	bucket := tx.Bucket([]byte(bucketWorldDataEntries))
	if bucket == nil {
		return WorldData{}, corruptf("world-data entries bucket is missing")
	}
	raw := bucket.Get(encodeWorldDataEntryKey(world, name, sequence))
	if raw == nil {
		return WorldData{}, corruptf("world-data entry for %s/%s sequence %d is missing", world, name, sequence)
	}
	entry, err := decodeWorldDataEntry(instance, world, name, sequence, raw)
	if err != nil {
		return WorldData{}, err
	}
	if entry.Write.PreviousSequence >= sequence {
		return WorldData{}, corruptf("world-data entry %d has an invalid predecessor", sequence)
	}
	return entry, nil
}

func loadWorldDataWorld(bucket *bolt.Bucket, instance [16]byte, world string) (worldDataWorld, bool, error) {
	if bucket == nil {
		return worldDataWorld{}, false, corruptf("world-data world bucket is missing")
	}
	key := encodeWorldDataWorldKey(world)
	raw := bucket.Get(key)
	if raw == nil {
		return worldDataWorld{}, false, nil
	}
	decoded, err := decodeWorldDataWorld(instance, key, raw)
	if err != nil {
		return worldDataWorld{}, false, err
	}
	return decoded, true, nil
}
