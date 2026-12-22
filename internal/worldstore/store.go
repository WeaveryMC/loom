// Package worldstore implements the single-primary authoritative append log for
// chunk writes and full-Region snapshots.
//
// A Store is a synchronous bbolt database. bbolt's exclusive file lock rejects a
// second primary, and each Append or AppendSnapshot is one durable transaction
// that allocates a shared Region-wide sequence, records the chunk pointer or
// complete Region snapshot, and indexes the operation for idempotent retries.
// Chunk writes and snapshots share epoch and writer fencing. NoSync is never
// enabled.
package worldstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"

	"github.com/WeaveryMC/loom/internal/committrace"
	"github.com/WeaveryMC/loom/internal/region"
)

const (
	// MaxPayloadBytes is the largest accepted chunk payload.
	MaxPayloadBytes = 4 << 20

	// RegionShift is log2 of the Region width in chunks. Region coordinates are
	// the arithmetic right shift of chunk coordinates, so negative chunk
	// coordinates round toward negative infinity.
	RegionShift = 3

	maxWorldBytes  = 128
	maxWriterBytes = 64
	dbFileName     = "worldstore.db"
	lockTimeout    = time.Second
	entryFormatV1  = 1
	entryFormat    = 2
)

const (
	bucketMeta                = "meta"
	bucketRegions             = "regions"
	bucketChunks              = "chunks"
	bucketEntries             = "entries"
	bucketOperations          = "operations"
	bucketSnapshotEntries     = "snapshot-entries"
	bucketSnapshotHeads       = "snapshot-heads"
	bucketSnapshotOperations  = "snapshot-operations"
	bucketWorldDataEntries    = "world-data-entries"
	bucketWorldDataHeads      = "world-data-heads"
	bucketWorldDataOperations = "world-data-operations"
	bucketWorldDataWorlds     = "world-data-worlds"

	metaSchemaKey   = "schema"
	metaInstanceKey = "instance"

	schemaMagicV1 = "loom.worldstore.schema.v1"
	schemaMagicV2 = "loom.worldstore.schema.v2"
	schemaMagic   = schemaMagicV2

	entryDomain             = "loom/worldstore/entry/v1\x00"
	regionDomain            = "loom/worldstore/region-index/v1\x00"
	chunkDomain             = "loom/worldstore/chunk-index/v1\x00"
	operationDomain         = "loom/worldstore/operation-index/v1\x00"
	snapshotEntryDomain     = "loom/worldstore/snapshot-entry/v1\x00"
	snapshotHeadDomain      = "loom/worldstore/snapshot-head/v1\x00"
	snapshotOperationDomain = "loom/worldstore/snapshot-operation/v1\x00"
	instanceDomain          = "loom/worldstore/instance/v1\x00"
)

var snapshotBuckets = [...]string{bucketSnapshotEntries, bucketSnapshotHeads, bucketSnapshotOperations}

var worldDataBuckets = [...]string{bucketWorldDataEntries, bucketWorldDataHeads, bucketWorldDataOperations, bucketWorldDataWorlds}

var (
	// ErrInvalid reports a request that violates the worldstore API contract.
	ErrInvalid = errors.New("worldstore: invalid request")
	// ErrRequestConflict reports that an OperationID was already committed with
	// different write or snapshot contents.
	ErrRequestConflict = errors.New("worldstore: operation conflict")
	// ErrVersionConflict reports that PreviousSequence does not match the latest
	// committed sequence for the requested chunk or snapshot.
	ErrVersionConflict = errors.New("worldstore: previous sequence conflict")
	// ErrNotFound reports that a valid store has no committed entry for a chunk
	// or Region snapshot.
	ErrNotFound = errors.New("worldstore: entry not found")
	// ErrCorrupt reports damaged or internally inconsistent persistent state.
	ErrCorrupt = errors.New("worldstore: corrupt store")
	// ErrExhausted reports that a Region has consumed its positive int64 shared
	// sequence space.
	ErrExhausted = errors.New("worldstore: sequence space exhausted")

	errClosed = errors.New("worldstore: store is closed")
)

// ChunkType identifies the kind of payload stored for a chunk. ChunkData is
// zero so existing probe requests and v1 entries decode as CHUNK_DATA.
type ChunkType uint8

const (
	ChunkData ChunkType = iota
	EntityData
	POIData
	chunkTypeEnd
)

func (kind ChunkType) Validate() error {
	if kind >= chunkTypeEnd {
		return invalidf("chunk type %d is not supported", uint8(kind))
	}
	return nil
}

func (kind ChunkType) String() string {
	switch kind {
	case ChunkData:
		return "chunk"
	case EntityData:
		return "entity"
	case POIData:
		return "poi"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(kind))
	}
}

// Chunk identifies one chunk payload in a Region. X and Z are absolute chunk
// coordinates; Region must be the Region containing them.
type Chunk struct {
	Region region.ID
	Type   ChunkType
	X      int32
	Z      int32
}

// Validate checks the Region identity, payload kind, and that Region is the
// chunk's Region using an arithmetic right shift for negative coordinates.
func (chunk Chunk) Validate() error {
	if err := validateRegionID(chunk.Region); err != nil {
		return invalidf("chunk Region: %v", err)
	}
	if err := chunk.Type.Validate(); err != nil {
		return err
	}
	if chunk.Region.X != int(chunk.X>>RegionShift) || chunk.Region.Z != int(chunk.Z>>RegionShift) {
		return invalidf("chunk %d,%d belongs to Region %d,%d", chunk.X, chunk.Z, chunk.X>>RegionShift, chunk.Z>>RegionShift)
	}
	return nil
}

func validateRegionID(id region.ID) error {
	if err := id.Validate(); err != nil {
		return err
	}
	if len(id.World) > maxWorldBytes || id.World == "." || id.World == ".." {
		return errors.New("invalid world name for the journal")
	}
	if int64(id.X) < math.MinInt32 || int64(id.X) > math.MaxInt32 ||
		int64(id.Z) < math.MinInt32 || int64(id.Z) > math.MaxInt32 {
		return errors.New("Region coordinates must fit in int32")
	}
	return nil
}

func validateWriter(writer string) error {
	if len(writer) == 0 || len(writer) > maxWriterBytes {
		return invalidf("writer must be 1..%d bytes", maxWriterBytes)
	}
	return nil
}

func validateEpoch(epoch uint64) error {
	if epoch == 0 || epoch > math.MaxInt64 {
		return invalidf("epoch must be in 1..%d", int64(math.MaxInt64))
	}
	return nil
}

func validateOperationID(operation [16]byte) error {
	if operation == ([16]byte{}) {
		return invalidf("operation ID must be nonzero")
	}
	return nil
}

func validatePreviousSequence(sequence uint64) error {
	if sequence > math.MaxInt64 {
		return invalidf("previous sequence must be at most %d", int64(math.MaxInt64))
	}
	return nil
}

// Write is one requested append. OperationID is unique within the scope
// (Chunk.Region, Writer, OperationID) and makes retries idempotent.
type Write struct {
	Chunk            Chunk
	Writer           string
	Epoch            uint64
	OperationID      [16]byte
	PreviousSequence uint64
	Payload          []byte
}

// Validate checks all write fields, including the positive int64 bounds used by
// the persistent format.
func (write Write) Validate() error {
	if err := write.Chunk.Validate(); err != nil {
		return err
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
	if len(write.Payload) == 0 || len(write.Payload) > MaxPayloadBytes {
		return invalidf("payload must be 1..%d bytes", MaxPayloadBytes)
	}
	return nil
}

// Receipt is the committed identity of one append.
type Receipt struct {
	Sequence uint64
	Checksum [32]byte
}

// Entry is one committed append and its receipt.
type Entry struct {
	Write   Write
	Receipt Receipt
}

// Store is a single-primary authoritative append log for chunk versions and
// full-Region snapshots. All methods are safe for concurrent use; bbolt
// serializes write transactions and reads observe committed snapshots.
type Store struct {
	mu                 sync.RWMutex
	db                 *bolt.DB
	id                 [16]byte
	worldDataRetention int
	closed             bool
}

// Open opens or creates the store in dir. The database always lives at the fixed
// path dir/worldstore.db; Region worlds are never used as filesystem paths.
//
// A new database receives its schema and persistent instance ID in one
// transaction and the directory is synced before Open returns. An existing
// database missing the schema is reported as ErrCorrupt and is never
// reinitialized as empty. A valid legacy chunk journal is upgraded in place with
// empty snapshot buckets after its history is verified. The bbolt exclusive lock
// rejects a second opener.
func Open(dir string) (*Store, error) {
	return openStore(dir, true, DefaultWorldDataRetentionEntries)
}

// OpenExisting never initializes a journal. A paired authority must use it on restart.
func OpenExisting(dir string) (*Store, error) {
	return openStore(dir, false, DefaultWorldDataRetentionEntries)
}

// OpenWithWorldDataRetention opens or creates the store with a bounded
// per-(world,name) retention window for metadata entries and operation indexes.
func OpenWithWorldDataRetention(dir string, retention int) (*Store, error) {
	return openStore(dir, true, retention)
}

// OpenExistingWithWorldDataRetention reopens a store with the requested metadata
// retention window. Already pruned entries are never recreated.
func OpenExistingWithWorldDataRetention(dir string, retention int) (*Store, error) {
	return openStore(dir, false, retention)
}

func openStore(dir string, create bool, retention int) (*Store, error) {
	if err := validateWorldDataRetention(retention); err != nil {
		return nil, err
	}
	if strings.TrimSpace(dir) == "" {
		return nil, invalidf("store directory is required")
	}
	if create {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create worldstore directory: %w", err)
		}
	}
	path := filepath.Join(dir, dbFileName)

	fresh := false
	info, err := os.Lstat(path)
	switch {
	case errors.Is(err, os.ErrNotExist) && create:
		fresh = true
	case err != nil:
		return nil, fmt.Errorf("inspect worldstore database: %w", err)
	case !info.Mode().IsRegular():
		return nil, corruptf("database path %q is not a regular file", path)
	case info.Size() == 0:
		// bbolt would initialize an empty file. Treat it as damaged state
		// instead of silently replacing a truncated database.
		return nil, corruptf("database file %q is empty", path)
	}

	options := &bolt.Options{Timeout: lockTimeout}
	if !fresh {
		options.OpenFile = func(path string, flags int, mode os.FileMode) (*os.File, error) {
			return os.OpenFile(path, flags&^os.O_CREATE, mode)
		}
	}
	db, err := bolt.Open(path, 0o600, options)
	if err != nil {
		if errors.Is(err, bolt.ErrTimeout) {
			return nil, fmt.Errorf("worldstore is already open by another primary: %w", err)
		}
		if !fresh {
			return nil, errors.Join(ErrCorrupt, fmt.Errorf("open worldstore database: %w", err))
		}
		return nil, fmt.Errorf("open worldstore database: %w", err)
	}

	if fresh {
		created, err := initializeIfEmpty(db)
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		if created {
			if err := syncDirectory(dir); err != nil {
				_ = db.Close()
				return nil, fmt.Errorf("sync worldstore directory: %w", err)
			}
		}
	}

	id, err := readIdentity(db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := ensureSnapshotBuckets(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := ensureWorldDataBuckets(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := ensureWorldDataMetadata(db, id); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := ensureSchemaVersion(db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db, id: id, worldDataRetention: retention}, nil
}

// Close releases the database and its exclusive lock. It is idempotent.
func (store *Store) Close() error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.closed {
		return nil
	}
	store.closed = true
	return store.db.Close()
}

// ID returns the persistent UUID-style instance ID created with the database.
// It is suitable for binding durable authorization metadata to this store.
func (store *Store) ID() [16]byte {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.id
}

// Append commits write to the log.
//
// The request is validated first. A write transaction is then acquired and the
// non-nil authorize callback is invoked before any state is read. authorize is
// expected to check context and lease TTL. Inside the same transaction Append
// deduplicates the operation, checks the chunk's previous sequence, and appends
// one Region-wide sequence together with the receipt, chunk pointer, Region
// pointer, and operation index.
//
// Replaying an identical write in the same (Region, Writer, OperationID) scope
// returns the original receipt. Reusing the scope with different epoch,
// coordinates, previous sequence, or payload returns ErrRequestConflict. A stale
// PreviousSequence returns ErrVersionConflict. Rejections consume no sequence;
// an interrupted commit or delivery of its receipt may leave an unknown outcome.
func (store *Store) Append(ctx context.Context, write Write, authorize func() error) (Receipt, error) {
	if err := write.Validate(); err != nil {
		return Receipt{}, err
	}
	if authorize == nil {
		return Receipt{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return Receipt{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}

	trace := committrace.From(ctx)
	muStarted := time.Now()
	store.mu.RLock()
	trace.RecordSince("store_mu_wait", muStarted)
	defer store.mu.RUnlock()
	if store.closed {
		return Receipt{}, errClosed
	}

	var receipt Receipt
	updateStarted := time.Now()
	var callbackEnded time.Time
	err := store.db.Update(func(tx *bolt.Tx) error {
		trace.RecordSince("bbolt_tx_start_wait", updateStarted)
		authorizeStarted := time.Now()
		if err := authorize(); err != nil {
			return err
		}
		trace.RecordSince("authorize", authorizeStarted)
		if err := ctx.Err(); err != nil {
			return err
		}
		appendStarted := time.Now()
		committed, err := store.appendTx(tx, write)
		trace.RecordSince("append_tx", appendStarted)
		if err != nil {
			return err
		}
		receipt = committed
		callbackEnded = time.Now()
		return nil
	})
	trace.RecordSince("bbolt_update_total", updateStarted)
	if !callbackEnded.IsZero() {
		trace.RecordSince("bbolt_commit_tail", callbackEnded)
	}
	if err != nil {
		return Receipt{}, err
	}
	return receipt, nil
}

// Latest returns the latest committed entry for chunk. The read runs in a bbolt
// view transaction after authorize succeeds, and the returned payload is a copy
// that remains valid after the transaction closes.
//
// ErrNotFound means a valid store has no entry for the chunk. Damaged schema,
// index, or entry state is ErrCorrupt.
func (store *Store) Latest(ctx context.Context, chunk Chunk, authorize func() error) (Entry, error) {
	if err := chunk.Validate(); err != nil {
		return Entry{}, err
	}
	if authorize == nil {
		return Entry{}, invalidf("authorize callback is required")
	}
	if ctx == nil {
		return Entry{}, invalidf("context is required")
	}
	if err := ctx.Err(); err != nil {
		return Entry{}, err
	}

	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.closed {
		return Entry{}, errClosed
	}

	var entry Entry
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
		regionSequence, regionExists, err := loadRegionIndex(regions, store.id, chunk.Region)
		if err != nil {
			return err
		}
		chunkSequence, chunkExists, err := loadChunkIndex(chunks, store.id, chunk)
		if err != nil {
			return err
		}
		if !chunkExists {
			return ErrNotFound
		}
		if !regionExists || regionSequence < chunkSequence {
			return corruptf("chunk sequence %d exceeds Region sequence %d", chunkSequence, regionSequence)
		}
		loaded, err := loadEntry(tx, store.id, chunk.Region, chunkSequence, &chunk)
		if err != nil {
			return err
		}
		loaded.Write.Payload = bytes.Clone(loaded.Write.Payload)
		entry = loaded
		return nil
	})
	if err != nil {
		return Entry{}, err
	}
	return entry, nil
}

// appendTx performs the stateful append in the caller's write transaction.
func (store *Store) appendTx(tx *bolt.Tx, write Write) (Receipt, error) {
	if err := validateSchema(tx); err != nil {
		return Receipt{}, err
	}
	regions := tx.Bucket([]byte(bucketRegions))
	chunks := tx.Bucket([]byte(bucketChunks))
	entries := tx.Bucket([]byte(bucketEntries))
	operations := tx.Bucket([]byte(bucketOperations))

	regionKey := encodeRegionKey(write.Chunk.Region)
	chunkKey := encodeChunkKey(write.Chunk)
	operationKey := encodeOperationKey(write.Chunk.Region, write.Writer, write.OperationID)

	if raw := operations.Get(operationKey); raw != nil {
		sequence, err := decodeIndex(raw, store.id, operationDomain, operationKey)
		if err != nil {
			return Receipt{}, err
		}
		entry, err := loadEntry(tx, store.id, write.Chunk.Region, sequence, nil)
		if err != nil {
			return Receipt{}, err
		}
		if entry.Write.Writer != write.Writer || entry.Write.OperationID != write.OperationID {
			return Receipt{}, corruptf("operation index points to a different write")
		}
		if !sameWrite(entry.Write, write) {
			return Receipt{}, fmt.Errorf("%w: operation ID was already committed with different contents", ErrRequestConflict)
		}
		if err := checkRegionAtLeast(regions, store.id, write.Chunk.Region, sequence); err != nil {
			return Receipt{}, err
		}
		if err := checkChunkAtLeast(chunks, store.id, write.Chunk, sequence); err != nil {
			return Receipt{}, err
		}
		return entry.Receipt, nil
	}

	regionSequence, regionExists, err := loadRegionIndex(regions, store.id, write.Chunk.Region)
	if err != nil {
		return Receipt{}, err
	}
	chunkSequence, chunkExists, err := loadChunkIndex(chunks, store.id, write.Chunk)
	if err != nil {
		return Receipt{}, err
	}
	if chunkExists {
		if !regionExists || regionSequence < chunkSequence {
			return Receipt{}, corruptf("chunk sequence %d exceeds Region sequence %d", chunkSequence, regionSequence)
		}
		if _, err := loadEntry(tx, store.id, write.Chunk.Region, chunkSequence, &write.Chunk); err != nil {
			return Receipt{}, err
		}
	}
	if regionExists {
		head, err := loadRegionHead(tx, store.id, write.Chunk.Region, regionSequence)
		if err != nil {
			return Receipt{}, err
		}
		if write.Epoch < head.Epoch || write.Epoch == head.Epoch && write.Writer != head.Writer {
			return Receipt{}, fmt.Errorf("%w: Region journal is fenced at epoch %d", ErrVersionConflict, head.Epoch)
		}
	}
	if write.PreviousSequence != chunkSequence {
		return Receipt{}, fmt.Errorf("%w: chunk is at sequence %d, request expects %d", ErrVersionConflict, chunkSequence, write.PreviousSequence)
	}
	if regionSequence >= math.MaxInt64 {
		return Receipt{}, fmt.Errorf("%w: Region sequence has reached %d", ErrExhausted, int64(math.MaxInt64))
	}
	sequence := regionSequence + 1

	entryKey := encodeEntryKey(regionKey, sequence)
	if entries.Get(entryKey) != nil || tx.Bucket([]byte(bucketSnapshotEntries)).Get(entryKey) != nil {
		return Receipt{}, corruptf("Region sequence %d is already occupied", sequence)
	}
	checksum := sha256.Sum256(write.Payload)
	entry := Entry{
		Write:   write,
		Receipt: Receipt{Sequence: sequence, Checksum: checksum},
	}
	encoded, err := encodeEntry(store.id, entry)
	if err != nil {
		return Receipt{}, err
	}
	if err := entries.Put(entryKey, encoded); err != nil {
		return Receipt{}, fmt.Errorf("append entry: %w", err)
	}
	if err := chunks.Put(chunkKey, encodeIndex(store.id, chunkDomain, chunkKey, sequence)); err != nil {
		return Receipt{}, fmt.Errorf("update chunk index: %w", err)
	}
	if err := regions.Put(regionKey, encodeIndex(store.id, regionDomain, regionKey, sequence)); err != nil {
		return Receipt{}, fmt.Errorf("update Region index: %w", err)
	}
	if err := operations.Put(operationKey, encodeIndex(store.id, operationDomain, operationKey, sequence)); err != nil {
		return Receipt{}, fmt.Errorf("update operation index: %w", err)
	}
	return entry.Receipt, nil
}

func sameWrite(a, b Write) bool {
	return a.Chunk == b.Chunk &&
		a.Writer == b.Writer &&
		a.Epoch == b.Epoch &&
		a.OperationID == b.OperationID &&
		a.PreviousSequence == b.PreviousSequence &&
		bytes.Equal(a.Payload, b.Payload)
}

func checkRegionAtLeast(bucket *bolt.Bucket, instanceID [16]byte, id region.ID, minimum uint64) error {
	sequence, exists, err := loadRegionIndex(bucket, instanceID, id)
	if err != nil {
		return err
	}
	if !exists {
		return corruptf("Region index is missing for a committed operation")
	}
	if sequence < minimum {
		return corruptf("Region sequence %d is behind committed entry %d", sequence, minimum)
	}
	return nil
}

func checkChunkAtLeast(bucket *bolt.Bucket, instanceID [16]byte, chunk Chunk, minimum uint64) error {
	sequence, exists, err := loadChunkIndex(bucket, instanceID, chunk)
	if err != nil {
		return err
	}
	if !exists {
		return corruptf("chunk index is missing for a committed operation")
	}
	if sequence < minimum {
		return corruptf("chunk sequence %d is behind committed entry %d", sequence, minimum)
	}
	return nil
}

func loadRegionIndex(bucket *bolt.Bucket, instanceID [16]byte, id region.ID) (uint64, bool, error) {
	key := encodeRegionKey(id)
	raw := bucket.Get(key)
	if raw == nil {
		return 0, false, nil
	}
	sequence, err := decodeIndex(raw, instanceID, regionDomain, key)
	if err != nil {
		return 0, false, err
	}
	return sequence, true, nil
}

func loadChunkIndex(bucket *bolt.Bucket, instanceID [16]byte, chunk Chunk) (uint64, bool, error) {
	key := encodeChunkKey(chunk)
	raw := bucket.Get(key)
	if raw == nil {
		return 0, false, nil
	}
	sequence, err := decodeIndex(raw, instanceID, chunkDomain, key)
	if err != nil {
		return 0, false, err
	}
	return sequence, true, nil
}

func loadEntry(tx *bolt.Tx, instanceID [16]byte, id region.ID, sequence uint64, expectedChunk *Chunk) (Entry, error) {
	if sequence == 0 || sequence > math.MaxInt64 {
		return Entry{}, corruptf("entry sequence %d is invalid", sequence)
	}
	bucket := tx.Bucket([]byte(bucketEntries))
	if bucket == nil {
		return Entry{}, corruptf("entries bucket is missing")
	}
	raw := bucket.Get(encodeEntryKey(encodeRegionKey(id), sequence))
	if raw == nil {
		return Entry{}, corruptf("entry for Region sequence %d is missing", sequence)
	}
	return decodeEntry(instanceID, id, sequence, raw, expectedChunk)
}

func initializeIfEmpty(db *bolt.DB) (bool, error) {
	id, err := newInstanceID()
	if err != nil {
		return false, err
	}
	created := false
	err = db.Update(func(tx *bolt.Tx) error {
		if key, _ := tx.Cursor().First(); key != nil {
			return nil
		}
		created = true
		for _, name := range []string{
			bucketMeta, bucketRegions, bucketChunks, bucketEntries, bucketOperations,
			bucketSnapshotEntries, bucketSnapshotHeads, bucketSnapshotOperations,
			bucketWorldDataEntries, bucketWorldDataHeads, bucketWorldDataOperations, bucketWorldDataWorlds,
		} {
			if _, err := tx.CreateBucket([]byte(name)); err != nil {
				return fmt.Errorf("create bucket %q: %w", name, err)
			}
		}
		meta := tx.Bucket([]byte(bucketMeta))
		if meta == nil {
			return corruptf("meta bucket was not created")
		}
		if err := meta.Put([]byte(metaSchemaKey), []byte(schemaMagic)); err != nil {
			return fmt.Errorf("write schema marker: %w", err)
		}
		if err := meta.Put([]byte(metaInstanceKey), encodeInstance(id)); err != nil {
			return fmt.Errorf("write instance ID: %w", err)
		}
		if err := meta.Put([]byte(metaWorldDataFeatureKey), encodeWorldDataFeature(id, worldDataFeature{
			Format: worldDataFeatureFormat})); err != nil {
			return fmt.Errorf("write world-data feature marker: %w", err)
		}
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("initialize worldstore database: %w", err)
	}
	return created, nil
}

func readIdentity(db *bolt.DB) ([16]byte, error) {
	var id [16]byte
	err := db.View(func(tx *bolt.Tx) error {
		schema, err := schemaMagicOf(tx)
		if err != nil {
			return err
		}
		if err := validateBaseBuckets(tx); err != nil {
			return err
		}
		loaded, err := decodeInstance(tx.Bucket([]byte(bucketMeta)).Get([]byte(metaInstanceKey)))
		if err != nil {
			return err
		}
		id = loaded
		return verifyJournal(tx, loaded, schema)
	})
	return id, err
}

// ensureSnapshotBuckets upgrades a valid legacy chunk journal in place. A
// database that has only some snapshot buckets is damaged and is never repaired
// silently.
func ensureSnapshotBuckets(db *bolt.DB) error {
	var missing []string
	err := db.View(func(tx *bolt.Tx) error {
		for _, name := range snapshotBuckets {
			if tx.Bucket([]byte(name)) == nil {
				missing = append(missing, name)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("inspect snapshot journal buckets: %w", err)
	}
	if len(missing) == 0 {
		return nil
	}
	if len(missing) != len(snapshotBuckets) {
		return corruptf("snapshot journal buckets are incomplete")
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range missing {
			if _, err := tx.CreateBucket([]byte(name)); err != nil {
				return fmt.Errorf("create bucket %q: %w", name, err)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("prepare snapshot journal buckets: %w", err)
	}
	return nil
}

// ensureWorldDataBuckets upgrades a valid journal in place with empty
// world-data buckets. A database with only some world-data buckets is damaged
// and is never repaired silently.
func ensureWorldDataBuckets(db *bolt.DB) error {
	var missing []string
	err := db.View(func(tx *bolt.Tx) error {
		for _, name := range worldDataBuckets {
			if tx.Bucket([]byte(name)) == nil {
				missing = append(missing, name)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("inspect world-data buckets: %w", err)
	}
	if len(missing) == 0 {
		return nil
	}
	if len(missing) != len(worldDataBuckets) {
		return corruptf("world-data buckets are incomplete")
	}
	err = db.Update(func(tx *bolt.Tx) error {
		for _, name := range missing {
			if _, err := tx.CreateBucket([]byte(name)); err != nil {
				return fmt.Errorf("create bucket %q: %w", name, err)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("prepare world-data buckets: %w", err)
	}
	return nil
}

func schemaMagicOf(tx *bolt.Tx) (string, error) {
	meta := tx.Bucket([]byte(bucketMeta))
	if meta == nil {
		return "", corruptf("meta bucket is missing")
	}
	raw := meta.Get([]byte(metaSchemaKey))
	switch string(raw) {
	case schemaMagicV1, schemaMagicV2:
		return string(raw), nil
	default:
		return "", corruptf("schema marker is missing or invalid")
	}
}

func validateBaseBuckets(tx *bolt.Tx) error {
	for _, name := range []string{bucketRegions, bucketChunks, bucketEntries, bucketOperations} {
		if tx.Bucket([]byte(name)) == nil {
			return corruptf("bucket %q is missing", name)
		}
	}
	return nil
}

// validateBaseSchema requires the current schema version for all operations
// after Open has completed the v1 -> v2 upgrade.
func validateBaseSchema(tx *bolt.Tx) error {
	schema, err := schemaMagicOf(tx)
	if err != nil {
		return err
	}
	if schema != schemaMagicV2 {
		return corruptf("schema marker is not at the supported current version")
	}
	return validateBaseBuckets(tx)
}

// ensureSchemaVersion upgrades a verified v1 journal to the current schema.
// Older binaries require the v1 marker and therefore fail closed on a v2 store.
func ensureSchemaVersion(db *bolt.DB) error {
	return db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte(bucketMeta))
		if meta == nil {
			return corruptf("meta bucket is missing")
		}
		raw := meta.Get([]byte(metaSchemaKey))
		switch string(raw) {
		case schemaMagicV2:
			return nil
		case schemaMagicV1:
			if err := meta.Put([]byte(metaSchemaKey), []byte(schemaMagicV2)); err != nil {
				return fmt.Errorf("upgrade schema marker: %w", err)
			}
			return nil
		default:
			return corruptf("schema marker is missing or invalid")
		}
	})
}

func validateSchema(tx *bolt.Tx) error {
	if err := validateBaseSchema(tx); err != nil {
		return err
	}
	for _, name := range snapshotBuckets {
		if tx.Bucket([]byte(name)) == nil {
			return corruptf("bucket %q is missing", name)
		}
	}
	for _, name := range worldDataBuckets {
		if tx.Bucket([]byte(name)) == nil {
			return corruptf("bucket %q is missing", name)
		}
	}
	return nil
}

func newInstanceID() ([16]byte, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return id, fmt.Errorf("generate worldstore instance ID: %w", err)
	}
	if id == ([16]byte{}) {
		return id, errors.New("generated a zero worldstore instance ID")
	}
	// UUID version 4 and RFC 4122 variant.
	id[6] = (id[6] & 0x0f) | 0x40
	id[8] = (id[8] & 0x3f) | 0x80
	return id, nil
}

func encodeInstance(id [16]byte) []byte {
	digest := instanceDigest(id)
	encoded := make([]byte, 16+sha256.Size)
	copy(encoded, id[:])
	copy(encoded[16:], digest[:])
	return encoded
}

func decodeInstance(raw []byte) ([16]byte, error) {
	var id [16]byte
	if len(raw) != 16+sha256.Size {
		return id, corruptf("instance ID is missing or truncated")
	}
	copy(id[:], raw[:16])
	if id == ([16]byte{}) {
		return id, corruptf("instance ID is zero")
	}
	digest := instanceDigest(id)
	if subtle.ConstantTimeCompare(raw[16:], digest[:]) != 1 {
		return id, corruptf("instance ID checksum mismatch")
	}
	return id, nil
}

func instanceDigest(id [16]byte) [32]byte {
	hash := sha256.New()
	_, _ = hash.Write([]byte(instanceDomain))
	_, _ = hash.Write(id[:])
	var digest [32]byte
	copy(digest[:], hash.Sum(nil))
	return digest
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return err
	}
	return directory.Close()
}

func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

func corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrCorrupt}, args...)...)
}
