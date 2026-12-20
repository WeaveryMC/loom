// Package session persists player-only ownership and handoffs independently of Region data.
package session

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"sync"

	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
)

const (
	MaxSnapshotBytes = 16 * 1024 * 1024
	formatVersion    = 1
	maxEpoch         = math.MaxInt64
)

var (
	ErrInvalidRequest = errors.New("invalid player session request")
	ErrNotFound       = errors.New("player session not found")
	ErrConflict       = errors.New("player session conflict")
	ErrPermission     = errors.New("player session permission denied")
	ErrClosed         = errors.New("player session store is closed")
)

// State is the durable player handoff lifecycle.
type State string

const (
	Active      State = "ACTIVE"
	Sealing     State = "SEALING"
	Sealed      State = "SEALED"
	TargetReady State = "TARGET_READY"
	Committed   State = "COMMITTED"

	ACTIVE       = Active
	SEALING      = Sealing
	SEALED       = Sealed
	TARGET_READY = TargetReady
	COMMITTED    = Committed
)

// Record is the complete persisted routing and handoff record.
type Record struct {
	FormatVersion       uint64 `json:"format_version"`
	PlayerUUID          string `json:"player_uuid"`
	SessionEpoch        uint64 `json:"session_epoch"`
	OwnerNodeID         string `json:"owner_node_id"`
	State               State  `json:"state"`
	SourceNodeID        string `json:"source_node_id"`
	TargetNodeID        string `json:"target_node_id"`
	TransferID          string `json:"transfer_id"`
	TransferSourceEpoch uint64 `json:"transfer_source_epoch"`
	SnapshotChecksum    string `json:"snapshot_checksum"`
	SnapshotSize        int64  `json:"snapshot_size"`
	TransferSent        bool   `json:"transfer_sent"`
}

var (
	nodeIDPattern            = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	recordsBucket            = []byte("records")
	snapshotBucket           = []byte("snapshots")
	playerDataBucket         = []byte("player_data")
	playerDataSnapshotBucket = []byte("player_data_snapshots")
)

// PlayerDataRecord is the latest replicated player snapshot metadata. It is
// independent of the player-session handoff state machine so an active node
// can publish progress before a failure and a takeover node can read it.
type PlayerDataRecord struct {
	FormatVersion    uint64 `json:"format_version"`
	PlayerUUID       string `json:"player_uuid"`
	Version          uint64 `json:"version"`
	SourceNodeID     string `json:"source_node_id"`
	SnapshotChecksum string `json:"snapshot_checksum"`
	SnapshotSize     int64  `json:"snapshot_size"`
}

// Store owns one bbolt file. mu excludes Close from every transaction.
type Store struct {
	mu sync.RWMutex
	db *bolt.DB
}

// Open opens or creates root/sessions.db and both independent buckets.
func Open(root string) (*Store, error) {
	if root == "" {
		return nil, fmt.Errorf("%w: store root is required", ErrInvalidRequest)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create player session store: %w", err)
	}
	db, err := bolt.Open(filepath.Join(root, "sessions.db"), 0o600, nil)
	if err != nil {
		return nil, fmt.Errorf("open player session store: %w", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{recordsBucket, snapshotBucket, playerDataBucket, playerDataSnapshotBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize player session store: %w", err)
	}
	return &Store{db: db}, nil
}

// PutPlayerData stores a complete latest player snapshot and increments its
// monotonic replication version.
func (store *Store) PutPlayerData(ctx context.Context, nodeID, playerUUID string, snapshot []byte, checksum string) (PlayerDataRecord, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return PlayerDataRecord{}, err
	}
	if len(snapshot) == 0 || len(snapshot) > MaxSnapshotBytes || !validLowerHex(checksum, 64) {
		return PlayerDataRecord{}, ErrInvalidRequest
	}
	sum := sha256.Sum256(snapshot)
	if hex.EncodeToString(sum[:]) != checksum {
		return PlayerDataRecord{}, ErrInvalidRequest
	}
	var result PlayerDataRecord
	err := store.withTx(ctx, true, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		current, found, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		version := uint64(1)
		if found {
			if current.Version == maxEpoch {
				return ErrConflict
			}
			version = current.Version + 1
		}
		next := PlayerDataRecord{
			FormatVersion: formatVersion, PlayerUUID: playerUUID, Version: version,
			SourceNodeID: nodeID, SnapshotChecksum: checksum, SnapshotSize: int64(len(snapshot)),
		}
		if err := next.validate(); err != nil {
			return err
		}
		if err := tx.Bucket(playerDataSnapshotBucket).Put(key, snapshot); err != nil {
			return err
		}
		encoded, err := json.Marshal(next)
		if err != nil {
			return err
		}
		if err := tx.Bucket(playerDataBucket).Put(key, encoded); err != nil {
			return err
		}
		result = next
		return nil
	})
	if err != nil {
		return PlayerDataRecord{}, err
	}
	return result, nil
}

// GetPlayerData returns the latest replicated player snapshot after verifying
// its stored size and SHA-256 checksum.
func (store *Store) GetPlayerData(ctx context.Context, nodeID, playerUUID string) (PlayerDataRecord, []byte, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return PlayerDataRecord{}, nil, err
	}
	var result PlayerDataRecord
	var snapshot []byte
	err := store.withTx(ctx, false, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		current, found, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		stored := tx.Bucket(playerDataSnapshotBucket).Get(key)
		if stored == nil || int64(len(stored)) != current.SnapshotSize {
			return errors.New("player data snapshot is missing or has the wrong size")
		}
		sum := sha256.Sum256(stored)
		if hex.EncodeToString(sum[:]) != current.SnapshotChecksum {
			return errors.New("player data snapshot checksum mismatch")
		}
		result = current
		snapshot = bytes.Clone(stored)
		return nil
	})
	if err != nil {
		return PlayerDataRecord{}, nil, err
	}
	return result, snapshot, nil
}

func loadPlayerDataRecord(bucket *bolt.Bucket, key []byte) (PlayerDataRecord, bool, error) {
	encoded := bucket.Get(key)
	if encoded == nil {
		return PlayerDataRecord{}, false, nil
	}
	var current PlayerDataRecord
	if err := json.Unmarshal(encoded, &current); err != nil {
		return PlayerDataRecord{}, false, fmt.Errorf("decode player data record: %w", err)
	}
	if current.PlayerUUID != string(key) {
		return PlayerDataRecord{}, false, errors.New("player data record key mismatch")
	}
	if err := current.validate(); err != nil {
		return PlayerDataRecord{}, false, err
	}
	return current, true, nil
}

func (record PlayerDataRecord) validate() error {
	if record.FormatVersion != formatVersion || !validNodeID(record.SourceNodeID) ||
		!validEpoch(record.Version) || !validLowerHex(record.SnapshotChecksum, 64) ||
		record.SnapshotSize < 1 || record.SnapshotSize > MaxSnapshotBytes {
		return errors.New("invalid player data record")
	}
	parsed, err := uuid.Parse(record.PlayerUUID)
	if err != nil || parsed.String() != record.PlayerUUID {
		return errors.New("invalid player data record UUID")
	}
	return nil
}

// Close waits for active transactions and is idempotent.
func (store *Store) Close() error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.db == nil {
		return nil
	}
	err := store.db.Close()
	store.db = nil
	return err
}

func (store *Store) Acquire(ctx context.Context, nodeID, playerUUID string) (Record, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return Record{}, err
	}
	return store.update(ctx, playerUUID, func(current Record, found bool, _ *bolt.Bucket, _ []byte) (Record, bool, error) {
		if found {
			if current.State == Active && current.OwnerNodeID == nodeID {
				return current, false, nil
			}
			return Record{}, false, ErrConflict
		}
		return Record{FormatVersion: formatVersion, PlayerUUID: playerUUID, SessionEpoch: 1, OwnerNodeID: nodeID, State: Active}, true, nil
	})
}

func (store *Store) Query(ctx context.Context, nodeID, playerUUID string) (Record, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return Record{}, err
	}
	var result Record
	err := store.withTx(ctx, false, func(tx *bolt.Tx) error {
		current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		result = current
		return nil
	})
	if err != nil {
		return Record{}, err
	}
	return result, nil
}

func (store *Store) Begin(ctx context.Context, nodeID, playerUUID string, expectedEpoch uint64, targetNodeID, transferID string) (Record, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil || !validNodeID(targetNodeID) || targetNodeID == nodeID ||
		!validEpoch(expectedEpoch) || !validLowerHex(transferID, 32) {
		return Record{}, ErrInvalidRequest
	}
	return store.update(ctx, playerUUID, func(current Record, found bool, snapshots *bolt.Bucket, key []byte) (Record, bool, error) {
		if !found {
			return Record{}, false, ErrNotFound
		}
		if current.TransferID == transferID {
			if current.SourceNodeID != nodeID {
				return Record{}, false, ErrPermission
			}
			if current.TargetNodeID != targetNodeID || current.TransferSourceEpoch != expectedEpoch {
				return Record{}, false, ErrConflict
			}
			return current, false, nil
		}
		if current.State == Active && current.OwnerNodeID != nodeID {
			if current.SessionEpoch != expectedEpoch {
				return Record{}, false, ErrConflict
			}
			return Record{}, false, ErrPermission
		}
		if current.State != Active || current.OwnerNodeID != nodeID || current.SessionEpoch != expectedEpoch || expectedEpoch == maxEpoch {
			return Record{}, false, ErrConflict
		}
		next := current
		next.State = Sealing
		next.SourceNodeID = nodeID
		next.TargetNodeID = targetNodeID
		next.TransferID = transferID
		next.TransferSourceEpoch = expectedEpoch
		next.SnapshotChecksum = ""
		next.SnapshotSize = 0
		next.TransferSent = false
		if err := snapshots.Delete(key); err != nil {
			return Record{}, false, err
		}
		return next, true, nil
	})
}

func (store *Store) Seal(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, snapshot []byte, checksum string) (Record, error) {
	if err := validateTransition(nodeID, playerUUID, transferID, expectedEpoch, checksum); err != nil ||
		len(snapshot) == 0 || len(snapshot) > MaxSnapshotBytes {
		return Record{}, ErrInvalidRequest
	}
	sum := sha256.Sum256(snapshot)
	if hex.EncodeToString(sum[:]) != checksum {
		return Record{}, ErrInvalidRequest
	}
	return store.update(ctx, playerUUID, func(current Record, found bool, snapshots *bolt.Bucket, key []byte) (Record, bool, error) {
		if !found {
			return Record{}, false, ErrNotFound
		}
		if current.TransferID != transferID {
			return Record{}, false, ErrConflict
		}
		if current.SourceNodeID != nodeID {
			return Record{}, false, ErrPermission
		}
		if current.TransferSourceEpoch != expectedEpoch || expectedEpoch == maxEpoch {
			return Record{}, false, ErrConflict
		}
		if current.State == Sealing {
			if current.SessionEpoch != expectedEpoch {
				return Record{}, false, ErrConflict
			}
			next := current
			next.State = Sealed
			next.SessionEpoch = expectedEpoch + 1
			next.OwnerNodeID = ""
			next.SnapshotChecksum = checksum
			next.SnapshotSize = int64(len(snapshot))
			if err := snapshots.Put(key, snapshot); err != nil {
				return Record{}, false, err
			}
			return next, true, nil
		}
		switch current.State {
		case Sealed, TargetReady, Committed, Active:
			if current.SessionEpoch != expectedEpoch+1 || current.SnapshotChecksum != checksum || current.SnapshotSize != int64(len(snapshot)) {
				return Record{}, false, ErrConflict
			}
			return current, false, nil
		default:
			return Record{}, false, ErrConflict
		}
	})
}

func (store *Store) TargetReady(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (Record, error) {
	if err := validateTransition(nodeID, playerUUID, transferID, expectedEpoch, checksum); err != nil {
		return Record{}, err
	}
	return store.update(ctx, playerUUID, func(current Record, found bool, _ *bolt.Bucket, _ []byte) (Record, bool, error) {
		if !found {
			return Record{}, false, ErrNotFound
		}
		if err := requireTransition(current, nodeID, current.TargetNodeID, transferID, expectedEpoch, checksum); err != nil {
			return Record{}, false, err
		}
		switch current.State {
		case Sealed:
			next := current
			next.State = TargetReady
			return next, true, nil
		case TargetReady, Committed, Active:
			return current, false, nil
		default:
			return Record{}, false, ErrConflict
		}
	})
}

func (store *Store) Commit(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (Record, error) {
	if err := validateTransition(nodeID, playerUUID, transferID, expectedEpoch, checksum); err != nil {
		return Record{}, err
	}
	return store.update(ctx, playerUUID, func(current Record, found bool, _ *bolt.Bucket, _ []byte) (Record, bool, error) {
		if !found {
			return Record{}, false, ErrNotFound
		}
		if err := requireTransition(current, nodeID, current.SourceNodeID, transferID, expectedEpoch, checksum); err != nil {
			return Record{}, false, err
		}
		switch current.State {
		case TargetReady:
			next := current
			next.State = Committed
			next.OwnerNodeID = current.TargetNodeID
			return next, true, nil
		case Committed, Active:
			return current, false, nil
		default:
			return Record{}, false, ErrConflict
		}
	})
}

func (store *Store) PrepareJoin(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (Record, []byte, bool, error) {
	return store.PrepareJoinWithIntent(ctx, nodeID, playerUUID, transferID, expectedEpoch, checksum, true)
}

// PrepareJoinWithIntent admits a real transfer, or a post-send ordinary LOGIN recovery.
func (store *Store) PrepareJoinWithIntent(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string, transferredIntent bool) (Record, []byte, bool, error) {
	if err := validateTransition(nodeID, playerUUID, transferID, expectedEpoch, checksum); err != nil {
		return Record{}, nil, false, err
	}
	var result Record
	var snapshot []byte
	var restore bool
	err := store.withTx(ctx, false, func(tx *bolt.Tx) error {
		current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		if err := requireTransition(current, nodeID, current.TargetNodeID, transferID, expectedEpoch, checksum); err != nil {
			return err
		}
		result = current
		switch current.State {
		case Active:
			return nil
		case Sealed, TargetReady:
			if !transferredIntent {
				return ErrPermission
			}
			restore = true
		case Committed:
			if !transferredIntent && !current.TransferSent {
				return ErrPermission
			}
			restore = true
		default:
			return ErrConflict
		}
		stored := tx.Bucket(snapshotBucket).Get([]byte(playerUUID))
		if stored == nil || int64(len(stored)) != current.SnapshotSize {
			return errors.New("player session snapshot is missing or has the wrong size")
		}
		sum := sha256.Sum256(stored)
		if hex.EncodeToString(sum[:]) != current.SnapshotChecksum {
			return errors.New("player session snapshot checksum mismatch")
		}
		snapshot = bytes.Clone(stored)
		return nil
	})
	if err != nil {
		return Record{}, nil, false, err
	}
	return result, snapshot, restore, nil
}

// MarkTransferSent records the source's post-Connection.send event without moving ownership.
func (store *Store) MarkTransferSent(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (Record, error) {
	if err := validateTransition(nodeID, playerUUID, transferID, expectedEpoch, checksum); err != nil {
		return Record{}, err
	}
	return store.update(ctx, playerUUID, func(current Record, found bool, _ *bolt.Bucket, _ []byte) (Record, bool, error) {
		if !found {
			return Record{}, false, ErrNotFound
		}
		if err := requireTransition(current, nodeID, current.SourceNodeID, transferID, expectedEpoch, checksum); err != nil {
			return Record{}, false, err
		}
		if current.State != Committed && current.State != Active {
			return Record{}, false, ErrConflict
		}
		if current.TransferSent {
			return current, false, nil
		}
		next := current
		next.TransferSent = true
		return next, true, nil
	})
}

func (store *Store) JoinComplete(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (Record, error) {
	if err := validateTransition(nodeID, playerUUID, transferID, expectedEpoch, checksum); err != nil {
		return Record{}, err
	}
	return store.update(ctx, playerUUID, func(current Record, found bool, snapshots *bolt.Bucket, key []byte) (Record, bool, error) {
		if !found {
			return Record{}, false, ErrNotFound
		}
		if err := requireTransition(current, nodeID, current.TargetNodeID, transferID, expectedEpoch, checksum); err != nil {
			return Record{}, false, err
		}
		switch current.State {
		case Committed:
			next := current
			next.State = Active
			next.OwnerNodeID = current.TargetNodeID
			if err := snapshots.Delete(key); err != nil {
				return Record{}, false, err
			}
			return next, true, nil
		case Active:
			return current, false, nil
		default:
			return Record{}, false, ErrConflict
		}
	})
}

func (store *Store) update(ctx context.Context, playerUUID string, change func(Record, bool, *bolt.Bucket, []byte) (Record, bool, error)) (Record, error) {
	var result Record
	err := store.withTx(ctx, true, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		current, found, err := loadRecord(tx.Bucket(recordsBucket), key)
		if err != nil {
			return err
		}
		next, write, err := change(current, found, tx.Bucket(snapshotBucket), key)
		if err != nil {
			return err
		}
		if !write {
			result = current
			return nil
		}
		if next.PlayerUUID != playerUUID {
			return errors.New("player session update changed its UUID")
		}
		if err := next.validate(); err != nil {
			return err
		}
		encoded, err := json.Marshal(next)
		if err != nil {
			return err
		}
		if err := tx.Bucket(recordsBucket).Put(key, encoded); err != nil {
			return err
		}
		result = next
		return nil
	})
	if err != nil {
		return Record{}, err
	}
	return result, nil
}

func (store *Store) withTx(ctx context.Context, writable bool, use func(*bolt.Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.db == nil {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tx, err := store.db.Begin(writable)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := use(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if writable {
		return tx.Commit()
	}
	return nil
}

func loadRecord(bucket *bolt.Bucket, key []byte) (Record, bool, error) {
	encoded := bucket.Get(key)
	if encoded == nil {
		return Record{}, false, nil
	}
	var current Record
	if err := json.Unmarshal(encoded, &current); err != nil {
		return Record{}, false, fmt.Errorf("decode player session record: %w", err)
	}
	if current.PlayerUUID != string(key) {
		return Record{}, false, errors.New("player session record key mismatch")
	}
	if err := current.validate(); err != nil {
		return Record{}, false, err
	}
	return current, true, nil
}

func (record Record) validate() error {
	if record.FormatVersion != formatVersion || !validEpoch(record.SessionEpoch) {
		return errors.New("invalid player session record format or epoch")
	}
	parsed, err := uuid.Parse(record.PlayerUUID)
	if err != nil || parsed.String() != record.PlayerUUID {
		return errors.New("invalid player session record UUID")
	}
	hasTransfer := record.TransferID != "" || record.SourceNodeID != "" || record.TargetNodeID != "" || record.TransferSourceEpoch != 0
	if hasTransfer && (!validNodeID(record.SourceNodeID) || !validNodeID(record.TargetNodeID) || record.SourceNodeID == record.TargetNodeID ||
		!validLowerHex(record.TransferID, 32) || !validEpoch(record.TransferSourceEpoch) || record.TransferSourceEpoch == maxEpoch) {
		return errors.New("invalid player session record transfer")
	}
	if record.TransferSent && !hasTransfer {
		return errors.New("untransferred player session has transfer_sent set")
	}
	if (record.SnapshotChecksum == "") != (record.SnapshotSize == 0) || record.SnapshotChecksum != "" &&
		(!validLowerHex(record.SnapshotChecksum, 64) || record.SnapshotSize < 1 || record.SnapshotSize > MaxSnapshotBytes) {
		return errors.New("invalid player session record snapshot metadata")
	}
	switch record.State {
	case Active:
		if !validNodeID(record.OwnerNodeID) {
			return errors.New("invalid active player session owner")
		}
		if !hasTransfer {
			if record.SnapshotChecksum != "" {
				return errors.New("untransferred active player session has a snapshot")
			}
			return nil
		}
		if record.OwnerNodeID != record.TargetNodeID || record.SessionEpoch != record.TransferSourceEpoch+1 || record.SnapshotChecksum == "" {
			return errors.New("invalid completed player session tombstone")
		}
	case Sealing:
		if !hasTransfer || record.OwnerNodeID != record.SourceNodeID || record.SessionEpoch != record.TransferSourceEpoch || record.SnapshotChecksum != "" || record.TransferSent {
			return errors.New("invalid sealing player session")
		}
	case Sealed, TargetReady:
		if !hasTransfer || record.OwnerNodeID != "" || record.SessionEpoch != record.TransferSourceEpoch+1 || record.SnapshotChecksum == "" || record.TransferSent {
			return errors.New("invalid sealed player session")
		}
	case Committed:
		if !hasTransfer || record.OwnerNodeID != record.TargetNodeID || record.SessionEpoch != record.TransferSourceEpoch+1 || record.SnapshotChecksum == "" {
			return errors.New("invalid committed player session")
		}
	default:
		return errors.New("invalid player session state")
	}
	return nil
}

func validatePlayer(nodeID, playerUUID string) error {
	parsed, err := uuid.Parse(playerUUID)
	if !validNodeID(nodeID) || err != nil || parsed.String() != playerUUID {
		return ErrInvalidRequest
	}
	return nil
}

func validateTransition(nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) error {
	if err := validatePlayer(nodeID, playerUUID); err != nil || !validLowerHex(transferID, 32) ||
		!validEpoch(expectedEpoch) || !validLowerHex(checksum, 64) {
		return ErrInvalidRequest
	}
	return nil
}

func requireTransition(current Record, nodeID, actor, transferID string, expectedEpoch uint64, checksum string) error {
	if current.TransferID != transferID {
		return ErrConflict
	}
	if nodeID != actor {
		return ErrPermission
	}
	if current.SessionEpoch != expectedEpoch || current.SnapshotChecksum != checksum {
		return ErrConflict
	}
	return nil
}

func validNodeID(nodeID string) bool { return nodeIDPattern.MatchString(nodeID) }

func validEpoch(epoch uint64) bool { return epoch > 0 && epoch <= maxEpoch }

func validLowerHex(value string, length int) bool {
	if len(value) != length {
		return false
	}
	for index := range len(value) {
		if value[index] >= '0' && value[index] <= '9' || value[index] >= 'a' && value[index] <= 'f' {
			continue
		}
		return false
	}
	return true
}
