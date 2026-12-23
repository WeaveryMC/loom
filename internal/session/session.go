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
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/google/uuid"
	bolt "go.etcd.io/bbolt"
)

const (
	MaxSnapshotBytes = 16 * 1024 * 1024
	formatVersion    = 1
	// playerDataFormatVersion 2 adds ACTIVE session owner/epoch fencing, previous
	// version retention and the optional published Region. Records written before
	// fencing (format 1) are rejected rather than trusted without an owner.
	playerDataFormatVersion = 2
	maxEpoch                = math.MaxInt64
)

var (
	ErrInvalidRequest            = errors.New("invalid player session request")
	ErrNotFound                  = errors.New("player session not found")
	ErrConflict                  = errors.New("player session conflict")
	ErrPermission                = errors.New("player session permission denied")
	ErrClosed                    = errors.New("player session store is closed")
	ErrPlayerDataFence           = errors.New("player data access is not authorized for the current player-session owner")
	ErrPlayerDataVersionConflict = errors.New("player data version conflict")
	ErrUnsupportedPlayerData     = errors.New("unsupported player data record format")
	ErrPlayerDataWithoutSession  = errors.New("player data exists without a player session")
	ErrRegionLease               = errors.New("player session operation requires a live leader Region lease owned by the caller")
	ErrUnitizedBypass            = errors.New("unitized player session store requires authority tx-scoped access")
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
	nodeIDPattern                    = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	recordsBucket                    = []byte("records")
	snapshotBucket                   = []byte("snapshots")
	playerDataBucket                 = []byte("player_data")
	playerDataSnapshotBucket         = []byte("player_data_snapshots")
	playerDataPreviousBucket         = []byte("player_data_previous")
	playerDataPreviousSnapshotBucket = []byte("player_data_previous_snapshots")
)

// PlayerDataRecord is the latest replicated player snapshot metadata. It is
// independent of the player-session handoff state machine so an active node
// can publish progress before a failure and a takeover node can read it. Every
// successful Put is fenced by the ACTIVE session owner/epoch and the observed
// version, records the previous version for rollback, and optionally records
// the player's Region so a later takeover can be checked against placement or
// lease ownership.
type PlayerDataRecord struct {
	FormatVersion    uint64 `json:"format_version"`
	PlayerUUID       string `json:"player_uuid"`
	Version          uint64 `json:"version"`
	SourceNodeID     string `json:"source_node_id"`
	OwnerNodeID      string `json:"owner_node_id"`
	SessionEpoch     uint64 `json:"session_epoch"`
	SnapshotChecksum string `json:"snapshot_checksum"`
	SnapshotSize     int64  `json:"snapshot_size"`
	PreviousVersion  uint64 `json:"previous_version"`
	PreviousChecksum string `json:"previous_checksum"`
	RegionWorld      string `json:"region_world,omitempty"`
	RegionX          int    `json:"region_x,omitempty"`
	RegionZ          int    `json:"region_z,omitempty"`
}

// PlayerDataQuery is the latest player-data record paired with the current
// player-session record. HasSession is false when the session record is
// missing (for example after a partial restore); the record's publisher
// OwnerNodeID/SessionEpoch are historical and must not be confused with the
// live session ownership in Session.
type PlayerDataQuery struct {
	Record     PlayerDataRecord
	Session    Record
	HasSession bool
}

// PlayerDataWithoutSessionError reports that Acquire found a published
// player-data record without a session record. Creating an ordinary owner here
// would bypass the Region placement/lease authorization required for Claim.
type PlayerDataWithoutSessionError struct {
	Version      uint64
	OwnerNodeID  string
	SessionEpoch uint64
}

func (e *PlayerDataWithoutSessionError) Error() string {
	return fmt.Sprintf("%v: version=%d owner=%s session_epoch=%d; use an authorized Claim or Takeover",
		ErrPlayerDataWithoutSession, e.Version, e.OwnerNodeID, e.SessionEpoch)
}

func (e *PlayerDataWithoutSessionError) Unwrap() error { return ErrPlayerDataWithoutSession }

// RegionLeasePrecondition is the Region authority leader-lease evidence that
// must accompany a session Claim or Takeover. The caller's operation is only
// admitted while this lease is owned by the caller and unexpired; an expired
// lease or a lease for another node must not be discarded by the authorizer.
type RegionLeasePrecondition struct {
	Epoch     uint64
	Owner     string
	State     region.Lifecycle
	ExpiresAt time.Time
}

// PlayerDataFenceError reports that a player-data write or read is not
// authorized by the player's ACTIVE session ownership or that the caller's
// session epoch is stale. It carries the current state so a client can refresh
// and so the authority can return structured conflict details.
type PlayerDataFenceError struct {
	Reason          string
	Version         uint64
	OwnerNodeID     string
	SessionEpoch    uint64
	State           State
	ExpectedVersion uint64
}

func (e *PlayerDataFenceError) Error() string {
	return fmt.Sprintf("player data access rejected: reason=%s owner=%s session_epoch=%d version=%d state=%s",
		e.Reason, e.OwnerNodeID, e.SessionEpoch, e.Version, e.State)
}

func (e *PlayerDataFenceError) Unwrap() error { return ErrPlayerDataFence }

// PlayerDataVersionConflictError reports an expected_version compare-and-set
// conflict. It carries the current version and owner so the caller can decide
// whether to retry with a refreshed version or stop publishing after a fence.
type PlayerDataVersionConflictError struct {
	ExpectedVersion uint64
	CurrentVersion  uint64
	OwnerNodeID     string
	SessionEpoch    uint64
	State           State
}

func (e *PlayerDataVersionConflictError) Error() string {
	return fmt.Sprintf("player data version conflict: expected=%d current=%d owner=%s session_epoch=%d state=%s",
		e.ExpectedVersion, e.CurrentVersion, e.OwnerNodeID, e.SessionEpoch, e.State)
}

func (e *PlayerDataVersionConflictError) Unwrap() error { return ErrPlayerDataVersionConflict }

// Store owns one bbolt file. mu excludes Close from every transaction.
type Store struct {
	mu       sync.RWMutex
	db       *bolt.DB
	path     string
	lock     *os.File
	shared   bool
	unitized bool
}

// Open opens or creates root/sessions.db and both independent buckets.
func Open(root string) (*Store, error) {
	if root == "" {
		return nil, fmt.Errorf("%w: store root is required", ErrInvalidRequest)
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create player session store: %w", err)
	}
	pathLock, err := lockSessionStore(root)
	if err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(root, "sessions.db"), 0o600, nil)
	if err != nil {
		_ = pathLock.Close()
		return nil, fmt.Errorf("open player session store: %w", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{recordsBucket, snapshotBucket, playerDataBucket, playerDataSnapshotBucket,
			playerDataPreviousBucket, playerDataPreviousSnapshotBucket} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		_ = pathLock.Close()
		return nil, fmt.Errorf("initialize player session store: %w", err)
	}
	return &Store{db: db, path: filepath.Join(root, "sessions.db"), lock: pathLock}, nil
}

// PutPlayerData stores a complete latest player snapshot, fenced by the ACTIVE
// session owner/epoch and an expected_version compare-and-set. Every write must
// carry the player's Region; the authority boundary verifies that the caller
// holds its placement and live leader lease before this method is reached. A
// successful write increments the per-player replication version and moves the
// previous record and snapshot into the retained previous-version buckets.
func (store *Store) PutPlayerData(ctx context.Context, nodeID, playerUUID string, sessionEpoch, expectedVersion uint64, snapshot []byte, checksum string, playerRegion region.ID) (PlayerDataRecord, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return PlayerDataRecord{}, err
	}
	if !validEpoch(sessionEpoch) || len(snapshot) == 0 || len(snapshot) > MaxSnapshotBytes || !validLowerHex(checksum, 64) {
		return PlayerDataRecord{}, ErrInvalidRequest
	}
	if err := playerRegion.Validate(); err != nil {
		return PlayerDataRecord{}, ErrInvalidRequest
	}
	sum := sha256.Sum256(snapshot)
	if hex.EncodeToString(sum[:]) != checksum {
		return PlayerDataRecord{}, ErrInvalidRequest
	}
	var result PlayerDataRecord
	err := store.withTx(ctx, true, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		session, foundSession, err := loadRecord(tx.Bucket(recordsBucket), key)
		if err != nil {
			return err
		}
		if fence := playerDataSessionFence(session, foundSession, nodeID, sessionEpoch); fence != nil {
			if current, foundData, readErr := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key); readErr == nil && foundData {
				fence.Version = current.Version
			}
			fence.ExpectedVersion = expectedVersion
			return fence
		}
		current, found, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		currentVersion := uint64(0)
		if found {
			currentVersion = current.Version
		}
		if expectedVersion != currentVersion {
			return &PlayerDataVersionConflictError{
				ExpectedVersion: expectedVersion, CurrentVersion: currentVersion,
				OwnerNodeID: session.OwnerNodeID, SessionEpoch: session.SessionEpoch, State: session.State,
			}
		}
		if found && current.Version == maxEpoch {
			return ErrConflict
		}
		if found {
			previousSnapshot := tx.Bucket(playerDataSnapshotBucket).Get(key)
			if previousSnapshot == nil || int64(len(previousSnapshot)) != current.SnapshotSize {
				return errors.New("current player data snapshot is missing or has the wrong size")
			}
			previousDigest := sha256.Sum256(previousSnapshot)
			if hex.EncodeToString(previousDigest[:]) != current.SnapshotChecksum {
				return errors.New("current player data snapshot checksum mismatch")
			}
			encodedPrevious, err := json.Marshal(current)
			if err != nil {
				return err
			}
			if err := tx.Bucket(playerDataPreviousBucket).Put(key, encodedPrevious); err != nil {
				return err
			}
			if err := tx.Bucket(playerDataPreviousSnapshotBucket).Put(key, bytes.Clone(previousSnapshot)); err != nil {
				return err
			}
		}
		next := PlayerDataRecord{
			FormatVersion: playerDataFormatVersion, PlayerUUID: playerUUID, Version: currentVersion + 1,
			SourceNodeID: nodeID, OwnerNodeID: session.OwnerNodeID, SessionEpoch: session.SessionEpoch,
			SnapshotChecksum: checksum, SnapshotSize: int64(len(snapshot)),
		}
		if found {
			next.PreviousVersion = current.Version
			next.PreviousChecksum = current.SnapshotChecksum
		}
		next.RegionWorld = playerRegion.World
		next.RegionX = playerRegion.X
		next.RegionZ = playerRegion.Z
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

// GetPlayerData returns the latest replicated player snapshot after requiring
// the caller to be the ACTIVE session owner at sessionEpoch and verifying the
// stored size and SHA-256 checksum.
func (store *Store) GetPlayerData(ctx context.Context, nodeID, playerUUID string, sessionEpoch uint64) (PlayerDataRecord, []byte, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return PlayerDataRecord{}, nil, err
	}
	if !validEpoch(sessionEpoch) {
		return PlayerDataRecord{}, nil, ErrInvalidRequest
	}
	var result PlayerDataRecord
	var snapshot []byte
	err := store.withTx(ctx, false, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		if err := requirePlayerDataSession(tx, key, nodeID, sessionEpoch); err != nil {
			return err
		}
		current, found, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		stored, err := verifiedPlayerDataSnapshot(tx.Bucket(playerDataSnapshotBucket), key, current)
		if err != nil {
			return err
		}
		result = current
		snapshot = stored
		return nil
	})
	if err != nil {
		return PlayerDataRecord{}, nil, err
	}
	return result, snapshot, nil
}

// GetPreviousPlayerData returns the retained previous snapshot version for
// rollback or inspection under the same ACTIVE owner/epoch requirement.
func (store *Store) GetPreviousPlayerData(ctx context.Context, nodeID, playerUUID string, sessionEpoch uint64) (PlayerDataRecord, []byte, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return PlayerDataRecord{}, nil, err
	}
	if !validEpoch(sessionEpoch) {
		return PlayerDataRecord{}, nil, ErrInvalidRequest
	}
	var result PlayerDataRecord
	var snapshot []byte
	err := store.withTx(ctx, false, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		if err := requirePlayerDataSession(tx, key, nodeID, sessionEpoch); err != nil {
			return err
		}
		previous, found, err := loadPlayerDataRecord(tx.Bucket(playerDataPreviousBucket), key)
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		stored, err := verifiedPlayerDataSnapshot(tx.Bucket(playerDataPreviousSnapshotBucket), key, previous)
		if err != nil {
			return err
		}
		result = previous
		snapshot = stored
		return nil
	})
	if err != nil {
		return PlayerDataRecord{}, nil, err
	}
	return result, snapshot, nil
}

// QueryPlayerData returns the latest record metadata without snapshot bytes,
// paired with the current session record when one exists. Any authenticated
// worker may call it to discover the recorded Region and version before
// requesting an authority-verified takeover or claim. The record's publisher
// owner/epoch and the live session owner/epoch/state are reported separately.
// Snapshot bytes are only released to the ACTIVE session owner through
// GetPlayerData.
func (store *Store) QueryPlayerData(ctx context.Context, nodeID, playerUUID string) (PlayerDataQuery, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return PlayerDataQuery{}, err
	}
	var result PlayerDataQuery
	err := store.withTx(ctx, false, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		current, found, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		session, hasSession, err := loadRecord(tx.Bucket(recordsBucket), key)
		if err != nil {
			return err
		}
		result = PlayerDataQuery{Record: current, Session: session, HasSession: hasSession}
		return nil
	})
	if err != nil {
		return PlayerDataQuery{}, err
	}
	return result, nil
}

// Takeover moves a pristine ACTIVE session to nodeID after the authority has
// verified its Region placement and live leader lease while holding the Region
// order boundary. lease is that verified leader-lease precondition; an expired
// or foreign lease fails closed. The stored player-data Region must match
// playerRegion; a session without a published, Region-tagged snapshot fails
// closed. A missing session record must use Claim instead. The previous owner's
// session epoch becomes stale, so its player-data writes are rejected by the
// owner/epoch fence.
func (store *Store) Takeover(ctx context.Context, nodeID, playerUUID string, expectedEpoch uint64, playerRegion region.ID, lease RegionLeasePrecondition) (Record, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return Record{}, err
	}
	if !validEpoch(expectedEpoch) {
		return Record{}, ErrInvalidRequest
	}
	if err := playerRegion.Validate(); err != nil {
		return Record{}, ErrInvalidRequest
	}
	if err := validateRegionLease(lease, nodeID); err != nil {
		return Record{}, err
	}
	var result Record
	err := store.withTx(ctx, true, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		current, found, err := loadRecord(tx.Bucket(recordsBucket), key)
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		if current.State != Active || current.TransferID != "" || current.SourceNodeID != "" ||
			current.TargetNodeID != "" || current.TransferSourceEpoch != 0 || current.TransferSent {
			return ErrConflict
		}
		record, foundRecord, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		if !foundRecord {
			return &PlayerDataFenceError{Reason: "region_missing", OwnerNodeID: current.OwnerNodeID,
				SessionEpoch: current.SessionEpoch, State: current.State}
		}
		if record.RegionWorld == "" {
			return &PlayerDataFenceError{Reason: "region_missing", Version: record.Version,
				OwnerNodeID: current.OwnerNodeID, SessionEpoch: current.SessionEpoch, State: current.State}
		}
		if record.RegionWorld != playerRegion.World || record.RegionX != playerRegion.X || record.RegionZ != playerRegion.Z {
			return &PlayerDataFenceError{Reason: "region_mismatch", Version: record.Version,
				OwnerNodeID: current.OwnerNodeID, SessionEpoch: current.SessionEpoch, State: current.State}
		}
		if current.OwnerNodeID == nodeID {
			if current.SessionEpoch != expectedEpoch {
				return ErrConflict
			}
			result = current
			return nil
		}
		if current.SessionEpoch != expectedEpoch || current.SessionEpoch == maxEpoch {
			return ErrConflict
		}
		next := current
		next.SessionEpoch = current.SessionEpoch + 1
		next.OwnerNodeID = nodeID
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

// Claim creates a pristine ACTIVE session at epoch 1 for nodeID when the
// session record is missing but a format 2 player-data record with a recorded
// Region exists. It is the authorized recovery path for an Acquire that fails
// closed with PlayerDataWithoutSessionError: the caller's Region placement and
// live leader lease (passed as lease while the authority boundary is held) must
// authorize the recorded Region, which must match playerRegion.
func (store *Store) Claim(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID, lease RegionLeasePrecondition) (Record, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return Record{}, err
	}
	if err := playerRegion.Validate(); err != nil {
		return Record{}, ErrInvalidRequest
	}
	if err := validateRegionLease(lease, nodeID); err != nil {
		return Record{}, err
	}
	var result Record
	err := store.withTx(ctx, true, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		if _, found, err := loadRecord(tx.Bucket(recordsBucket), key); err != nil {
			return err
		} else if found {
			return ErrConflict
		}
		record, found, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		if !found {
			return ErrNotFound
		}
		if record.RegionWorld == "" {
			return &PlayerDataFenceError{Reason: "region_missing", Version: record.Version}
		}
		if record.RegionWorld != playerRegion.World || record.RegionX != playerRegion.X || record.RegionZ != playerRegion.Z {
			return &PlayerDataFenceError{Reason: "region_mismatch", Version: record.Version}
		}
		next := Record{FormatVersion: formatVersion, PlayerUUID: playerUUID, SessionEpoch: 1, OwnerNodeID: nodeID, State: Active}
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

func playerDataSessionFence(session Record, found bool, nodeID string, sessionEpoch uint64) *PlayerDataFenceError {
	if !found {
		// A missing session has no current owner, epoch, or state; do not echo
		// the caller's requested epoch as if it were the live session epoch.
		return &PlayerDataFenceError{Reason: "session_missing"}
	}
	if session.State != Active {
		return &PlayerDataFenceError{Reason: "session_not_active", OwnerNodeID: session.OwnerNodeID,
			SessionEpoch: session.SessionEpoch, State: session.State}
	}
	if session.OwnerNodeID != nodeID {
		return &PlayerDataFenceError{Reason: "not_owner", OwnerNodeID: session.OwnerNodeID,
			SessionEpoch: session.SessionEpoch, State: session.State}
	}
	if session.SessionEpoch != sessionEpoch {
		return &PlayerDataFenceError{Reason: "session_epoch_mismatch", OwnerNodeID: session.OwnerNodeID,
			SessionEpoch: session.SessionEpoch, State: session.State}
	}
	return nil
}

// requirePlayerDataSession enforces the ACTIVE owner/epoch fence and fills the
// current player-data version into a rejection when one exists.
func requirePlayerDataSession(tx *bolt.Tx, key []byte, nodeID string, sessionEpoch uint64) error {
	session, found, err := loadRecord(tx.Bucket(recordsBucket), key)
	if err != nil {
		return err
	}
	fence := playerDataSessionFence(session, found, nodeID, sessionEpoch)
	if fence == nil {
		return nil
	}
	current, foundData, readErr := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
	if readErr != nil {
		return readErr
	}
	if foundData {
		fence.Version = current.Version
	}
	return fence
}

func verifiedPlayerDataSnapshot(bucket *bolt.Bucket, key []byte, record PlayerDataRecord) ([]byte, error) {
	stored := bucket.Get(key)
	if stored == nil || int64(len(stored)) != record.SnapshotSize {
		return nil, errors.New("player data snapshot is missing or has the wrong size")
	}
	sum := sha256.Sum256(stored)
	if hex.EncodeToString(sum[:]) != record.SnapshotChecksum {
		return nil, errors.New("player data snapshot checksum mismatch")
	}
	return bytes.Clone(stored), nil
}

func validateRegionLease(lease RegionLeasePrecondition, nodeID string) error {
	if lease.Owner != nodeID || lease.State != region.Leader || lease.Epoch == 0 {
		return fmt.Errorf("%w: owner=%q state=%q epoch=%d", ErrRegionLease, lease.Owner, lease.State, lease.Epoch)
	}
	if lease.ExpiresAt.IsZero() || !lease.ExpiresAt.After(time.Now().UTC()) {
		return fmt.Errorf("%w: lease expired at %s", ErrRegionLease, lease.ExpiresAt.UTC().Format(time.RFC3339Nano))
	}
	return nil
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
	if record.FormatVersion != playerDataFormatVersion {
		return fmt.Errorf("%w: format version %d", ErrUnsupportedPlayerData, record.FormatVersion)
	}
	if !validNodeID(record.SourceNodeID) || !validNodeID(record.OwnerNodeID) ||
		!validEpoch(record.Version) || !validEpoch(record.SessionEpoch) ||
		!validLowerHex(record.SnapshotChecksum, 64) ||
		record.SnapshotSize < 1 || record.SnapshotSize > MaxSnapshotBytes {
		return errors.New("invalid player data record")
	}
	parsed, err := uuid.Parse(record.PlayerUUID)
	if err != nil || parsed.String() != record.PlayerUUID {
		return errors.New("invalid player data record UUID")
	}
	if record.Version == 1 {
		if record.PreviousVersion != 0 || record.PreviousChecksum != "" {
			return errors.New("first player data record has a previous version")
		}
	} else if record.PreviousVersion != record.Version-1 || !validLowerHex(record.PreviousChecksum, 64) {
		return errors.New("player data record has an invalid previous version")
	}
	if record.RegionWorld == "" {
		if record.RegionX != 0 || record.RegionZ != 0 {
			return errors.New("player data record has region coordinates without a world")
		}
	} else if err := (region.ID{World: record.RegionWorld, X: record.RegionX, Z: record.RegionZ}).Validate(); err != nil {
		return errors.New("player data record has an invalid Region")
	}
	if int64(record.RegionX) < -1<<31 || int64(record.RegionX) > 1<<31-1 ||
		int64(record.RegionZ) < -1<<31 || int64(record.RegionZ) > 1<<31-1 {
		return errors.New("player data record Region coordinates overflow int32")
	}
	return nil
}

// Close waits for active transactions and is idempotent.
func (store *Store) Close() error {
	store.mu.Lock()
	defer store.mu.Unlock()
	// OpenAtDB attaches the store to an authority-owned database. The facade
	// must not close a shared DB; the authority owns lifecycle (W0 §7).
	if store.shared {
		return nil
	}
	if store.db == nil {
		return nil
	}
	err := store.db.Close()
	store.db = nil
	lock := store.lock
	store.lock = nil
	if lock != nil {
		if lockErr := lock.Close(); err == nil {
			err = lockErr
		}
	}
	return err
}

func (store *Store) Acquire(ctx context.Context, nodeID, playerUUID string) (Record, error) {
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return Record{}, err
	}
	var result Record
	err := store.withTx(ctx, true, func(tx *bolt.Tx) error {
		key := []byte(playerUUID)
		current, found, err := loadRecord(tx.Bucket(recordsBucket), key)
		if err != nil {
			return err
		}
		if found {
			if current.State == Active && current.OwnerNodeID == nodeID {
				result = current
				return nil
			}
			return ErrConflict
		}
		record, foundData, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key)
		if err != nil {
			return err
		}
		if foundData {
			return &PlayerDataWithoutSessionError{Version: record.Version, OwnerNodeID: record.OwnerNodeID, SessionEpoch: record.SessionEpoch}
		}
		next := Record{FormatVersion: formatVersion, PlayerUUID: playerUUID, SessionEpoch: 1, OwnerNodeID: nodeID, State: Active}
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
	if err := ValidatePlayerFilesSnapshot(snapshot); err != nil {
		return Record{}, err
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
			// Keep the completed-handoff tombstone metadata for legacy
			// compatibility/idempotent retries, but release the snapshot bytes
			// (including after a W5 force takeover that retained them).
			if current.TransferID != "" {
				if err := snapshots.Delete(key); err != nil {
					return Record{}, false, err
				}
			}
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
	// W5 authority facade injects its single bbolt tx; never open a nested tx.
	if tx, ok := injectedTx(ctx); ok {
		return use(tx)
	}
	if store.unitized && writable {
		return ErrUnitizedBypass
	}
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
