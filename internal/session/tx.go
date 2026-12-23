package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

	bolt "go.etcd.io/bbolt"
)

// This file is the W0.5 spike's tx-scoped bridge. It lets UnitAuthority update
// the existing durable PlayerSession records inside the authority's own bbolt
// transaction (same database, same commit). It is spike-only and not a product
// API; the public Store methods remain the compatibility facade.

// OpenAtDB attaches a session Store to an already-open bbolt database. The
// caller owns the database and must not call Store.Close while sharing it.
func OpenAtDB(db *bolt.DB) (*Store, error) {
	if db == nil {
		return nil, errors.New("nil bbolt database")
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
		return nil, err
	}
	return &Store{db: db, shared: true, unitized: true}, nil
}

func putRecordTx(tx *bolt.Tx, record Record) error {
	if err := record.validate(); err != nil {
		return err
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return tx.Bucket(recordsBucket).Put([]byte(record.PlayerUUID), encoded)
}

// AcquireTx is the transaction-scoped form of Acquire.
func (store *Store) AcquireTx(tx *bolt.Tx, nodeID, playerUUID string) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	if err := validatePlayer(nodeID, playerUUID); err != nil {
		return Record{}, err
	}
	key := []byte(playerUUID)
	current, found, err := loadRecord(tx.Bucket(recordsBucket), key)
	if err != nil {
		return Record{}, err
	}
	if found {
		if current.State == Active && current.OwnerNodeID == nodeID {
			return current, nil
		}
		return Record{}, ErrConflict
	}
	if _, foundData, err := loadPlayerDataRecord(tx.Bucket(playerDataBucket), key); err != nil {
		return Record{}, err
	} else if foundData {
		return Record{}, ErrPlayerDataWithoutSession
	}
	next := Record{FormatVersion: formatVersion, PlayerUUID: playerUUID, SessionEpoch: 1, OwnerNodeID: nodeID, State: Active}
	if err := putRecordTx(tx, next); err != nil {
		return Record{}, err
	}
	return next, nil
}

// GetTx reads a session record inside the supplied transaction.
func (store *Store) GetTx(tx *bolt.Tx, playerUUID string) (Record, bool, error) {
	if tx == nil {
		return Record{}, false, ErrInvalidRequest
	}
	return loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
}

// BeginTransferTx fences a player session for a unit transfer in the same
// transaction as unit/transfer/ledger updates. It mirrors Begin's Sealing
// transition without opening a nested transaction.
func (store *Store) BeginTransferTx(tx *bolt.Tx, nodeID, playerUUID string, expectedEpoch uint64, targetNodeID, transferID string) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	if err := validatePlayer(nodeID, playerUUID); err != nil || !validNodeID(targetNodeID) || targetNodeID == nodeID ||
		!validEpoch(expectedEpoch) || !validLowerHex(transferID, 32) {
		return Record{}, ErrInvalidRequest
	}
	key := []byte(playerUUID)
	current, found, err := loadRecord(tx.Bucket(recordsBucket), key)
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	if current.TransferID == transferID {
		if current.SourceNodeID != nodeID {
			return Record{}, ErrPermission
		}
		if current.TargetNodeID != targetNodeID || current.TransferSourceEpoch != expectedEpoch {
			return Record{}, ErrConflict
		}
		return current, nil
	}
	if current.State != Active || current.OwnerNodeID != nodeID || current.SessionEpoch != expectedEpoch || expectedEpoch == maxEpoch {
		return Record{}, ErrConflict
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
	if err := tx.Bucket(snapshotBucket).Delete(key); err != nil {
		return Record{}, err
	}
	if err := putRecordTx(tx, next); err != nil {
		return Record{}, err
	}
	return next, nil
}

// ActivateOwnerTx moves a Sealing session to the transfer target with a new
// session epoch and Active state in the caller's transaction. The source
// owner/epoch is fenced immediately by the commit.
func (store *Store) ActivateOwnerTx(tx *bolt.Tx, playerUUID, sourceNode, targetNode, transferID string, expectedEpoch uint64) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	if err := validatePlayer(sourceNode, playerUUID); err != nil || !validNodeID(targetNode) || targetNode == sourceNode {
		return Record{}, ErrInvalidRequest
	}
	current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	if current.SourceNodeID != sourceNode || current.TargetNodeID != targetNode || current.TransferID != transferID || current.TransferSourceEpoch == 0 || current.TransferSourceEpoch == maxEpoch {
		return Record{}, ErrConflict
	}
	switch current.State {
	case Sealing:
		if current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch || current.TransferSourceEpoch != expectedEpoch {
			return Record{}, ErrConflict
		}
	case Sealed, TargetReady, Committed:
		if current.SessionEpoch != expectedEpoch || current.SessionEpoch != current.TransferSourceEpoch+1 {
			return Record{}, ErrConflict
		}
	default:
		return Record{}, ErrConflict
	}
	next := current
	next.State = Active
	next.OwnerNodeID = targetNode
	next.SessionEpoch = current.TransferSourceEpoch + 1
	next.SourceNodeID = ""
	next.TargetNodeID = ""
	next.TransferID = ""
	next.TransferSourceEpoch = 0
	next.SnapshotChecksum = ""
	next.SnapshotSize = 0
	next.TransferSent = false
	if err := tx.Bucket(snapshotBucket).Delete([]byte(playerUUID)); err != nil {
		return Record{}, err
	}
	if err := putRecordTx(tx, next); err != nil {
		return Record{}, err
	}
	return next, nil
}

// AbortTransferTx returns a Sealing session to its source with a new session
// epoch so old session tokens cannot be reused. Only valid before Activate.
func (store *Store) AbortTransferTx(tx *bolt.Tx, playerUUID, sourceNode, targetNode, transferID string, expectedEpoch uint64) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	if current.TransferID != transferID || current.SourceNodeID != sourceNode || current.TargetNodeID != targetNode {
		return Record{}, ErrConflict
	}
	switch current.State {
	case Sealing:
		if current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch || current.TransferSourceEpoch != expectedEpoch {
			return Record{}, ErrConflict
		}
	case Sealed, TargetReady, Committed:
		if current.SessionEpoch != expectedEpoch || current.SessionEpoch != current.TransferSourceEpoch+1 {
			return Record{}, ErrConflict
		}
	default:
		return Record{}, ErrConflict
	}
	if expectedEpoch == maxEpoch {
		return Record{}, ErrConflict
	}
	next := current
	next.State = Active
	next.OwnerNodeID = sourceNode
	next.SessionEpoch = current.SessionEpoch + 1
	next.SourceNodeID = ""
	next.TargetNodeID = ""
	next.TransferID = ""
	next.TransferSourceEpoch = 0
	next.SnapshotChecksum = ""
	next.SnapshotSize = 0
	next.TransferSent = false
	if err := tx.Bucket(snapshotBucket).Delete([]byte(playerUUID)); err != nil {
		return Record{}, err
	}
	if err := putRecordTx(tx, next); err != nil {
		return Record{}, err
	}
	return next, nil
}

// ForceTakeoverTx transfers an active session from source to target with a new
// session epoch in one transaction, for authority ForceTakeover. It rejects
// non-active/unresolved session states (fail-closed).
func (store *Store) ForceTakeoverTx(tx *bolt.Tx, playerUUID, sourceNode, targetNode string, expectedEpoch uint64) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	if err := validatePlayer(sourceNode, playerUUID); err != nil || !validNodeID(targetNode) || targetNode == sourceNode {
		return Record{}, ErrInvalidRequest
	}
	current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	switch current.State {
	case Active:
		if current.TransferID != "" {
			// Completed-handoff tombstone: force may finalize it for the transfer target.
			if current.SourceNodeID != sourceNode || current.TargetNodeID != targetNode || current.OwnerNodeID != targetNode || current.SessionEpoch != expectedEpoch || expectedEpoch == maxEpoch {
				return Record{}, ErrConflict
			}
			next := current
			next.OwnerNodeID = targetNode
			next.SessionEpoch = current.SessionEpoch + 1
			next.SourceNodeID = ""
			next.TargetNodeID = ""
			next.TransferID = ""
			next.TransferSourceEpoch = 0
			next.TransferSent = false
			next.SnapshotChecksum = ""
			next.SnapshotSize = 0
			if err := tx.Bucket(snapshotBucket).Delete([]byte(playerUUID)); err != nil {
				return Record{}, err
			}
			if err := putRecordTx(tx, next); err != nil {
				return Record{}, err
			}
			return next, nil
		}
		if current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch || expectedEpoch == maxEpoch {
			return Record{}, ErrConflict
		}
		next := current
		next.OwnerNodeID = targetNode
		next.SessionEpoch = expectedEpoch + 1
		next.SourceNodeID = ""
		next.TargetNodeID = ""
		next.TransferID = ""
		next.TransferSourceEpoch = 0
		next.TransferSent = false
		next.SnapshotChecksum = ""
		next.SnapshotSize = 0
		if err := tx.Bucket(snapshotBucket).Delete([]byte(playerUUID)); err != nil {
			return Record{}, err
		}
		if err := putRecordTx(tx, next); err != nil {
			return Record{}, err
		}
		return next, nil
	case Sealed, TargetReady, Committed:
		if current.SourceNodeID != sourceNode || current.TargetNodeID != targetNode || current.SnapshotChecksum == "" || current.SessionEpoch != current.TransferSourceEpoch+1 {
			return Record{}, ErrConflict
		}
		stored := tx.Bucket(snapshotBucket).Get([]byte(playerUUID))
		if stored == nil || int64(len(stored)) != current.SnapshotSize {
			return Record{}, ErrConflict
		}
		sum := sha256.Sum256(stored)
		if hex.EncodeToString(sum[:]) != current.SnapshotChecksum {
			return Record{}, ErrConflict
		}
		next := current
		next.State = Active
		next.OwnerNodeID = targetNode
		next.TransferSourceEpoch = current.SessionEpoch
		next.SessionEpoch = current.SessionEpoch + 1
		if err := putRecordTx(tx, next); err != nil {
			return Record{}, err
		}
		return next, nil
	default:
		return Record{}, ErrConflict
	}
}

// HandoffTransferID derives the 32-hex transfer token used by a cross-unit
// handoff session fence from the caller op_id. W5 handoff op ids may be any
// stable operation id; the session record requires a 32-hex transfer id.
func HandoffTransferID(opID string) string {
	sum := sha256.Sum256([]byte("loom.handoff:" + opID))
	return hex.EncodeToString(sum[:16])
}

// HandoffPrepareTx fences an ACTIVE source session for a cross-unit handoff in
// the caller's authority transaction. The source owner/epoch is checked; the
// session moves to SEALING with the source/target/handoff fence, so old-owner
// writes stop at this commit.
func (store *Store) HandoffPrepareTx(tx *bolt.Tx, playerUUID, sourceNode, targetNode, opID string, expectedEpoch uint64) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	if err := validatePlayer(sourceNode, playerUUID); err != nil || !validNodeID(targetNode) || opID == "" || !validEpoch(expectedEpoch) || expectedEpoch == maxEpoch {
		return Record{}, ErrInvalidRequest
	}
	current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	if current.State != Active || current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch {
		return Record{}, ErrConflict
	}
	if sourceNode == targetNode {
		next := current
		next.SessionEpoch = expectedEpoch + 1
		next.SourceNodeID = ""
		next.TargetNodeID = ""
		next.TransferID = ""
		next.TransferSourceEpoch = 0
		next.SnapshotChecksum = ""
		next.SnapshotSize = 0
		next.TransferSent = false
		if err := tx.Bucket(snapshotBucket).Delete([]byte(playerUUID)); err != nil {
			return Record{}, err
		}
		if err := putRecordTx(tx, next); err != nil {
			return Record{}, err
		}
		return next, nil
	}
	next := current
	next.State = Sealing
	next.SourceNodeID = sourceNode
	next.TargetNodeID = targetNode
	next.TransferID = HandoffTransferID(opID)
	next.TransferSourceEpoch = expectedEpoch
	next.SnapshotChecksum = ""
	next.SnapshotSize = 0
	next.TransferSent = false
	if err := tx.Bucket(snapshotBucket).Delete([]byte(playerUUID)); err != nil {
		return Record{}, err
	}
	if err := putRecordTx(tx, next); err != nil {
		return Record{}, err
	}
	return next, nil
}

// HandoffCommitTx commits a prepared cross-unit handoff session to the target
// owner with session_epoch+1, ACTIVE, and cleared transfer fence in the same
// authority transaction as the handoff ledger. It accepts only the exact
// SEALING source/target/handoff state.
func (store *Store) HandoffCommitTx(tx *bolt.Tx, playerUUID, sourceNode, targetNode, opID string, expectedEpoch uint64) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	if sourceNode == targetNode {
		if current.State != Active || current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch+1 {
			return Record{}, ErrConflict
		}
		return current, nil
	}
	if current.State != Sealing || current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch ||
		current.SourceNodeID != sourceNode || current.TargetNodeID != targetNode || current.TransferID != HandoffTransferID(opID) {
		return Record{}, ErrConflict
	}
	next := current
	next.State = Active
	next.OwnerNodeID = targetNode
	next.SessionEpoch = expectedEpoch + 1
	next.SourceNodeID = ""
	next.TargetNodeID = ""
	next.TransferID = ""
	next.TransferSourceEpoch = 0
	next.SnapshotChecksum = ""
	next.SnapshotSize = 0
	next.TransferSent = false
	if err := putRecordTx(tx, next); err != nil {
		return Record{}, err
	}
	return next, nil
}

// HandoffAbortTx restores a prepared cross-unit handoff session to its source
// with session_epoch+1 so old source tokens cannot be replayed.
func (store *Store) HandoffAbortTx(tx *bolt.Tx, playerUUID, sourceNode, targetNode, opID string, expectedEpoch uint64) (Record, error) {
	if tx == nil {
		return Record{}, ErrInvalidRequest
	}
	current, found, err := loadRecord(tx.Bucket(recordsBucket), []byte(playerUUID))
	if err != nil {
		return Record{}, err
	}
	if !found {
		return Record{}, ErrNotFound
	}
	if sourceNode == targetNode {
		if current.State != Active || current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch+1 {
			return Record{}, ErrConflict
		}
		next := current
		next.SessionEpoch = current.SessionEpoch + 1
		if err := putRecordTx(tx, next); err != nil {
			return Record{}, err
		}
		return next, nil
	}
	if current.State != Sealing || current.OwnerNodeID != sourceNode || current.SessionEpoch != expectedEpoch ||
		current.SourceNodeID != sourceNode || current.TargetNodeID != targetNode || current.TransferID != HandoffTransferID(opID) {
		return Record{}, ErrConflict
	}
	next := current
	next.State = Active
	next.OwnerNodeID = sourceNode
	next.SessionEpoch = expectedEpoch + 1
	next.SourceNodeID = ""
	next.TargetNodeID = ""
	next.TransferID = ""
	next.TransferSourceEpoch = 0
	next.SnapshotChecksum = ""
	next.SnapshotSize = 0
	next.TransferSent = false
	if err := putRecordTx(tx, next); err != nil {
		return Record{}, err
	}
	return next, nil
}

type injectedTxKey struct{}

// WithTx returns a context carrying an already-open authority transaction. W5
// authority facade methods invoke the public session API with this context so
// every session read/write and payload/snapshot/3-file mutation participates in
// the caller's single bbolt transaction instead of opening a nested tx.
func WithTx(ctx context.Context, tx *bolt.Tx) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, injectedTxKey{}, tx)
}

func injectedTx(ctx context.Context) (*bolt.Tx, bool) {
	if ctx == nil {
		return nil, false
	}
	tx, ok := ctx.Value(injectedTxKey{}).(*bolt.Tx)
	return tx, ok && tx != nil
}
