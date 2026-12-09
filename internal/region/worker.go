// Package region implements single-writer regions, checkpoints, and recovery.
package region

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"
)

var (
	ErrStaleEpoch   = errors.New("region epoch is stale")
	ErrNotOwner     = errors.New("node is not the authoritative region owner")
	ErrLeaseExpired = errors.New("region lease expired")
)

type Worker struct {
	nodeID string
	store  Store
	locks  sync.Map
}

func NewWorker(nodeID string, store Store) (*Worker, error) {
	if nodeID == "" {
		return nil, errors.New("node ID is required")
	}
	if store == nil {
		return nil, errors.New("region store is required")
	}
	return &Worker{nodeID: nodeID, store: store}, nil
}

func (worker *Worker) lock(id ID) func() {
	value, _ := worker.locks.LoadOrStore(id, new(sync.Mutex))
	lock := value.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}

func (worker *Worker) Snapshot(ctx context.Context, id ID) (Snapshot, error) {
	return worker.store.Load(ctx, id)
}

func (worker *Worker) Acquire(ctx context.Context, id ID, lease time.Duration) (Snapshot, error) {
	unlock := worker.lock(id)
	defer unlock()
	if lease <= 0 {
		return Snapshot{}, errors.New("lease duration must be positive")
	}
	now := time.Now()
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return Snapshot{}, err
		}
		current = Snapshot{
			FormatVersion: FormatVersion,
			Region:        id,
			Epoch:         0,
			Owner:         worker.nodeID,
			State:         Standby,
			Sequence:      0,
			Chunks:        make(map[string][]byte),
		}
	}
	if current.State == Leader && current.Owner != worker.nodeID && now.Before(current.LeaseExpiresAt) {
		return Snapshot{}, fmt.Errorf("region %s is owned by %s: %w", id, current.Owner, ErrNotOwner)
	}
	if current.State == Leader && current.Owner == worker.nodeID && now.Before(current.LeaseExpiresAt) {
		current.LeaseExpiresAt = now.Add(lease)
		if err := current.seal(); err != nil {
			return Snapshot{}, err
		}
		if err := worker.store.SaveSnapshot(ctx, current); err != nil {
			return Snapshot{}, err
		}
		return current, nil
	}
	current.Epoch++
	current.Owner = worker.nodeID
	current.State = Leader
	current.LeaseExpiresAt = now.Add(lease)
	if current.Chunks == nil {
		current.Chunks = make(map[string][]byte)
	}
	if err := current.seal(); err != nil {
		return Snapshot{}, err
	}
	if err := worker.store.SaveSnapshot(ctx, current); err != nil {
		return Snapshot{}, err
	}
	return current, nil
}

// Renew extends a lease without incrementing its fencing epoch. An expired
// lease cannot be revived: the caller must acquire a new epoch instead.
func (worker *Worker) Renew(ctx context.Context, id ID, epoch uint64, lease time.Duration) (Snapshot, error) {
	unlock := worker.lock(id)
	defer unlock()
	if lease <= 0 {
		return Snapshot{}, errors.New("lease duration must be positive")
	}
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	if current.Epoch != epoch {
		return Snapshot{}, fmt.Errorf("renew epoch %d, current epoch %d: %w", epoch, current.Epoch, ErrStaleEpoch)
	}
	if current.State != Leader || current.Owner != worker.nodeID {
		return Snapshot{}, ErrNotOwner
	}
	now := time.Now()
	if !now.Before(current.LeaseExpiresAt) {
		return Snapshot{}, ErrLeaseExpired
	}
	current.LeaseExpiresAt = now.Add(lease)
	if err := current.seal(); err != nil {
		return Snapshot{}, err
	}
	if err := worker.store.SaveSnapshot(ctx, current); err != nil {
		return Snapshot{}, err
	}
	return current, nil
}

// AuthorizeWrite checks ownership and expiry without mutating the snapshot or its updates.
func (worker *Worker) AuthorizeWrite(ctx context.Context, id ID, epoch uint64) (Snapshot, error) {
	unlock := worker.lock(id)
	defer unlock()
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	if current.Epoch != epoch {
		return Snapshot{}, fmt.Errorf("authorize write epoch %d, current epoch %d: %w", epoch, current.Epoch, ErrStaleEpoch)
	}
	if current.State != Leader || current.Owner != worker.nodeID {
		return Snapshot{}, ErrNotOwner
	}
	if !time.Now().Before(current.LeaseExpiresAt) {
		return Snapshot{}, ErrLeaseExpired
	}
	return current, nil
}

func (worker *Worker) Release(ctx context.Context, id ID, epoch uint64) (Snapshot, error) {
	unlock := worker.lock(id)
	defer unlock()
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		return Snapshot{}, err
	}
	if current.Epoch != epoch {
		return Snapshot{}, fmt.Errorf("release epoch %d, current epoch %d: %w", epoch, current.Epoch, ErrStaleEpoch)
	}
	if current.State != Leader || current.Owner != worker.nodeID {
		return Snapshot{}, ErrNotOwner
	}
	current.State = Standby
	current.LeaseExpiresAt = time.Now()
	if err := current.seal(); err != nil {
		return Snapshot{}, err
	}
	if err := worker.store.SaveSnapshot(ctx, current); err != nil {
		return Snapshot{}, err
	}
	return current, nil
}

func (worker *Worker) RestoreSnapshot(ctx context.Context, snapshot Snapshot) error {
	unlock := worker.lock(snapshot.Region)
	defer unlock()
	if err := snapshot.validate(); err != nil {
		return err
	}
	current, err := worker.store.Load(ctx, snapshot.Region)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if current.Epoch > snapshot.Epoch {
		return errors.New("snapshot epoch is older than current epoch")
	}
	snapshot.Owner = worker.nodeID
	snapshot.State = Standby
	return worker.store.SaveSnapshot(ctx, snapshot)
}

func (worker *Worker) Write(ctx context.Context, id ID, key string, data []byte) (Update, error) {
	unlock := worker.lock(id)
	defer unlock()
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		return Update{}, err
	}
	if current.State != Leader || current.Owner != worker.nodeID {
		return Update{}, ErrNotOwner
	}
	if !time.Now().Before(current.LeaseExpiresAt) {
		return Update{}, ErrLeaseExpired
	}
	if key == "" {
		return Update{}, errors.New("chunk key is required")
	}
	update := Update{
		FormatVersion: FormatVersion,
		Region:        id,
		Epoch:         current.Epoch,
		Sequence:      current.Sequence + 1,
		Key:           key,
		Data:          append([]byte(nil), data...),
	}
	if current.Chunks == nil {
		current.Chunks = make(map[string][]byte)
	}
	current.Chunks[key] = append([]byte(nil), data...)
	if err := worker.store.AppendUpdate(ctx, update); err != nil {
		return Update{}, err
	}
	return update, nil
}

func (worker *Worker) ReadChunk(ctx context.Context, id ID, key string) ([]byte, error) {
	snapshot, err := worker.store.Load(ctx, id)
	if err != nil {
		return nil, err
	}
	if snapshot.State == Migrating {
		return nil, errors.New("region is migrating")
	}
	data, ok := snapshot.Chunks[key]
	if !ok {
		return nil, os.ErrNotExist
	}
	return append([]byte(nil), data...), nil
}

func (worker *Worker) BeginTransfer(ctx context.Context, id ID, target string, lease time.Duration) (Transfer, error) {
	return worker.beginTransfer(ctx, id, 0, target, lease)
}

// BeginTransferAtEpoch stops the source only if the caller observed the
// current epoch. Zero is reserved for the internal command compatibility path.
func (worker *Worker) BeginTransferAtEpoch(ctx context.Context, id ID, epoch uint64, target string, lease time.Duration) (Transfer, error) {
	if epoch == 0 {
		return Transfer{}, ErrStaleEpoch
	}
	return worker.beginTransfer(ctx, id, epoch, target, lease)
}

func (worker *Worker) beginTransfer(ctx context.Context, id ID, epoch uint64, target string, lease time.Duration) (Transfer, error) {
	unlock := worker.lock(id)
	defer unlock()
	if target == worker.nodeID {
		return Transfer{}, errors.New("transfer target must differ from source")
	}
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		return Transfer{}, err
	}
	if current.State != Leader || current.Owner != worker.nodeID {
		return Transfer{}, ErrNotOwner
	}
	if epoch != 0 && current.Epoch != epoch {
		return Transfer{}, fmt.Errorf("transfer epoch %d, current epoch %d: %w", epoch, current.Epoch, ErrStaleEpoch)
	}
	if !time.Now().Before(current.LeaseExpiresAt) {
		return Transfer{}, ErrLeaseExpired
	}
	if lease <= 0 {
		return Transfer{}, errors.New("lease duration must be positive")
	}
	current.State = Migrating
	if err := worker.store.SaveSnapshot(ctx, current); err != nil {
		return Transfer{}, err
	}
	transfer := Transfer{
		FormatVersion: FormatVersion,
		Epoch:         current.Epoch + 1,
		Source:        worker.nodeID,
		Target:        target,
		Snapshot:      current,
	}
	transfer.Snapshot.Epoch = current.Epoch + 1
	transfer.Snapshot.Owner = target
	transfer.Snapshot.State = Standby
	transfer.Snapshot.LeaseExpiresAt = time.Now().Add(lease)
	if err := transfer.Snapshot.seal(); err != nil {
		return Transfer{}, err
	}
	return transfer, nil
}

func (worker *Worker) JoinTransfer(ctx context.Context, transfer Transfer) error {
	unlock := worker.lock(transfer.Snapshot.Region)
	defer unlock()
	if err := transfer.validate(); err != nil {
		return err
	}
	if transfer.Activated {
		return errors.New("cannot join an activated transfer")
	}
	if transfer.Target != worker.nodeID {
		return errors.New("transfer target does not match this node")
	}
	current, err := worker.store.Load(ctx, transfer.Snapshot.Region)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if current.Epoch >= transfer.Epoch {
		return errors.New("transfer epoch is not newer than current epoch")
	}
	transfer.Snapshot.Owner = worker.nodeID
	transfer.Snapshot.State = Standby
	return worker.store.SaveSnapshot(ctx, transfer.Snapshot)
}

func (worker *Worker) ActivateTransfer(ctx context.Context, transfer Transfer) (Transfer, error) {
	unlock := worker.lock(transfer.Snapshot.Region)
	defer unlock()
	if err := transfer.validate(); err != nil {
		return Transfer{}, err
	}
	if transfer.Activated {
		return Transfer{}, errors.New("transfer already activated")
	}
	if transfer.Target != worker.nodeID {
		return Transfer{}, errors.New("transfer target does not match this node")
	}
	current, err := worker.store.Load(ctx, transfer.Snapshot.Region)
	if err != nil {
		return Transfer{}, err
	}
	if current.State != Standby || current.Epoch != transfer.Epoch {
		return Transfer{}, errors.New("target did not join the transfer as standby")
	}
	if !time.Now().Before(current.LeaseExpiresAt) {
		return Transfer{}, ErrLeaseExpired
	}
	transfer.Activated = true
	current.State = Leader
	if err := worker.store.SaveSnapshot(ctx, current); err != nil {
		return Transfer{}, err
	}
	return transfer, nil
}

func (worker *Worker) CompleteTransfer(ctx context.Context, transfer Transfer) error {
	unlock := worker.lock(transfer.Snapshot.Region)
	defer unlock()
	if err := transfer.validate(); err != nil {
		return err
	}
	if !transfer.Activated {
		return errors.New("cannot complete before target activation")
	}
	current, err := worker.store.Load(ctx, transfer.Snapshot.Region)
	if err != nil {
		return err
	}
	if current.State != Migrating || current.Epoch+1 != transfer.Epoch || current.Owner != transfer.Source {
		return errors.New("source is not stopped in the expected transfer epoch")
	}
	current.Epoch = transfer.Epoch
	current.State = Follower
	return worker.store.SaveSnapshot(ctx, current)
}

func (worker *Worker) AbortTransfer(ctx context.Context, transfer Transfer) error {
	unlock := worker.lock(transfer.Snapshot.Region)
	defer unlock()
	if err := transfer.validate(); err != nil {
		return err
	}
	if transfer.Activated {
		return errors.New("cannot abort after target activation")
	}
	current, err := worker.store.Load(ctx, transfer.Snapshot.Region)
	if err != nil {
		return err
	}
	switch current.State {
	case Migrating:
		if current.Owner != transfer.Source {
			return errors.New("source does not match transfer")
		}
		if current.Epoch+1 != transfer.Epoch {
			return errors.New("transfer epoch does not match current epoch")
		}
		current.Epoch = transfer.Epoch
		current.State = Leader
	case Standby:
		if current.Owner != transfer.Target {
			return errors.New("target does not match transfer")
		}
		if current.Epoch != transfer.Epoch {
			return errors.New("target is not in the expected transfer epoch")
		}
		current.State = Follower
	default:
		return errors.New("node is not participating in transfer")
	}
	return worker.store.SaveSnapshot(ctx, current)
}

func (worker *Worker) UpdatesSince(ctx context.Context, id ID, epoch, sequence uint64) ([]Update, error) {
	return worker.store.UpdatesSince(ctx, id, epoch, sequence)
}

func (worker *Worker) ApplyUpdate(ctx context.Context, update Update) error {
	unlock := worker.lock(update.Region)
	defer unlock()
	current, err := worker.store.Load(ctx, update.Region)
	if err != nil {
		return err
	}
	if current.State != Standby && current.State != Follower {
		return fmt.Errorf("replica state %s cannot accept updates: %w", current.State, ErrNotOwner)
	}
	if current.Epoch != update.Epoch {
		return errors.New("update epoch is stale")
	}
	if update.Sequence != current.Sequence+1 {
		return fmt.Errorf("update sequence gap: got %d, want %d", update.Sequence, current.Sequence+1)
	}
	if current.Chunks == nil {
		current.Chunks = make(map[string][]byte)
	}
	current.Chunks[update.Key] = append([]byte(nil), update.Data...)
	return worker.store.AppendUpdate(ctx, update)
}
