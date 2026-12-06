package region

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

type Worker struct {
	nodeID string
	store  Store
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

func (worker *Worker) Snapshot(ctx context.Context, id ID) (Snapshot, error) {
	return worker.store.Load(ctx, id)
}

func (worker *Worker) Acquire(ctx context.Context, id ID, lease time.Duration) (Snapshot, error) {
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
		return Snapshot{}, fmt.Errorf("region %s is owned by %s", id, current.Owner)
	}
	if current.State == Leader && current.Owner == worker.nodeID && now.Before(current.LeaseExpiresAt) {
		current.LeaseExpiresAt = now.Add(lease)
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
	if err := worker.store.SaveSnapshot(ctx, current); err != nil {
		return Snapshot{}, err
	}
	return current, nil
}

func (worker *Worker) RestoreSnapshot(ctx context.Context, snapshot Snapshot) error {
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
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		return Update{}, err
	}
	if current.State != Leader || current.Owner != worker.nodeID {
		return Update{}, errors.New("node is not the authoritative region owner")
	}
	if !time.Now().Before(current.LeaseExpiresAt) {
		return Update{}, errors.New("region lease expired")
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
	if target == worker.nodeID {
		return Transfer{}, errors.New("transfer target must differ from source")
	}
	current, err := worker.store.Load(ctx, id)
	if err != nil {
		return Transfer{}, err
	}
	if current.State != Leader || current.Owner != worker.nodeID {
		return Transfer{}, errors.New("only the current owner can start a transfer")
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
	transfer.Activated = true
	current.State = Leader
	if err := worker.store.SaveSnapshot(ctx, current); err != nil {
		return Transfer{}, err
	}
	return transfer, nil
}

func (worker *Worker) CompleteTransfer(ctx context.Context, transfer Transfer) error {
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
	current, err := worker.store.Load(ctx, update.Region)
	if err != nil {
		return err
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
