package region

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestConcurrentWritesHaveContiguousSequence(t *testing.T) {
	worker, err := NewWorker("node-a", mustStore(t))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	id := testRegion()
	if _, err := worker.Acquire(ctx, id, time.Minute); err != nil {
		t.Fatal(err)
	}
	const writers = 16
	var wait sync.WaitGroup
	errorsChannel := make(chan error, writers)
	for index := range writers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := worker.Write(ctx, id, fmt.Sprintf("chunk-%d", index), []byte{byte(index)})
			errorsChannel <- err
		}()
	}
	wait.Wait()
	close(errorsChannel)
	for err := range errorsChannel {
		if err != nil {
			t.Fatal(err)
		}
	}
	snapshot, err := worker.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if snapshot.Sequence != writers || len(snapshot.Chunks) != writers {
		t.Fatalf("lost concurrent writes: %+v", snapshot)
	}
	updates, err := worker.UpdatesSince(ctx, id, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(updates) != writers {
		t.Fatalf("expected %d updates, got %d", writers, len(updates))
	}
	for index, update := range updates {
		if update.Sequence != uint64(index+1) {
			t.Fatalf("update %d has sequence %d", index, update.Sequence)
		}
	}
}

func TestRenewDoesNotReviveExpiredOrStaleLease(t *testing.T) {
	worker, _ := NewWorker("node-a", mustStore(t))
	ctx := context.Background()
	id := testRegion()
	lease, err := worker.Acquire(ctx, id, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Millisecond)
	if _, err := worker.Renew(ctx, id, lease.Epoch, time.Minute); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expected expired lease rejection: %v", err)
	}
	if _, err := worker.Acquire(ctx, id, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Release(ctx, id, 1); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("expected stale release rejection: %v", err)
	}
	if _, err := worker.BeginTransferAtEpoch(ctx, id, 1, "node-b", time.Minute); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("expected stale transfer rejection: %v", err)
	}
	if _, err := worker.BeginTransferAtEpoch(ctx, id, 2, "node-b", time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Renew(ctx, id, 2, time.Minute); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("expected migrating source rejection: %v", err)
	}
}

func TestReplicaCannotWriteOrMutateChecksumOnRestore(t *testing.T) {
	ctx := context.Background()
	source, _ := NewWorker("node-a", mustStore(t))
	id := testRegion()
	if _, err := source.Acquire(ctx, id, time.Minute); err != nil {
		t.Fatal(err)
	}
	initial, err := source.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	update, err := source.Write(ctx, id, "chunk-a", []byte("one"))
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := source.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	target, _ := NewWorker("node-b", mustStore(t))
	if err := target.RestoreSnapshot(ctx, initial); err != nil {
		t.Fatal(err)
	}
	if _, err := target.Write(ctx, id, "chunk-a", []byte("stale")); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("standby must not write: %v", err)
	}
	if err := target.ApplyUpdate(ctx, update); err != nil {
		t.Fatal(err)
	}
	restored, err := target.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if restored.Checksum == snapshot.Checksum {
		t.Fatal("restore must reseal owner and state changes")
	}
	if err := target.RestoreSnapshot(ctx, restored); err != nil {
		t.Fatalf("resealed snapshot must validate: %v", err)
	}
	if err := target.ApplyUpdate(ctx, update); err == nil {
		t.Fatal("duplicate update must be rejected")
	}
}

func mustStore(t *testing.T) *FileStore {
	t.Helper()
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return store
}
