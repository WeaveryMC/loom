package region

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func testRegion() ID {
	return ID{World: "overworld", X: 2, Z: -3}
}

func TestAcquireWriteAndRecover(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	store, _ := NewFileStore(directory)
	worker, _ := NewWorker("node-a", store)
	id := testRegion()
	if _, err := worker.Acquire(context.Background(), id, time.Hour); err != nil {
		t.Fatal(err)
	}
	initial, err := worker.Snapshot(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Write(context.Background(), id, "chunk-a", []byte("one")); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Write(context.Background(), id, "chunk-b", []byte("two")); err != nil {
		t.Fatal(err)
	}
	other, _ := NewWorker("node-b", store)
	if _, err := other.Acquire(context.Background(), id, time.Hour); err == nil {
		t.Fatal("expected valid owner to reject another acquirer")
	}
	status, err := worker.Snapshot(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if status.Sequence != 2 || len(status.Chunks) != 2 {
		t.Fatalf("unexpected snapshot: %+v", status)
	}
	updates, err := worker.UpdatesSince(context.Background(), id, status.Epoch, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(updates) != 2 || updates[0].Sequence != 1 || updates[1].Sequence != 2 {
		t.Fatalf("unexpected updates: %+v", updates)
	}

	freshStore, _ := NewFileStore(filepath.Join(directory, "fresh"))
	fresh, _ := NewWorker("node-c", freshStore)
	if err := fresh.RestoreSnapshot(ctx, initial); err != nil {
		t.Fatal(err)
	}
	for _, update := range updates {
		if err := fresh.ApplyUpdate(context.Background(), update); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"chunk-a", "chunk-b"} {
		data, err := fresh.ReadChunk(context.Background(), id, key)
		if err != nil {
			t.Fatal(err)
		}
		if string(data) != map[string]string{"chunk-a": "one", "chunk-b": "two"}[key] {
			t.Fatalf("unexpected recovered chunk %s: %q", key, data)
		}
	}
}

func TestTransferFencesOldOwner(t *testing.T) {
	directory := t.TempDir()
	store, _ := NewFileStore(directory)
	source, _ := NewWorker("node-a", store)
	id := testRegion()
	if _, err := source.Acquire(context.Background(), id, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write(context.Background(), id, "chunk-a", []byte("one")); err != nil {
		t.Fatal(err)
	}
	transfer, err := source.BeginTransfer(context.Background(), id, "node-b", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write(context.Background(), id, "chunk-a", []byte("stale")); err == nil {
		t.Fatal("expected source writes to stop during transfer")
	}
	targetStore, _ := NewFileStore(filepath.Join(directory, "target"))
	target, _ := NewWorker("node-b", targetStore)
	if err := target.JoinTransfer(context.Background(), transfer); err != nil {
		t.Fatal(err)
	}
	transfer, err = target.ActivateTransfer(context.Background(), transfer)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.CompleteTransfer(context.Background(), transfer); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write(context.Background(), id, "chunk-a", []byte("stale")); err == nil {
		t.Fatal("expected old owner to remain fenced")
	}
	if _, err := target.Write(context.Background(), id, "chunk-a", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := source.AbortTransfer(context.Background(), transfer); err == nil {
		t.Fatal("expected abort after activation to fail")
	}
}

func TestAbortBeforeActivation(t *testing.T) {
	directory := t.TempDir()
	store, _ := NewFileStore(directory)
	source, _ := NewWorker("node-a", store)
	id := testRegion()
	if _, err := source.Acquire(context.Background(), id, time.Hour); err != nil {
		t.Fatal(err)
	}
	transfer, err := source.BeginTransfer(context.Background(), id, "node-b", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	targetStore, _ := NewFileStore(filepath.Join(directory, "target"))
	target, _ := NewWorker("node-b", targetStore)
	if err := target.JoinTransfer(context.Background(), transfer); err != nil {
		t.Fatal(err)
	}
	if err := source.AbortTransfer(context.Background(), transfer); err != nil {
		t.Fatal(err)
	}
	if err := target.AbortTransfer(context.Background(), transfer); err != nil {
		t.Fatal(err)
	}
	status, err := source.Snapshot(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if status.State != Leader || status.Epoch != transfer.Epoch {
		t.Fatalf("unexpected aborted source: %+v", status)
	}
}

func TestExpiredLeaseTakeover(t *testing.T) {
	directory := t.TempDir()
	store, _ := NewFileStore(directory)
	source, _ := NewWorker("node-a", store)
	id := testRegion()
	if _, err := source.Acquire(context.Background(), id, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Millisecond)
	other, _ := NewWorker("node-b", store)
	if _, err := other.Acquire(context.Background(), id, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Write(context.Background(), id, "chunk-a", []byte("stale")); err == nil {
		t.Fatal("expected expired owner to be rejected")
	}
}
