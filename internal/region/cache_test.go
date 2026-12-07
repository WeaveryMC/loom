package region

import (
	"context"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
)

func TestCacheFetchAndEpochInvalidation(t *testing.T) {
	store, _ := NewFileStore(t.TempDir())
	worker, _ := NewWorker("node-a", store)
	id := testRegion()
	if _, err := worker.Acquire(context.Background(), id, time.Hour); err != nil {
		t.Fatal(err)
	}
	if _, err := worker.Write(context.Background(), id, "chunk-a", []byte("one")); err != nil {
		t.Fatal(err)
	}
	cache := NewCache()
	data, err := cache.Fetch(context.Background(), worker, id, "chunk-a", 1)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "one" {
		t.Fatalf("unexpected chunk: %q", data)
	}
	if data, ok := cache.Get(id, "chunk-a", 1); !ok || string(data) != "one" {
		t.Fatalf("expected cache hit, got %q", data)
	}
	cache.InvalidateRegion(id)
	if _, ok := cache.Get(id, "chunk-a", 1); ok {
		t.Fatal("expected invalidated cache entry")
	}
	if _, err := cache.Fetch(context.Background(), nil, id, "chunk-a", 1); err == nil {
		t.Fatal("expected fetch after invalidation to require a peer")
	}
	if _, err := cache.Fetch(context.Background(), worker, id, "chunk-a", 2); err == nil {
		t.Fatal("expected epoch mismatch to be rejected")
	}
}

func TestUpdateGapAndTamperDetection(t *testing.T) {
	store, _ := NewFileStore(t.TempDir())
	worker, _ := NewWorker("node-a", store)
	id := testRegion()
	if _, err := worker.Acquire(context.Background(), id, time.Hour); err != nil {
		t.Fatal(err)
	}
	update := Update{FormatVersion: FormatVersion, Region: id, Epoch: 1, Sequence: 2, Key: "chunk-a", Data: []byte("bad")}
	if err := store.AppendUpdate(context.Background(), update); err == nil {
		t.Fatal("expected sequence gap rejection")
	}
	if _, err := store.UpdatesSince(context.Background(), id, 1, 99); err == nil {
		t.Fatal("expected future sequence rejection")
	}
	snapshot, err := worker.Snapshot(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	snapshot.Checksum = "tampered"
	if err := persist.WriteJSON(store.snapshotPath(id), snapshot); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(context.Background(), id); err == nil {
		t.Fatal("expected checksum mismatch")
	}
}
