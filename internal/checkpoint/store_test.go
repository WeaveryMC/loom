package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
	"github.com/WeaveryMC/loom/internal/region"
)

func testMetadata(id string) Metadata {
	return Metadata{
		FormatVersion: FormatVersion,
		ID:            id,
		Region:        region.ID{World: "minecraft:overworld", X: 2, Z: -3},
		Epoch:         1,
		Source:        "node-a",
		Target:        "node-b",
	}
}

func testQuery(metadata Metadata) Query {
	return Query{ID: metadata.ID, Source: metadata.Source, Target: metadata.Target, Region: metadata.Region, Epoch: metadata.Epoch}
}

func TestStoreWriteReadAndRestart(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	store, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := store.Write(ctx, testMetadata(""), []byte("real-checkpoint-nbt"))
	if err != nil {
		t.Fatal(err)
	}
	if len(metadata.ID) != 32 || metadata.Size != int64(len("real-checkpoint-nbt")) || metadata.CreatedAt.IsZero() {
		t.Fatalf("unexpected metadata: %+v", metadata)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	read, payload, err := store.Read(ctx, testQuery(metadata))
	if err != nil {
		t.Fatal(err)
	}
	if read != metadata || !bytes.Equal(payload, []byte("real-checkpoint-nbt")) {
		t.Fatalf("checkpoint did not survive restart: %+v %q", read, payload)
	}
	if _, err := store.Write(ctx, metadata, []byte("replacement")); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate checkpoint was not rejected: %v", err)
	}
	_, payload, err = store.Read(ctx, testQuery(metadata))
	if err != nil || !bytes.Equal(payload, []byte("real-checkpoint-nbt")) {
		t.Fatalf("duplicate write changed the checkpoint: %q %v", payload, err)
	}
}

func TestStoreRejectsWrongQueryAndTampering(t *testing.T) {
	ctx := context.Background()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metadata, err := store.Write(ctx, testMetadata(""), []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	queries := []Query{
		{ID: metadata.ID, Source: "node-c", Target: metadata.Target, Region: metadata.Region, Epoch: metadata.Epoch},
		{ID: metadata.ID, Source: metadata.Source, Target: "node-c", Region: metadata.Region, Epoch: metadata.Epoch},
		{ID: metadata.ID, Source: metadata.Source, Target: metadata.Target, Region: region.ID{World: "minecraft:overworld", X: 99, Z: 99}, Epoch: metadata.Epoch},
		{ID: metadata.ID, Source: metadata.Source, Target: metadata.Target, Region: metadata.Region, Epoch: metadata.Epoch + 1},
	}
	for _, query := range queries {
		if _, _, err := store.Read(ctx, query); !errors.Is(err, ErrNotFound) {
			t.Fatalf("wrong query was accepted: %+v: %v", query, err)
		}
	}
	if err := os.WriteFile(store.payloadPath(metadata.ID), []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(ctx, testQuery(metadata)); !errors.Is(err, ErrChecksum) {
		t.Fatalf("payload tampering was not rejected: %v", err)
	}
	metadata.Checksum = "0" + metadata.Checksum[1:]
	if err := persist.WriteJSON(store.metadataPath(metadata.ID), metadata); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(ctx, testQuery(metadata)); err == nil {
		t.Fatal("metadata tampering was accepted")
	}
}

func TestStoreRejectsInvalidInputAndDuplicatePrimary(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	store, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	store.limit = 4
	if _, err := store.Write(ctx, testMetadata(""), nil); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty payload was accepted: %v", err)
	}
	if _, err := store.Write(ctx, testMetadata(""), []byte("12345")); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("oversized payload was accepted: %v", err)
	}
	metadata := testMetadata("")
	metadata.Checksum = "bad"
	if _, err := store.Write(ctx, metadata, []byte("data")); !errors.Is(err, ErrChecksum) {
		t.Fatalf("forged checksum was accepted: %v", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := store.Write(cancelled, testMetadata(""), []byte("data")); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled write returned %v", err)
	}
	duplicate, err := NewStore(directory)
	if err == nil {
		_ = duplicate.Close()
		t.Fatal("duplicate checkpoint primary was accepted")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
}

func TestCheckpointMetadataRequiresTimestamp(t *testing.T) {
	metadata := testMetadata("0123456789abcdef0123456789abcdef")
	metadata.Size = 1
	metadata.Checksum = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	metadata.CreatedAt = time.Time{}
	if err := metadata.Validate(); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing timestamp was accepted: %v", err)
	}
}

func TestRestoreReceiptIsPersistentIdempotentAndSeparate(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	store, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	metadata, err := store.Write(ctx, testMetadata(""), []byte("verified-payload"))
	if err != nil {
		t.Fatal(err)
	}
	query := testQuery(metadata)
	immutableMetadata, err := os.ReadFile(store.metadataPath(metadata.ID))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Status(ctx, query); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("unconfirmed checkpoint returned %v", err)
	}
	confirmedMetadata, receipt, err := store.ConfirmRestored(ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	if confirmedMetadata != metadata || receipt.CheckpointID != metadata.ID || receipt.Source != metadata.Source ||
		receipt.Target != metadata.Target || receipt.Region != metadata.Region || receipt.Epoch != metadata.Epoch || receipt.RestoredAt.IsZero() {
		t.Fatalf("invalid restore receipt: %+v %+v", confirmedMetadata, receipt)
	}
	_, repeated, err := store.ConfirmRestored(ctx, query)
	if err != nil || repeated != receipt {
		t.Fatalf("receipt confirmation was not idempotent: %+v %v", repeated, err)
	}
	metadataAfterReceipt, err := os.ReadFile(store.metadataPath(metadata.ID))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(metadataAfterReceipt, immutableMetadata) {
		t.Fatal("restore confirmation modified immutable checkpoint metadata")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	_, restored, err := store.Status(ctx, query)
	if err != nil || restored != receipt {
		t.Fatalf("receipt did not survive restart: %+v %v", restored, err)
	}
}

func TestRestoreReceiptRequiresIntactCheckpointAndExactQuery(t *testing.T) {
	ctx := context.Background()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metadata, err := store.Write(ctx, testMetadata(""), []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	query := testQuery(metadata)
	wrong := query
	wrong.Target = "node-c"
	if _, _, err := store.ConfirmRestored(ctx, wrong); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong receipt query returned %v", err)
	}
	if _, _, err := store.Status(ctx, query); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("wrong query created a receipt: %v", err)
	}
	if err := os.WriteFile(store.payloadPath(metadata.ID), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ConfirmRestored(ctx, query); !errors.Is(err, ErrChecksum) {
		t.Fatalf("corrupt checkpoint was confirmed: %v", err)
	}
}

func TestStoreRejectsCheckpointIDPathTraversal(t *testing.T) {
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	query := testQuery(testMetadata("../outside"))
	if _, _, err := store.Read(context.Background(), query); !errors.Is(err, ErrInvalid) {
		t.Fatalf("path-like checkpoint ID returned %v", err)
	}
}

func TestStoreDoesNotReadOrphanPayload(t *testing.T) {
	store, err := NewStore(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := "0123456789abcdef0123456789abcdef"
	if err := os.MkdirAll(filepath.Dir(store.payloadPath(id)), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(store.payloadPath(id), []byte("orphan"), 0o600); err != nil {
		t.Fatal(err)
	}
	query := testQuery(testMetadata(id))
	if _, _, err := store.Read(context.Background(), query); !errors.Is(err, ErrNotFound) {
		t.Fatalf("orphan payload was returned: %v", err)
	}
}
