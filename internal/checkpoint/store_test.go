package checkpoint

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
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

func exactQuery(metadata Metadata) Query {
	query := testQuery(metadata)
	query.Checksum = metadata.Checksum
	return query
}

func mismatchedChecksum(checksum string) string {
	if checksum[0] == '0' {
		return "1" + checksum[1:]
	}
	return "0" + checksum[1:]
}

func assertNoPayloadTemps(t *testing.T, directory string) {
	t.Helper()
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".payload-") {
			t.Fatalf("temporary payload was not cleaned up: %s", entry.Name())
		}
	}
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
		receipt.Target != metadata.Target || receipt.Region != metadata.Region || receipt.Epoch != metadata.Epoch ||
		receipt.Checksum != metadata.Checksum || !receipt.CreatedAt.Equal(metadata.CreatedAt) || receipt.RestoredAt.IsZero() {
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

func TestRestoreReceiptBindsChecksumAndCreatedAt(t *testing.T) {
	ctx := context.Background()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metadata, err := store.Write(ctx, testMetadata(""), []byte("bound-payload"))
	if err != nil {
		t.Fatal(err)
	}
	_, receipt, err := store.ConfirmRestored(ctx, testQuery(metadata))
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Checksum != metadata.Checksum || !receipt.CreatedAt.Equal(metadata.CreatedAt) {
		t.Fatalf("receipt did not bind checksum and creation time: %+v", receipt)
	}
	cases := []struct {
		name   string
		mutate func(*Receipt)
	}{
		{"missing checksum", func(receipt *Receipt) { receipt.Checksum = "" }},
		{"wrong checksum", func(receipt *Receipt) { receipt.Checksum = mismatchedChecksum(metadata.Checksum) }},
		{"missing created_at", func(receipt *Receipt) { receipt.CreatedAt = time.Time{} }},
		{"wrong created_at", func(receipt *Receipt) { receipt.CreatedAt = metadata.CreatedAt.Add(time.Second) }},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			tampered := receipt
			test.mutate(&tampered)
			if err := tampered.validate(metadata); !errors.Is(err, ErrInvalid) {
				t.Fatalf("receipt validation accepted %s: %v", test.name, err)
			}
		})
	}
	var changed Metadata
	if err := persist.ReadJSON(store.metadataPath(metadata.ID), &changed); err != nil {
		t.Fatal(err)
	}
	changed.CreatedAt = changed.CreatedAt.Add(time.Second)
	if err := persist.WriteJSON(store.metadataPath(metadata.ID), changed); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Status(ctx, testQuery(metadata)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("metadata created_at change was accepted for an existing receipt: %v", err)
	}
	if _, _, err := store.ConfirmRestored(ctx, testQuery(metadata)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid receipt was overwritten: %v", err)
	}
}

func TestExistingReceiptSkipsPayloadVerification(t *testing.T) {
	ctx := context.Background()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metadata, err := store.Write(ctx, testMetadata(""), []byte("verified-payload"))
	if err != nil {
		t.Fatal(err)
	}
	query := testQuery(metadata)
	_, receipt, err := store.ConfirmRestored(ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(store.payloadPath(metadata.ID)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Read(ctx, query); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing payload was still readable: %v", err)
	}
	// The target path (wildcard query) can read the recorded receipt.
	statusMetadata, statusReceipt, err := store.Status(ctx, query)
	if err != nil || statusMetadata != metadata || statusReceipt != receipt {
		t.Fatalf("status re-read the missing payload: %+v %+v %v", statusMetadata, statusReceipt, err)
	}
	// The source path (exact checksum) returns the same receipt and timestamp.
	_, repeated, err := store.ConfirmRestoredAt(ctx, exactQuery(metadata), receipt.RestoredAt.Add(time.Hour))
	if err != nil || repeated != receipt {
		t.Fatalf("exact-checksum confirmation re-read the missing payload: %+v %v", repeated, err)
	}
	if !repeated.RestoredAt.Equal(receipt.RestoredAt) {
		t.Fatalf("existing receipt timestamp changed: %v", repeated.RestoredAt)
	}
	if err := os.WriteFile(store.payloadPath(metadata.ID), []byte("corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, corruptedReceipt, err := store.ConfirmRestored(ctx, query)
	if err != nil || corruptedReceipt != receipt {
		t.Fatalf("existing receipt re-read a corrupt payload: %+v %v", corruptedReceipt, err)
	}
	if _, statusReceipt, err := store.Status(ctx, query); err != nil || statusReceipt != receipt {
		t.Fatalf("status re-read a corrupt payload: %+v %v", statusReceipt, err)
	}
}

func TestFirstRestoreConfirmationRejectsMissingPayload(t *testing.T) {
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
	if err := os.Remove(store.payloadPath(metadata.ID)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ConfirmRestored(ctx, testQuery(metadata)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing payload was confirmed: %v", err)
	}
	if _, _, err := store.Status(ctx, testQuery(metadata)); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("missing payload created a receipt: %v", err)
	}
	if _, err := os.Stat(store.receiptPath(metadata.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing payload left a receipt behind: %v", err)
	}
}

func TestWriteRejectsStaleReceiptForReusedID(t *testing.T) {
	ctx := context.Background()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metadata, err := store.Write(ctx, testMetadata(""), []byte("original"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ConfirmRestored(ctx, testQuery(metadata)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(store.metadataPath(metadata.ID)); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(store.payloadPath(metadata.ID)); err != nil {
		t.Fatal(err)
	}
	replacement := Metadata{
		FormatVersion: FormatVersion, ID: metadata.ID, Region: metadata.Region,
		Epoch: metadata.Epoch, Source: metadata.Source, Target: metadata.Target,
	}
	if _, err := store.Write(ctx, replacement, []byte("replacement")); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("stale receipt allowed checkpoint recreation: %v", err)
	}
	if _, err := os.Stat(store.receiptPath(metadata.ID)); err != nil {
		t.Fatalf("rejected write removed the stale receipt: %v", err)
	}
	if _, err := os.Stat(store.metadataPath(metadata.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected write recreated metadata: %v", err)
	}
	// Removing the stale receipt explicitly permits reusing the ID.
	if err := os.Remove(store.receiptPath(metadata.ID)); err != nil {
		t.Fatal(err)
	}
	recreated, err := store.Write(ctx, replacement, []byte("replacement"))
	if err != nil {
		t.Fatal(err)
	}
	if recreated.ID != metadata.ID {
		t.Fatalf("recreated checkpoint ID changed: %s", recreated.ID)
	}
	if _, _, err := store.Status(ctx, testQuery(recreated)); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("recreated checkpoint inherited a receipt: %v", err)
	}
}

func TestQueryChecksumSelection(t *testing.T) {
	ctx := context.Background()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metadata, err := store.Write(ctx, testMetadata(""), []byte("checksum-selected"))
	if err != nil {
		t.Fatal(err)
	}
	exact := exactQuery(metadata)
	if _, payload, err := store.Read(ctx, exact); err != nil || !bytes.Equal(payload, []byte("checksum-selected")) {
		t.Fatalf("exact checksum query failed: %q %v", payload, err)
	}
	if _, _, err := store.Status(ctx, exact); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("exact checksum status returned %v", err)
	}
	wrong := exact
	wrong.Checksum = mismatchedChecksum(metadata.Checksum)
	if _, _, err := store.Read(ctx, wrong); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong checksum query was accepted: %v", err)
	}
	if _, _, err := store.Status(ctx, wrong); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong checksum status was accepted: %v", err)
	}
	if _, _, err := store.ConfirmRestored(ctx, wrong); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong checksum confirmation was accepted: %v", err)
	}
	if _, _, err := store.Status(ctx, exact); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("wrong checksum confirmation wrote a receipt: %v", err)
	}
	for _, checksum := range []string{"A" + metadata.Checksum[1:], "short", metadata.Checksum + "0"} {
		malformed := exact
		malformed.Checksum = checksum
		if _, _, err := store.Read(ctx, malformed); !errors.Is(err, ErrInvalid) {
			t.Fatalf("malformed query checksum %q returned %v", checksum, err)
		}
		if _, _, err := store.Status(ctx, malformed); !errors.Is(err, ErrInvalid) {
			t.Fatalf("malformed status checksum %q returned %v", checksum, err)
		}
		if _, _, err := store.ConfirmRestored(ctx, malformed); !errors.Is(err, ErrInvalid) {
			t.Fatalf("malformed confirmation checksum %q returned %v", checksum, err)
		}
	}
	if _, _, err := store.ConfirmRestored(ctx, exact); err != nil {
		t.Fatal(err)
	}
	if _, receipt, err := store.Status(ctx, testQuery(metadata)); err != nil || receipt.Checksum != metadata.Checksum {
		t.Fatalf("wildcard status lost the receipt: %+v %v", receipt, err)
	}
}

func TestWritePayloadPublicationAndTemporaryFiles(t *testing.T) {
	ctx := context.Background()
	store, err := NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	metadata, err := store.Write(ctx, testMetadata(""), []byte("published"))
	if err != nil {
		t.Fatal(err)
	}
	assertNoPayloadTemps(t, filepath.Dir(store.payloadPath(metadata.ID)))
	// A leftover temporary file from a crashed write must not block or be read.
	id := "fedcba9876543210fedcba9876543210"
	directory := filepath.Join(store.root, id)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	stale := filepath.Join(directory, ".payload-stale")
	if err := os.WriteFile(stale, []byte("stale"), 0o600); err != nil {
		t.Fatal(err)
	}
	written, err := store.Write(ctx, testMetadata(id), []byte("fresh"))
	if err != nil {
		t.Fatal(err)
	}
	if written.ID != id {
		t.Fatalf("unexpected checkpoint ID: %s", written.ID)
	}
	_, payload, err := store.Read(ctx, testQuery(written))
	if err != nil || !bytes.Equal(payload, []byte("fresh")) {
		t.Fatalf("temporary file affected publication: %q %v", payload, err)
	}
	if data, err := os.ReadFile(stale); err != nil || !bytes.Equal(data, []byte("stale")) {
		t.Fatalf("temporary file was modified: %q %v", data, err)
	}
}

func TestWritePayloadDoesNotClobber(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "payload.nbt")
	if err := os.WriteFile(path, []byte("original"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writePayload(path, []byte("replacement")); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("existing payload was not protected: %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, []byte("original")) {
		t.Fatalf("existing payload was replaced: %q %v", data, err)
	}
	assertNoPayloadTemps(t, directory)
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
	if _, err := store.Write(context.Background(), testMetadata(id), []byte("replacement")); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("orphan payload was overwritten: %v", err)
	}
	if data, err := os.ReadFile(store.payloadPath(id)); err != nil || !bytes.Equal(data, []byte("orphan")) {
		t.Fatalf("orphan payload changed: %q %v", data, err)
	}
}
