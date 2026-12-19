package worldstore

import (
	"errors"
	"testing"

	"github.com/WeaveryMC/loom/internal/region"
)

func TestAppendBatchCommitsAtomicallyAndReplays(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	store := openJournal(t, path)
	id := region.ID{World: "minecraft:overworld", X: 1, Z: -1}
	permit := func() error { return nil }
	base := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	chunkA := base
	chunkB := base
	chunkB.Type = EntityData
	chunkC := base
	chunkC.X++
	writes := []Write{
		{Chunk: chunkA, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("a")},
		{Chunk: chunkB, Writer: "node-a", Epoch: 1, OperationID: [16]byte{2}, Payload: []byte("b")},
		{Chunk: chunkC, Writer: "node-a", Epoch: 1, OperationID: [16]byte{3}, Payload: []byte("c")},
	}
	receipts, err := store.AppendBatch(ctx, id, "node-a", 1, writes, permit)
	if err != nil || len(receipts) != 3 {
		t.Fatalf("batch append: %+v, %v", receipts, err)
	}
	for i := range receipts {
		if receipts[i].Sequence != uint64(i+1) {
			t.Fatalf("receipt %d = %+v", i, receipts[i])
		}
	}
	header, err := store.ReadRegionHead(ctx, id, permit)
	if err != nil || header.Sequence != 3 {
		t.Fatalf("Region head after batch: %+v, %v", header, err)
	}
	replay, err := store.AppendBatch(ctx, id, "node-a", 1, writes, permit)
	if err != nil || len(replay) != len(receipts) {
		t.Fatalf("batch replay: %+v, %v", replay, err)
	}
	for i := range receipts {
		if replay[i] != receipts[i] {
			t.Fatalf("replay receipt %d = %+v, want %+v", i, replay[i], receipts[i])
		}
	}
	conflict := append([]Write(nil), writes...)
	conflict[1].Payload = []byte("different")
	if _, err := store.AppendBatch(ctx, id, "node-a", 1, conflict, permit); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("changed batch replay was not rejected: %v", err)
	}
	duplicate := []Write{writes[0], {Chunk: chunkA, Writer: "node-a", Epoch: 1, OperationID: [16]byte{4}, Payload: []byte("dup")}}
	if _, err := store.AppendBatch(ctx, id, "node-a", 1, duplicate, permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate chunk in batch was not rejected: %v", err)
	}

	chunkD := base
	chunkD.X += 2
	chunkE := base
	chunkE.X += 3
	bad := []Write{
		{Chunk: chunkD, Writer: "node-a", Epoch: 1, OperationID: [16]byte{5}, Payload: []byte("d")},
		{Chunk: chunkE, Writer: "node-a", Epoch: 1, OperationID: [16]byte{6}, PreviousSequence: 99, Payload: []byte("e")},
	}
	if _, err := store.AppendBatch(ctx, id, "node-a", 1, bad, permit); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("bad batch sequence was not rejected: %v", err)
	}
	if _, err := store.Latest(ctx, chunkD, permit); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed batch left its first entry committed: %v", err)
	}
	header, err = store.ReadRegionHead(ctx, id, permit)
	if err != nil || header.Sequence != 3 {
		t.Fatalf("failed batch consumed a sequence: %+v, %v", header, err)
	}
	good := []Write{bad[0], bad[1]}
	good[1].PreviousSequence = 0
	goodReceipts, err := store.AppendBatch(ctx, id, "node-a", 1, good, permit)
	if err != nil || len(goodReceipts) != 2 || goodReceipts[0].Sequence != 4 || goodReceipts[1].Sequence != 5 {
		t.Fatalf("corrected batch: %+v, %v", goodReceipts, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store = openJournal(t, path)
	replay, err = store.AppendBatch(ctx, id, "node-a", 1, writes, permit)
	if err != nil || len(replay) != 3 || replay[2] != receipts[2] {
		t.Fatalf("batch replay after restart: %+v, %v", replay, err)
	}
}
