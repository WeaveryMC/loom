package worldstore

import (
	"context"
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
	duplicateOperation := []Write{writes[0], {Chunk: chunkC, Writer: "node-a", Epoch: 1, OperationID: writes[0].OperationID, Payload: []byte("other")}}
	if _, err := store.AppendBatch(ctx, id, "node-a", 1, duplicateOperation, permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate operation ID in batch was not rejected: %v", err)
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

func TestAppendBatchRejectsDeniedAuthorizeAndCancelledContext(t *testing.T) {
	id := region.ID{World: "minecraft:overworld", X: 1, Z: -1}
	base := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	write := Write{Chunk: base, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte("payload")}
	store := openJournal(t, t.TempDir())
	denied := errors.New("lease expired")
	if _, err := store.AppendBatch(t.Context(), id, "node-a", 1, []Write{write}, func() error { return denied }); !errors.Is(err, denied) {
		t.Fatalf("denied authorize was not returned: %v", err)
	}
	header, err := store.ReadRegionHead(t.Context(), id, func() error { return nil })
	if err != nil || header.Sequence != 0 {
		t.Fatalf("denied authorize consumed a sequence: %+v, %v", header, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := store.AppendBatch(ctx, id, "node-a", 1, []Write{write}, func() error { return nil }); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled context was not returned: %v", err)
	}
}

func TestAppendBatchEntryAndPayloadLimits(t *testing.T) {
	id := region.ID{World: "minecraft:overworld"}
	base := Chunk{Region: id, X: int32(id.X << RegionShift), Z: int32(id.Z << RegionShift)}
	permit := func() error { return nil }
	makeWrites := func(count int) []Write {
		writes := make([]Write, count)
		for i := range writes {
			chunk := base
			if i < 64 {
				chunk.X += int32(i % 8)
				chunk.Z += int32(i / 8)
			} else {
				chunk.Type = EntityData
			}
			writes[i] = Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{byte(i + 1)}, Payload: []byte("x")}
		}
		return writes
	}
	store := openJournal(t, t.TempDir())
	if _, err := store.AppendBatch(t.Context(), id, "node-a", 1, makeWrites(65), permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("65-entry batch was accepted: %v", err)
	}
	receipts, err := store.AppendBatch(t.Context(), id, "node-a", 1, makeWrites(64), permit)
	if err != nil || len(receipts) != 64 || receipts[63].Sequence != 64 {
		t.Fatalf("64-entry batch: %d receipts, %v", len(receipts), err)
	}
	large := make([]Write, 2)
	for i := range large {
		chunk := base
		chunk.Type = EntityData
		chunk.X += int32(i)
		large[i] = Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{byte(i + 100)}, Payload: make([]byte, 2<<20)}
	}
	if _, err := store.AppendBatch(t.Context(), id, "node-a", 1, large, permit); err != nil {
		t.Fatalf("4 MiB exact batch was rejected: %v", err)
	}
	large[0].Chunk.X += 2
	large[1].Chunk.X += 2
	large[1].OperationID = [16]byte{byte(101)}
	large[1].PreviousSequence = 0
	for i := range large {
		large[i].OperationID = [16]byte{byte(102 + i)}
		large[i].Payload = make([]byte, (2<<20)+1)
	}
	if _, err := store.AppendBatch(t.Context(), id, "node-a", 1, large, permit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("over-limit batch payload was accepted: %v", err)
	}
}
