package sidecar

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/worldstore"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
)

type blockingReadWorldStore struct {
	entry   worldstore.Entry
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (store *blockingReadWorldStore) Append(context.Context, worldstore.Write, func() error) (worldstore.Receipt, error) {
	return worldstore.Receipt{}, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) AppendSnapshot(context.Context, worldstore.SnapshotWrite, func() error) (worldstore.SnapshotReceipt, error) {
	return worldstore.SnapshotReceipt{}, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) AppendBatch(context.Context, region.ID, string, uint64, []worldstore.Write, func() error) ([]worldstore.Receipt, error) {
	return nil, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) LatestSnapshot(context.Context, region.ID, func() error) (worldstore.Snapshot, error) {
	return worldstore.Snapshot{}, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) ReadRegionHead(context.Context, region.ID, func() error) (worldstore.RegionHead, error) {
	return worldstore.RegionHead{}, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) ListRegionChunkHeads(context.Context, region.ID, func() error) (worldstore.RegionHead, []worldstore.ChunkHead, error) {
	return worldstore.RegionHead{}, nil, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) AppendWorldData(context.Context, worldstore.WorldDataWrite, func() error) (worldstore.WorldDataReceipt, error) {
	return worldstore.WorldDataReceipt{}, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) ReadWorldData(context.Context, string, string, func() error) (worldstore.WorldData, error) {
	return worldstore.WorldData{}, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) ReadWorldHead(context.Context, string, func() error) (worldstore.WorldHead, error) {
	return worldstore.WorldHead{}, worldstore.ErrInvalid
}

func (store *blockingReadWorldStore) Latest(ctx context.Context, _ worldstore.Chunk, authorize func() error) (worldstore.Entry, error) {
	if err := authorize(); err != nil {
		return worldstore.Entry{}, err
	}
	store.once.Do(func() { close(store.entered) })
	select {
	case <-store.release:
		return store.entry, nil
	case <-ctx.Done():
		return worldstore.Entry{}, ctx.Err()
	}
}

func TestReadChunkDoesNotHoldRegionOrderThroughPayloadRead(t *testing.T) {
	ctx := context.Background()
	store, err := authority.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	leases, err := authority.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	id := region.ID{World: "minecraft:overworld"}
	lease, err := leases.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	chunk := worldstore.Chunk{Region: id}
	journal := &blockingReadWorldStore{
		entry: worldstore.Entry{
			Write:   worldstore.Write{Chunk: chunk, Writer: "node-a", Epoch: lease.Epoch, OperationID: [16]byte{1}, Payload: []byte("chunk payload")},
			Receipt: worldstore.Receipt{Sequence: 1, Checksum: [32]byte{2}},
		},
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	var releaseOnce sync.Once
	releaseRead := func() { releaseOnce.Do(func() { close(journal.release) }) }
	defer releaseRead()
	service := &WorldStoreAuthority{authority: leases, store: journal}
	request := &worldstorev1.ReadChunkRequest{
		NodeId: "node-a",
		Chunk:  &worldstorev1.Chunk{Region: regionToProto(id)},
		Epoch:  lease.Epoch,
	}
	type readResult struct {
		entry *worldstorev1.StoredChunk
		err   error
	}
	read := make(chan readResult, 1)
	go func() {
		entry, err := service.readChunk(ctx, "node-a", request)
		read <- readResult{entry: entry, err: err}
	}()
	select {
	case <-journal.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("read did not enter the journal")
	}

	// An Acquire retry takes the exclusive transition lock even though it does
	// not change the record. It must not wait for the journal payload read.
	acquired := make(chan error, 1)
	go func() {
		_, err := leases.Acquire(ctx, "node-a", id, time.Minute)
		acquired <- err
	}()
	select {
	case err := <-acquired:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Region acquisition waited for a journal read")
	}
	select {
	case result := <-read:
		t.Fatalf("blocked journal read returned early: %+v", result)
	default:
	}

	releaseRead()
	select {
	case result := <-read:
		if result.err != nil {
			t.Fatal(result.err)
		}
		if string(result.entry.GetPayload()) != "chunk payload" || result.entry.GetReceipt().GetSequence() != 1 {
			t.Fatalf("unexpected stored chunk: %+v", result.entry)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("journal read did not finish")
	}
}

func TestWorldStoreChunkTypeRoundTrip(t *testing.T) {
	id := region.ID{World: "minecraft:overworld"}
	cases := []struct {
		proto    worldstorev1.ChunkType
		internal worldstore.ChunkType
	}{
		{worldstorev1.ChunkType_CHUNK_DATA, worldstore.ChunkData},
		{worldstorev1.ChunkType_ENTITY_DATA, worldstore.EntityData},
		{worldstorev1.ChunkType_POI_DATA, worldstore.POIData},
	}
	for _, tc := range cases {
		chunk, err := parseChunk(&worldstorev1.Chunk{Region: regionToProto(id), X: 1, Z: 1, Type: tc.proto})
		if err != nil {
			t.Fatalf("parse %s: %v", tc.proto, err)
		}
		if chunk.Type != tc.internal {
			t.Fatalf("parsed %s as %s", tc.proto, chunk.Type)
		}
		write := worldstore.Write{Chunk: chunk, Writer: "node-a", Epoch: 1, OperationID: [16]byte{1}, Payload: []byte(tc.internal.String())}
		receipt := chunkReceipt(write, worldstore.Receipt{Sequence: 1})
		if receipt.GetChunk().GetType() != tc.proto || receipt.GetChunk().GetX() != 1 || receipt.GetChunk().GetZ() != 1 {
			t.Fatalf("receipt round trip for %s: %+v", tc.proto, receipt.GetChunk())
		}
	}
	if _, err := parseChunk(&worldstorev1.Chunk{Region: regionToProto(id), X: 1, Z: 1, Type: worldstorev1.ChunkType(9)}); err == nil {
		t.Fatal("unsupported proto chunk type was accepted")
	}
}

func TestParseChunkBatchValidatesEntries(t *testing.T) {
	id := region.ID{World: "minecraft:overworld"}
	operation := make([]byte, 16)
	operation[0] = 1
	entry := &worldstorev1.CommitBatchEntry{
		Chunk:            &worldstorev1.Chunk{Region: regionToProto(id), X: 1, Z: 1, Type: worldstorev1.ChunkType_ENTITY_DATA},
		OperationId:      operation,
		PreviousSequence: 0,
		Payload:          []byte("entity payload"),
	}
	request := &worldstorev1.CommitBatchRequest{NodeId: "node-a", Region: regionToProto(id), Epoch: 1, Entries: []*worldstorev1.CommitBatchEntry{entry}}
	writes, err := parseChunkBatch("node-a", id, 1, request)
	if err != nil || len(writes) != 1 || writes[0].Chunk.Type != worldstore.EntityData || writes[0].Writer != "node-a" {
		t.Fatalf("parse batch: %+v, %v", writes, err)
	}
	if _, err := parseChunkBatch("node-a", id, 1, &worldstorev1.CommitBatchRequest{Region: regionToProto(id)}); err == nil {
		t.Fatal("empty batch was accepted")
	}
	other := region.ID{World: "minecraft:the_nether"}
	if _, err := parseChunkBatch("node-a", other, 1, request); err == nil {
		t.Fatal("chunk from another Region was accepted")
	}
}
