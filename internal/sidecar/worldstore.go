package sidecar

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/committrace"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/worldstore"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// Version 0.2 adds chunk payload types, CommitBatch, and recovery head
	// reads. Keep it distinct from 0.1 so mismatched authority/sidecar peers
	// fail closed instead of silently treating non-CHUNK_DATA writes as chunks.
	WorldStoreProtocol          = "/loom/worldstore/0.2.0"
	WorldStoreChunkMessageLimit = worldstore.MaxPayloadBytes + (64 << 10)
	WorldStoreBatchMessageLimit = worldstore.MaxBatchPayloadBytes + (256 << 10)
	WorldStoreMessageLimit      = worldstore.MaxSnapshotBytes + (64 << 10)
	WorldDataMessageLimit       = worldstore.MaxWorldDataBytes + (64 << 10)
)

// WorldStoreAuthority serves durable data on a separate authenticated protocol.
// It shares the lease authority's Region order boundary, not its metadata store.
type WorldStoreAuthority struct {
	worldstorev1.UnimplementedWorldStoreServiceServer
	authority *authority.Service
	members   *authority.Membership
	store     worldStore
}

type worldStore interface {
	Append(context.Context, worldstore.Write, func() error) (worldstore.Receipt, error)
	AppendBatch(context.Context, region.ID, string, uint64, []worldstore.Write, func() error) ([]worldstore.Receipt, error)
	Latest(context.Context, worldstore.Chunk, func() error) (worldstore.Entry, error)
	AppendSnapshot(context.Context, worldstore.SnapshotWrite, func() error) (worldstore.SnapshotReceipt, error)
	LatestSnapshot(context.Context, region.ID, func() error) (worldstore.Snapshot, error)
	ReadRegionHead(context.Context, region.ID, func() error) (worldstore.RegionHead, error)
	ListRegionChunkHeads(context.Context, region.ID, func() error) (worldstore.RegionHead, []worldstore.ChunkHead, error)
	AppendWorldData(context.Context, worldstore.WorldDataWrite, func() error) (worldstore.WorldDataReceipt, error)
	ReadWorldData(context.Context, string, string, func() error) (worldstore.WorldData, error)
	ReadWorldHead(context.Context, string, func() error) (worldstore.WorldHead, error)
}

func NewWorldStoreAuthority(service *authority.Service, members *authority.Membership, store *worldstore.Store) (*WorldStoreAuthority, error) {
	if service == nil || members == nil || store == nil {
		return nil, errors.New("WorldStore requires a shared Region authority, worker allowlist, and data store")
	}
	return &WorldStoreAuthority{authority: service, members: members, store: store}, nil
}

func (service *WorldStoreAuthority) CommitChunk(ctx context.Context, request *worldstorev1.CommitChunkRequest) (*worldstorev1.ChunkReceipt, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	write, err := parseChunkWrite(nodeID, request)
	if err != nil {
		return nil, worldStoreError(err)
	}
	trace := committrace.New()
	trace.Set("region", fmt.Sprintf("%s/%d,%d", write.Chunk.Region.World, write.Chunk.Region.X, write.Chunk.Region.Z))
	trace.Set("epoch", strconv.FormatUint(write.Epoch, 10))
	ctx = committrace.With(ctx, trace)
	started := time.Now()
	var receipt worldstore.Receipt
	err = service.authority.WithWritableLease(ctx, nodeID, write.Chunk.Region, write.Epoch, func(authorize func() error) error {
		var err error
		receipt, err = service.store.Append(ctx, write, authorize)
		return err
	})
	logCommitTrace("WorldStore.CommitChunk", nodeID, started, len(write.Payload), trace, err)
	if err != nil {
		return nil, worldStoreError(err)
	}
	return chunkReceipt(write, receipt), nil
}

func (service *WorldStoreAuthority) CommitBatch(ctx context.Context, request *worldstorev1.CommitBatchRequest) (*worldstorev1.CommitBatchResponse, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	regionID, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	epoch := request.GetEpoch()
	writes, err := parseChunkBatch(nodeID, regionID, epoch, request)
	if err != nil {
		return nil, worldStoreError(err)
	}
	trace := committrace.New()
	trace.Set("region", fmt.Sprintf("%s/%d,%d", regionID.World, regionID.X, regionID.Z))
	trace.Set("epoch", strconv.FormatUint(epoch, 10))
	ctx = committrace.With(ctx, trace)
	started := time.Now()
	var receipts []worldstore.Receipt
	err = service.authority.WithWritableLease(ctx, nodeID, regionID, epoch, func(authorize func() error) error {
		var err error
		receipts, err = service.store.AppendBatch(ctx, regionID, nodeID, epoch, writes, authorize)
		return err
	})
	payloadBytes := 0
	for i := range writes {
		payloadBytes += len(writes[i].Payload)
	}
	logCommitTrace("WorldStore.CommitBatch", nodeID, started, payloadBytes, trace, err)
	if err != nil {
		return nil, worldStoreError(err)
	}
	if len(receipts) != len(writes) {
		return nil, status.Error(codes.Internal, "WorldStore batch returned the wrong receipt count")
	}
	response := &worldstorev1.CommitBatchResponse{Receipts: make([]*worldstorev1.ChunkReceipt, len(writes))}
	for i := range writes {
		response.Receipts[i] = chunkReceipt(writes[i], receipts[i])
	}
	return response, nil
}

func logCommitTrace(operation, nodeID string, started time.Time, payloadBytes int, trace *committrace.Trace, err error) {
	if trace == nil {
		return
	}
	meta, stages := trace.Snapshot()
	stageOrder := []string{"authority_order_rlock_wait", "store_mu_wait", "bbolt_tx_start_wait", "authorize", "append_tx", "bbolt_commit_tail", "bbolt_update_total"}
	parts := make([]string, 0, len(stageOrder))
	for _, name := range stageOrder {
		if duration, ok := stages[name]; ok {
			parts = append(parts, name+"="+strconv.FormatInt(duration.Milliseconds(), 10))
		}
	}
	code := "OK"
	if err != nil {
		code = status.Code(err).String()
	}
	log.Printf("LOOM_WORLDSTORE_COMMIT operation=%s node=%s region=%s epoch=%s bytes=%d code=%s duration_ms=%d stages=%s",
		operation, nodeID, meta["region"], meta["epoch"], payloadBytes, code, time.Since(started).Milliseconds(), strings.Join(parts, ","))
}

func (service *WorldStoreAuthority) ReadChunk(ctx context.Context, request *worldstorev1.ReadChunkRequest) (*worldstorev1.StoredChunk, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return service.readChunk(ctx, nodeID, request)
}

func (service *WorldStoreAuthority) readChunk(ctx context.Context, nodeID string, request *worldstorev1.ReadChunkRequest) (*worldstorev1.StoredChunk, error) {
	chunk, err := parseChunk(request.GetChunk())
	if err != nil {
		return nil, worldStoreError(err)
	}
	// A read is admitted by a live lease but does not retain the ownership order
	// boundary while the journal reads and copies its payload.
	if _, err := service.authority.AuthorizeWrite(ctx, nodeID, chunk.Region, request.GetEpoch()); err != nil {
		return nil, worldStoreError(err)
	}
	entry, err := service.store.Latest(ctx, chunk, func() error { return nil })
	if err != nil {
		return nil, worldStoreError(err)
	}
	if entry.Write.Epoch > request.GetEpoch() {
		return nil, status.Error(codes.FailedPrecondition, "journal epoch is ahead of the Region lease")
	}
	return &worldstorev1.StoredChunk{Receipt: chunkReceipt(entry.Write, entry.Receipt), Payload: entry.Write.Payload}, nil
}

func (service *WorldStoreAuthority) ReadRegionHead(ctx context.Context, request *worldstorev1.ReadRegionHeadRequest) (*worldstorev1.RegionHead, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return service.readRegionHead(ctx, nodeID, request)
}

func (service *WorldStoreAuthority) readRegionHead(ctx context.Context, nodeID string, request *worldstorev1.ReadRegionHeadRequest) (*worldstorev1.RegionHead, error) {
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	if _, err := service.authority.AuthorizeWrite(ctx, nodeID, id, request.GetEpoch()); err != nil {
		return nil, worldStoreError(err)
	}
	head, err := service.store.ReadRegionHead(ctx, id, func() error { return nil })
	if err != nil {
		return nil, worldStoreError(err)
	}
	if head.WrittenEpoch > request.GetEpoch() {
		return nil, status.Error(codes.FailedPrecondition, "journal epoch is ahead of the Region lease")
	}
	return regionHeadProto(head), nil
}

func (service *WorldStoreAuthority) ListRegionChunkHeads(ctx context.Context, request *worldstorev1.ListRegionChunkHeadsRequest) (*worldstorev1.ListRegionChunkHeadsResponse, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	if _, err := service.authority.AuthorizeWrite(ctx, nodeID, id, request.GetEpoch()); err != nil {
		return nil, worldStoreError(err)
	}
	head, chunks, err := service.store.ListRegionChunkHeads(ctx, id, func() error { return nil })
	if err != nil {
		return nil, worldStoreError(err)
	}
	if head.WrittenEpoch > request.GetEpoch() {
		return nil, status.Error(codes.FailedPrecondition, "journal epoch is ahead of the Region lease")
	}
	response := &worldstorev1.ListRegionChunkHeadsResponse{Region: regionToProto(head.Region), RegionSequence: head.Sequence,
		SnapshotSequence: head.SnapshotSequence, WrittenEpoch: head.WrittenEpoch, WriterNodeId: head.Writer}
	for _, chunk := range chunks {
		response.Chunks = append(response.Chunks, &worldstorev1.ChunkHead{
			Chunk: &worldstorev1.Chunk{Region: regionToProto(chunk.Chunk.Region), X: chunk.Chunk.X, Z: chunk.Chunk.Z,
				Type: chunkTypeToProto(chunk.Chunk.Type)},
			Sequence: chunk.Sequence, WrittenEpoch: chunk.WrittenEpoch,
		})
	}
	return response, nil
}

func (service *WorldStoreAuthority) CommitRegionSnapshot(ctx context.Context, request *worldstorev1.CommitRegionSnapshotRequest) (*worldstorev1.RegionSnapshotReceipt, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	write, err := parseSnapshotWrite(nodeID, request)
	if err != nil {
		return nil, worldStoreError(err)
	}
	var receipt worldstore.SnapshotReceipt
	err = service.authority.WithWritableLease(ctx, nodeID, write.Region, write.Epoch, func(authorize func() error) error {
		var err error
		receipt, err = service.store.AppendSnapshot(ctx, write, authorize)
		return err
	})
	if err != nil {
		return nil, worldStoreError(err)
	}
	return snapshotReceipt(write, receipt), nil
}

func (service *WorldStoreAuthority) ReadLatestRegionSnapshot(ctx context.Context, request *worldstorev1.ReadLatestRegionSnapshotRequest) (*worldstorev1.StoredRegionSnapshot, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	if _, err := service.authority.AuthorizeWrite(ctx, nodeID, id, request.GetEpoch()); err != nil {
		return nil, worldStoreError(err)
	}
	snapshot, err := service.store.LatestSnapshot(ctx, id, func() error { return nil })
	if err != nil {
		return nil, worldStoreError(err)
	}
	if snapshot.Write.Epoch > request.GetEpoch() {
		return nil, status.Error(codes.FailedPrecondition, "snapshot epoch is ahead of the Region lease")
	}
	return &worldstorev1.StoredRegionSnapshot{
		Receipt: snapshotReceipt(snapshot.Write, snapshot.Receipt), Payload: snapshot.Write.Payload,
	}, nil
}

// WorldStoreProxy serves only the JVM loopback interface. It never stores data.
type WorldStoreProxy struct {
	worldstorev1.UnimplementedWorldStoreServiceServer
	nodeID             string
	upstream           atomic.Pointer[worldstorev1.WorldStoreServiceClient]
	timeout            time.Duration
	observer           *UpstreamObserver
	commitCircuitUntil atomic.Int64
}

const commitCircuitCooldown = 5 * time.Second

func (proxy *WorldStoreProxy) commitCircuitOpen() bool {
	until := proxy.commitCircuitUntil.Load()
	return until != 0 && time.Now().UnixNano() < until
}

func (proxy *WorldStoreProxy) recordCommitResult(err error) {
	if err == nil {
		proxy.commitCircuitUntil.Store(0)
		return
	}
	// Only an explicit transport failure opens the circuit. Handler slowness or
	// a caller-side deadline/cancel must not fail-fast unrelated regions; the
	// JVM's bounded deadline already limits that call.
	if status.Code(err) != codes.Unavailable {
		return
	}
	until := time.Now().Add(commitCircuitCooldown).UnixNano()
	previous := proxy.commitCircuitUntil.Swap(until)
	if previous == 0 || previous < time.Now().UnixNano() {
		log.Printf("LOOM_SIDECAR_WORLDSTORE_CIRCUIT node=%s event=open cooldown_ms=%d code=%s", proxy.nodeID, commitCircuitCooldown.Milliseconds(), status.Code(err).String())
	}
}

func (proxy *WorldStoreProxy) upstreamClient() worldstorev1.WorldStoreServiceClient {
	if current := proxy.upstream.Load(); current != nil {
		return *current
	}
	return nil
}

// SetUpstream swaps the shared upstream client without closing in-flight RPCs.
// It supports make-before-break transport rebinding (for example relay to direct).
func (proxy *WorldStoreProxy) SetUpstream(client worldstorev1.WorldStoreServiceClient) {
	if client == nil {
		return
	}
	proxy.upstream.Store(&client)
	proxy.commitCircuitUntil.Store(0)
}

func NewWorldStoreProxy(nodeID string, upstream worldstorev1.WorldStoreServiceClient, options ...ProxyOption) (*WorldStoreProxy, error) {
	if !authority.ValidNodeID(nodeID) || upstream == nil {
		return nil, errors.New("WorldStore proxy requires a worker node ID and shared upstream")
	}
	resolved, err := resolveProxyOptions(options)
	if err != nil {
		return nil, err
	}
	proxy := &WorldStoreProxy{nodeID: nodeID, timeout: resolved.timeout, observer: resolved.observer}
	proxy.upstream.Store(&upstream)
	return proxy, nil
}

func (proxy *WorldStoreProxy) CommitChunk(ctx context.Context, request *worldstorev1.CommitChunkRequest) (*worldstorev1.ChunkReceipt, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseChunkWrite(proxy.nodeID, request); err != nil {
		return nil, worldStoreError(err)
	}
	if proxy.commitCircuitOpen() {
		return nil, status.Error(codes.Unavailable, "WorldStore data path temporarily unavailable (circuit open)")
	}
	receipt, err := callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.CommitChunk", func(ctx context.Context) (*worldstorev1.ChunkReceipt, error) {
		client := proxy.upstreamClient()
		if client == nil {
			return nil, status.Error(codes.Unavailable, "WorldStore upstream is not configured")
		}
		receipt, err := client.CommitChunk(ctx, request, grpc.MaxCallSendMsgSize(WorldStoreChunkMessageLimit))
		if status.Code(err) != codes.Unavailable || ctx.Err() != nil {
			return receipt, err
		}
		// A transport failure can leave the outcome unknown. The authority
		// commits idempotently by (Region, Writer, OperationID), so one bounded
		// retry with the exact same request is safe and can recover transparently
		// after a reconnect. All other errors are returned unchanged.
		timer := time.NewTimer(100 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return receipt, err
		case <-timer.C:
		}
		retryClient := proxy.upstreamClient()
		if retryClient == nil {
			return nil, status.Error(codes.Unavailable, "WorldStore upstream is not configured")
		}
		return retryClient.CommitChunk(ctx, request, grpc.MaxCallSendMsgSize(WorldStoreChunkMessageLimit))
	})
	proxy.recordCommitResult(err)
	return receipt, err
}

func (proxy *WorldStoreProxy) CommitBatch(ctx context.Context, request *worldstorev1.CommitBatchRequest) (*worldstorev1.CommitBatchResponse, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	regionID, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	if _, err := parseChunkBatch(proxy.nodeID, regionID, request.GetEpoch(), request); err != nil {
		return nil, worldStoreError(err)
	}
	if proxy.commitCircuitOpen() {
		return nil, status.Error(codes.Unavailable, "WorldStore data path temporarily unavailable (circuit open)")
	}
	response, err := callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.CommitBatch", func(ctx context.Context) (*worldstorev1.CommitBatchResponse, error) {
		return proxy.upstreamClient().CommitBatch(ctx, request, grpc.MaxCallSendMsgSize(WorldStoreBatchMessageLimit))
	})
	proxy.recordCommitResult(err)
	return response, err
}

func (proxy *WorldStoreProxy) ReadChunk(ctx context.Context, request *worldstorev1.ReadChunkRequest) (*worldstorev1.StoredChunk, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseChunk(request.GetChunk()); err != nil {
		return nil, worldStoreError(err)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.ReadChunk", func(ctx context.Context) (*worldstorev1.StoredChunk, error) {
		return proxy.upstreamClient().ReadChunk(ctx, request, grpc.MaxCallRecvMsgSize(WorldStoreChunkMessageLimit))
	})
}

func (proxy *WorldStoreProxy) ReadRegionHead(ctx context.Context, request *worldstorev1.ReadRegionHeadRequest) (*worldstorev1.RegionHead, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseRegion(request.GetRegion()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.ReadRegionHead", func(ctx context.Context) (*worldstorev1.RegionHead, error) {
		return proxy.upstreamClient().ReadRegionHead(ctx, request)
	})
}

func (proxy *WorldStoreProxy) ListRegionChunkHeads(ctx context.Context, request *worldstorev1.ListRegionChunkHeadsRequest) (*worldstorev1.ListRegionChunkHeadsResponse, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseRegion(request.GetRegion()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.ListRegionChunkHeads", func(ctx context.Context) (*worldstorev1.ListRegionChunkHeadsResponse, error) {
		return proxy.upstreamClient().ListRegionChunkHeads(ctx, request)
	})
}

func (proxy *WorldStoreProxy) CommitRegionSnapshot(ctx context.Context, request *worldstorev1.CommitRegionSnapshotRequest) (*worldstorev1.RegionSnapshotReceipt, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseSnapshotWrite(proxy.nodeID, request); err != nil {
		return nil, worldStoreError(err)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.CommitRegionSnapshot", func(ctx context.Context) (*worldstorev1.RegionSnapshotReceipt, error) {
		return proxy.upstreamClient().CommitRegionSnapshot(ctx, request, grpc.MaxCallSendMsgSize(WorldStoreMessageLimit))
	})
}

func (proxy *WorldStoreProxy) ReadLatestRegionSnapshot(ctx context.Context, request *worldstorev1.ReadLatestRegionSnapshotRequest) (*worldstorev1.StoredRegionSnapshot, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseRegion(request.GetRegion()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.ReadLatestRegionSnapshot", func(ctx context.Context) (*worldstorev1.StoredRegionSnapshot, error) {
		return proxy.upstreamClient().ReadLatestRegionSnapshot(ctx, request, grpc.MaxCallRecvMsgSize(WorldStoreMessageLimit))
	})
}

func parseSnapshotWrite(nodeID string, request *worldstorev1.CommitRegionSnapshotRequest) (worldstore.SnapshotWrite, error) {
	id, err := parseRegion(request.GetRegion())
	if err != nil || request.GetPayloadFormat() != worldstore.SnapshotFormatV1 {
		return worldstore.SnapshotWrite{}, worldstore.ErrInvalid
	}
	var operation [16]byte
	if len(request.GetOperationId()) != len(operation) {
		return worldstore.SnapshotWrite{}, worldstore.ErrInvalid
	}
	copy(operation[:], request.GetOperationId())
	write := worldstore.SnapshotWrite{
		Region: id, Writer: nodeID, Epoch: request.GetEpoch(), OperationID: operation,
		PreviousSequence: request.GetPreviousSequence(), ChunkCount: request.GetChunkCount(), Payload: request.GetPayload(),
	}
	return write, write.Validate()
}

func parseChunkWrite(nodeID string, request *worldstorev1.CommitChunkRequest) (worldstore.Write, error) {
	chunk, err := parseChunk(request.GetChunk())
	if err != nil {
		return worldstore.Write{}, err
	}
	var id [16]byte
	if len(request.GetOperationId()) != len(id) {
		return worldstore.Write{}, worldstore.ErrInvalid
	}
	copy(id[:], request.GetOperationId())
	write := worldstore.Write{Chunk: chunk, Writer: nodeID, Epoch: request.GetEpoch(), OperationID: id,
		PreviousSequence: request.GetPreviousSequence(), Payload: request.GetPayload()}
	return write, write.Validate()
}

func parseChunkBatch(nodeID string, regionID region.ID, epoch uint64, request *worldstorev1.CommitBatchRequest) ([]worldstore.Write, error) {
	entries := request.GetEntries()
	if len(entries) == 0 || len(entries) > worldstore.MaxBatchEntries {
		return nil, worldstore.ErrInvalid
	}
	writes := make([]worldstore.Write, 0, len(entries))
	totalPayload := 0
	for _, entry := range entries {
		chunk, err := parseChunk(entry.GetChunk())
		if err != nil || chunk.Region != regionID {
			return nil, worldstore.ErrInvalid
		}
		var id [16]byte
		if len(entry.GetOperationId()) != len(id) {
			return nil, worldstore.ErrInvalid
		}
		copy(id[:], entry.GetOperationId())
		write := worldstore.Write{Chunk: chunk, Writer: nodeID, Epoch: epoch, OperationID: id,
			PreviousSequence: entry.GetPreviousSequence(), Payload: entry.GetPayload()}
		if err := write.Validate(); err != nil {
			return nil, err
		}
		totalPayload += len(write.Payload)
		if totalPayload > worldstore.MaxBatchPayloadBytes {
			return nil, worldstore.ErrInvalid
		}
		writes = append(writes, write)
	}
	return writes, nil
}

func parseChunk(message *worldstorev1.Chunk) (worldstore.Chunk, error) {
	id, err := parseRegion(message.GetRegion())
	if err != nil {
		return worldstore.Chunk{}, worldstore.ErrInvalid
	}
	chunkType, err := parseChunkType(message.GetType())
	if err != nil {
		return worldstore.Chunk{}, err
	}
	chunk := worldstore.Chunk{Region: id, Type: chunkType, X: message.GetX(), Z: message.GetZ()}
	return chunk, chunk.Validate()
}

func parseChunkType(kind worldstorev1.ChunkType) (worldstore.ChunkType, error) {
	switch kind {
	case worldstorev1.ChunkType_CHUNK_DATA:
		return worldstore.ChunkData, nil
	case worldstorev1.ChunkType_ENTITY_DATA:
		return worldstore.EntityData, nil
	case worldstorev1.ChunkType_POI_DATA:
		return worldstore.POIData, nil
	default:
		return 0, worldstore.ErrInvalid
	}
}

func chunkTypeToProto(kind worldstore.ChunkType) worldstorev1.ChunkType {
	switch kind {
	case worldstore.EntityData:
		return worldstorev1.ChunkType_ENTITY_DATA
	case worldstore.POIData:
		return worldstorev1.ChunkType_POI_DATA
	default:
		return worldstorev1.ChunkType_CHUNK_DATA
	}
}

func chunkReceipt(write worldstore.Write, receipt worldstore.Receipt) *worldstorev1.ChunkReceipt {
	return &worldstorev1.ChunkReceipt{
		Chunk: &worldstorev1.Chunk{Region: regionToProto(write.Chunk.Region), X: write.Chunk.X, Z: write.Chunk.Z,
			Type: chunkTypeToProto(write.Chunk.Type)},
		WrittenEpoch: write.Epoch, OperationId: write.OperationID[:], Sequence: receipt.Sequence, Checksum: receipt.Checksum[:],
	}
}

func regionHeadProto(head worldstore.RegionHead) *worldstorev1.RegionHead {
	return &worldstorev1.RegionHead{Region: regionToProto(head.Region), RegionSequence: head.Sequence,
		SnapshotSequence: head.SnapshotSequence, WrittenEpoch: head.WrittenEpoch, WriterNodeId: head.Writer}
}

func snapshotReceipt(write worldstore.SnapshotWrite, receipt worldstore.SnapshotReceipt) *worldstorev1.RegionSnapshotReceipt {
	return &worldstorev1.RegionSnapshotReceipt{
		Region: regionToProto(write.Region), WrittenEpoch: write.Epoch, OperationId: write.OperationID[:],
		Sequence: receipt.Sequence, Checksum: receipt.Checksum[:], WriterNodeId: write.Writer, ChunkCount: write.ChunkCount,
	}
}

func worldStoreError(err error) error {
	switch {
	case errors.Is(err, worldstore.ErrInvalid), errors.Is(err, authority.ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, worldstore.ErrRequestConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, worldstore.ErrVersionConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, worldstore.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, worldstore.ErrExhausted):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, worldstore.ErrCorrupt):
		log.Printf("WorldStore integrity check failed: %v", err)
		return status.Error(codes.DataLoss, "corrupt WorldStore state")
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return regionError(err)
	}
}
