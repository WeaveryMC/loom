package sidecar

import (
	"context"
	"errors"
	"log"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/worldstore"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	WorldStoreProtocol          = "/loom/worldstore/0.1.0"
	WorldStoreChunkMessageLimit = worldstore.MaxPayloadBytes + (64 << 10)
	WorldStoreMessageLimit      = worldstore.MaxSnapshotBytes + (64 << 10)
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
	Latest(context.Context, worldstore.Chunk, func() error) (worldstore.Entry, error)
	AppendSnapshot(context.Context, worldstore.SnapshotWrite, func() error) (worldstore.SnapshotReceipt, error)
	LatestSnapshot(context.Context, region.ID, func() error) (worldstore.Snapshot, error)
	ReadRegionHead(context.Context, region.ID, func() error) (worldstore.RegionHead, error)
	ListRegionChunkHeads(context.Context, region.ID, func() error) (worldstore.RegionHead, []worldstore.ChunkHead, error)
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
	var receipt worldstore.Receipt
	err = service.authority.WithWritableLease(ctx, nodeID, write.Chunk.Region, write.Epoch, func(authorize func() error) error {
		var err error
		receipt, err = service.store.Append(ctx, write, authorize)
		return err
	})
	if err != nil {
		return nil, worldStoreError(err)
	}
	return chunkReceipt(write, receipt), nil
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
	nodeID   string
	upstream worldstorev1.WorldStoreServiceClient
}

func NewWorldStoreProxy(nodeID string, upstream worldstorev1.WorldStoreServiceClient) (*WorldStoreProxy, error) {
	if !authority.ValidNodeID(nodeID) || upstream == nil {
		return nil, errors.New("WorldStore proxy requires a worker node ID and shared upstream")
	}
	return &WorldStoreProxy{nodeID: nodeID, upstream: upstream}, nil
}

func (proxy *WorldStoreProxy) CommitChunk(ctx context.Context, request *worldstorev1.CommitChunkRequest) (*worldstorev1.ChunkReceipt, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseChunkWrite(proxy.nodeID, request); err != nil {
		return nil, worldStoreError(err)
	}
	ctx, cancel := context.WithTimeout(ctx, authorityTimeout)
	defer cancel()
	return proxy.upstream.CommitChunk(ctx, request, grpc.MaxCallSendMsgSize(WorldStoreChunkMessageLimit))
}

func (proxy *WorldStoreProxy) ReadChunk(ctx context.Context, request *worldstorev1.ReadChunkRequest) (*worldstorev1.StoredChunk, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseChunk(request.GetChunk()); err != nil {
		return nil, worldStoreError(err)
	}
	ctx, cancel := context.WithTimeout(ctx, authorityTimeout)
	defer cancel()
	return proxy.upstream.ReadChunk(ctx, request, grpc.MaxCallRecvMsgSize(WorldStoreChunkMessageLimit))
}

func (proxy *WorldStoreProxy) ReadRegionHead(ctx context.Context, request *worldstorev1.ReadRegionHeadRequest) (*worldstorev1.RegionHead, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseRegion(request.GetRegion()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, authorityTimeout)
	defer cancel()
	return proxy.upstream.ReadRegionHead(ctx, request)
}

func (proxy *WorldStoreProxy) ListRegionChunkHeads(ctx context.Context, request *worldstorev1.ListRegionChunkHeadsRequest) (*worldstorev1.ListRegionChunkHeadsResponse, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseRegion(request.GetRegion()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, authorityTimeout)
	defer cancel()
	return proxy.upstream.ListRegionChunkHeads(ctx, request)
}

func (proxy *WorldStoreProxy) CommitRegionSnapshot(ctx context.Context, request *worldstorev1.CommitRegionSnapshotRequest) (*worldstorev1.RegionSnapshotReceipt, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseSnapshotWrite(proxy.nodeID, request); err != nil {
		return nil, worldStoreError(err)
	}
	ctx, cancel := context.WithTimeout(ctx, authorityTimeout)
	defer cancel()
	return proxy.upstream.CommitRegionSnapshot(ctx, request, grpc.MaxCallSendMsgSize(WorldStoreMessageLimit))
}

func (proxy *WorldStoreProxy) ReadLatestRegionSnapshot(ctx context.Context, request *worldstorev1.ReadLatestRegionSnapshotRequest) (*worldstorev1.StoredRegionSnapshot, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseRegion(request.GetRegion()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	ctx, cancel := context.WithTimeout(ctx, authorityTimeout)
	defer cancel()
	return proxy.upstream.ReadLatestRegionSnapshot(ctx, request, grpc.MaxCallRecvMsgSize(WorldStoreMessageLimit))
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
