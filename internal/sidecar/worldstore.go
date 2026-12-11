package sidecar

import (
	"context"
	"errors"
	"log"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/worldstore"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	WorldStoreProtocol     = "/loom/worldstore/0.1.0"
	WorldStoreMessageLimit = worldstore.MaxPayloadBytes + (64 << 10)
)

// WorldStoreAuthority serves durable data on a separate authenticated protocol.
// It shares the lease authority's Region order boundary, not its metadata store.
type WorldStoreAuthority struct {
	worldstorev1.UnimplementedWorldStoreServiceServer
	authority *authority.Service
	members   *authority.Membership
	store     *worldstore.Store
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
	chunk, err := parseChunk(request.GetChunk())
	if err != nil {
		return nil, worldStoreError(err)
	}
	var entry worldstore.Entry
	err = service.authority.WithWritableLease(ctx, nodeID, chunk.Region, request.GetEpoch(), func(authorize func() error) error {
		var err error
		entry, err = service.store.Latest(ctx, chunk, authorize)
		return err
	})
	if err != nil {
		return nil, worldStoreError(err)
	}
	if entry.Write.Epoch > request.GetEpoch() {
		return nil, status.Error(codes.FailedPrecondition, "journal epoch is ahead of the Region lease")
	}
	return &worldstorev1.StoredChunk{Receipt: chunkReceipt(entry.Write, entry.Receipt), Payload: entry.Write.Payload}, nil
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
	return proxy.upstream.CommitChunk(ctx, request, grpc.MaxCallSendMsgSize(WorldStoreMessageLimit))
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
	return proxy.upstream.ReadChunk(ctx, request, grpc.MaxCallRecvMsgSize(WorldStoreMessageLimit))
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
	chunk := worldstore.Chunk{Region: id, X: message.GetX(), Z: message.GetZ()}
	return chunk, chunk.Validate()
}

func chunkReceipt(write worldstore.Write, receipt worldstore.Receipt) *worldstorev1.ChunkReceipt {
	return &worldstorev1.ChunkReceipt{
		Chunk:        &worldstorev1.Chunk{Region: regionToProto(write.Chunk.Region), X: write.Chunk.X, Z: write.Chunk.Z},
		WrittenEpoch: write.Epoch, OperationId: write.OperationID[:], Sequence: receipt.Sequence, Checksum: receipt.Checksum[:],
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
