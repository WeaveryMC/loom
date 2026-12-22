package sidecar

import (
	"context"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/worldstore"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// worldDataAnchor is the spawn Region used to authorize world metadata. It
// shares the existing Region lease/placement fence; the metadata key itself is
// independent of chunk sequences.
func worldDataAnchor(world string) (region.ID, error) {
	if err := worldstore.ValidateWorldDataWorld(world); err != nil {
		return region.ID{}, worldstore.ErrInvalid
	}
	return region.ID{World: world, X: 0, Z: 0}, nil
}

func parseWorldDataWrite(nodeID string, request *worldstorev1.CommitWorldDataRequest) (worldstore.WorldDataWrite, error) {
	if err := worldstore.ValidateWorldDataIdentity(request.GetWorld(), request.GetName()); err != nil {
		return worldstore.WorldDataWrite{}, worldstore.ErrInvalid
	}
	var operation [16]byte
	if len(request.GetOperationId()) != len(operation) {
		return worldstore.WorldDataWrite{}, worldstore.ErrInvalid
	}
	copy(operation[:], request.GetOperationId())
	write := worldstore.WorldDataWrite{
		World: request.GetWorld(), Name: request.GetName(), Writer: nodeID, Epoch: request.GetEpoch(),
		OperationID: operation, PreviousSequence: request.GetPreviousSequence(), Payload: request.GetPayload(),
	}
	return write, write.Validate()
}

func (service *WorldStoreAuthority) CommitWorldData(ctx context.Context, request *worldstorev1.CommitWorldDataRequest) (*worldstorev1.WorldDataReceipt, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	write, err := parseWorldDataWrite(nodeID, request)
	if err != nil {
		return nil, worldStoreError(err)
	}
	anchor, err := worldDataAnchor(write.World)
	if err != nil {
		return nil, worldStoreError(err)
	}
	var receipt worldstore.WorldDataReceipt
	err = service.authority.WithWritableLease(ctx, nodeID, anchor, write.Epoch, func(authorize func() error) error {
		var err error
		receipt, err = service.store.AppendWorldData(ctx, write, authorize)
		return err
	})
	if err != nil {
		return nil, worldStoreError(err)
	}
	return worldDataReceiptProto(write, receipt), nil
}

func (service *WorldStoreAuthority) ReadWorldData(ctx context.Context, request *worldstorev1.ReadWorldDataRequest) (*worldstorev1.StoredWorldData, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if err := worldstore.ValidateWorldDataIdentity(request.GetWorld(), request.GetName()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	anchor, err := worldDataAnchor(request.GetWorld())
	if err != nil {
		return nil, worldStoreError(err)
	}
	if _, err := service.authority.AuthorizeWrite(ctx, nodeID, anchor, request.GetEpoch()); err != nil {
		return nil, worldStoreError(err)
	}
	record, err := service.store.ReadWorldData(ctx, request.GetWorld(), request.GetName(), func() error { return nil })
	if err != nil {
		return nil, worldStoreError(err)
	}
	if record.Write.Epoch > request.GetEpoch() {
		return nil, status.Error(codes.FailedPrecondition, "world-data epoch is ahead of the Region lease")
	}
	return &worldstorev1.StoredWorldData{
		Receipt: worldDataReceiptProto(record.Write, record.Receipt), Payload: record.Write.Payload,
	}, nil
}

func (service *WorldStoreAuthority) ReadWorldHead(ctx context.Context, request *worldstorev1.ReadWorldHeadRequest) (*worldstorev1.WorldHead, error) {
	nodeID, err := authenticatedWorker(ctx, service.members, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if err := worldstore.ValidateWorldDataWorld(request.GetWorld()); err != nil {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	anchor, err := worldDataAnchor(request.GetWorld())
	if err != nil {
		return nil, worldStoreError(err)
	}
	if _, err := service.authority.AuthorizeWrite(ctx, nodeID, anchor, request.GetEpoch()); err != nil {
		return nil, worldStoreError(err)
	}
	head, err := service.store.ReadWorldHead(ctx, request.GetWorld(), func() error { return nil })
	if err != nil {
		return nil, worldStoreError(err)
	}
	if head.WrittenEpoch > request.GetEpoch() {
		return nil, status.Error(codes.FailedPrecondition, "world-data epoch is ahead of the Region lease")
	}
	response := &worldstorev1.WorldHead{
		World: head.World, Version: head.Version, WrittenEpoch: head.WrittenEpoch, WriterNodeId: head.Writer,
	}
	for _, entry := range head.Entries {
		response.Entries = append(response.Entries, worldDataHeadProto(entry))
	}
	return response, nil
}

func (proxy *WorldStoreProxy) CommitWorldData(ctx context.Context, request *worldstorev1.CommitWorldDataRequest) (*worldstorev1.WorldDataReceipt, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if _, err := parseWorldDataWrite(proxy.nodeID, request); err != nil {
		return nil, worldStoreError(err)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.CommitWorldData", func(ctx context.Context) (*worldstorev1.WorldDataReceipt, error) {
		return proxy.upstreamClient().CommitWorldData(ctx, request, grpc.MaxCallSendMsgSize(WorldDataMessageLimit))
	})
}

func (proxy *WorldStoreProxy) ReadWorldData(ctx context.Context, request *worldstorev1.ReadWorldDataRequest) (*worldstorev1.StoredWorldData, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if err := worldstore.ValidateWorldDataIdentity(request.GetWorld(), request.GetName()); err != nil || request.GetEpoch() == 0 {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.ReadWorldData", func(ctx context.Context) (*worldstorev1.StoredWorldData, error) {
		return proxy.upstreamClient().ReadWorldData(ctx, request, grpc.MaxCallRecvMsgSize(WorldDataMessageLimit))
	})
}

func (proxy *WorldStoreProxy) ReadWorldHead(ctx context.Context, request *worldstorev1.ReadWorldHeadRequest) (*worldstorev1.WorldHead, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	if err := worldstore.ValidateWorldDataWorld(request.GetWorld()); err != nil || request.GetEpoch() == 0 {
		return nil, worldStoreError(worldstore.ErrInvalid)
	}
	return callUpstream(ctx, proxy.timeout, proxy.observer, "WorldStore.ReadWorldHead", func(ctx context.Context) (*worldstorev1.WorldHead, error) {
		return proxy.upstreamClient().ReadWorldHead(ctx, request, grpc.MaxCallRecvMsgSize(WorldDataMessageLimit))
	})
}

func worldDataReceiptProto(write worldstore.WorldDataWrite, receipt worldstore.WorldDataReceipt) *worldstorev1.WorldDataReceipt {
	return &worldstorev1.WorldDataReceipt{
		World: write.World, Name: write.Name, Sequence: receipt.Sequence, Checksum: receipt.Checksum[:],
		Version: receipt.Version, WrittenEpoch: write.Epoch, OperationId: write.OperationID[:],
		WriterNodeId: write.Writer,
	}
}

func worldDataHeadProto(head worldstore.WorldDataHead) *worldstorev1.WorldDataHeadEntry {
	return &worldstorev1.WorldDataHeadEntry{
		Name: head.Name, Sequence: head.Sequence, Checksum: head.Checksum[:], Version: head.Version,
		WrittenEpoch: head.WrittenEpoch, WriterNodeId: head.Writer,
	}
}
