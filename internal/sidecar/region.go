package sidecar

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
)

const (
	minimumLease = time.Second
	maximumLease = 5 * time.Minute
)

// WorkerFactory resolves the single node identity bound by a sidecar. The
// initial executable permits only its configured node ID. Tests may inject
// isolated workers for two replicas and a separately coordinated transfer.
type WorkerFactory func(nodeID string) (*region.Worker, error)

// RegionService delegates lease checks to one authority. It does not move
// chunk or entity data, and a local Worker is not a cluster-wide authority.
type RegionService struct {
	regionv1.UnimplementedRegionServiceServer
	newWorker WorkerFactory
}

func NewRegionService(newWorker WorkerFactory) (*RegionService, error) {
	if newWorker == nil {
		return nil, errors.New("region worker factory is required")
	}
	return &RegionService{newWorker: newWorker}, nil
}

func (service *RegionService) worker(nodeID string) (*region.Worker, error) {
	if nodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node ID is required")
	}
	worker, err := service.newWorker(nodeID)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "region authority is unavailable")
	}
	return worker, nil
}

func (service *RegionService) Acquire(ctx context.Context, request *regionv1.AcquireRequest) (*regionv1.LeaseResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, duration, err := regionRequest(request.GetNodeId(), request.GetRegion(), request.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	snapshot, err := worker.Acquire(ctx, id, duration)
	return leaseResponse(snapshot, err)
}

func (service *RegionService) Renew(ctx context.Context, request *regionv1.RenewRequest) (*regionv1.LeaseResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, duration, err := regionRequest(request.GetNodeId(), request.GetRegion(), request.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	snapshot, err := worker.Renew(ctx, id, request.GetEpoch(), duration)
	return leaseResponse(snapshot, err)
}

func (service *RegionService) Release(ctx context.Context, request *regionv1.ReleaseRequest) (*regionv1.LeaseResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	snapshot, err := worker.Release(ctx, id, request.GetEpoch())
	return leaseResponse(snapshot, err)
}

func (service *RegionService) PrepareTransfer(ctx context.Context, request *regionv1.TransferRequest) (*regionv1.TransferResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, duration, err := regionRequest(request.GetNodeId(), request.GetRegion(), request.GetLeaseDurationMs())
	if err != nil || request.GetTargetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "source, target, and a valid lease are required")
	}
	transfer, err := worker.BeginTransferAtEpoch(ctx, id, request.GetEpoch(), request.GetTargetNodeId(), duration)
	return transferResponse(request.GetNodeId(), transfer, err)
}

func (service *RegionService) JoinTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.TransferResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	transfer, err := transferFromProto(request.GetTransfer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	err = worker.JoinTransfer(ctx, transfer)
	return transferResponse(request.GetNodeId(), transfer, err)
}

func (service *RegionService) ActivateTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.TransferResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	transfer, err := transferFromProto(request.GetTransfer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	transfer, err = worker.ActivateTransfer(ctx, transfer)
	return transferResponse(request.GetNodeId(), transfer, err)
}

func (service *RegionService) CompleteTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.LeaseResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	transfer, err := transferFromProto(request.GetTransfer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := worker.CompleteTransfer(ctx, transfer); err != nil {
		return nil, regionError(err)
	}
	snapshot, err := worker.Snapshot(ctx, transfer.Snapshot.Region)
	return leaseResponse(snapshot, err)
}

func (service *RegionService) AbortTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.LeaseResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	transfer, err := transferFromProto(request.GetTransfer())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := worker.AbortTransfer(ctx, transfer); err != nil {
		return nil, regionError(err)
	}
	snapshot, err := worker.Snapshot(ctx, transfer.Snapshot.Region)
	return leaseResponse(snapshot, err)
}

func (service *RegionService) AuthorizeWrite(ctx context.Context, request *regionv1.AuthorizeWriteRequest) (*regionv1.LeaseResponse, error) {
	worker, err := service.worker(request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return leaseResponse(worker.AuthorizeWrite(ctx, id, request.GetEpoch()))
}

func regionRequest(nodeID string, id *regionv1.Region, durationMS int64) (region.ID, time.Duration, error) {
	parsed, err := parseRegion(id)
	if err != nil || nodeID == "" {
		return region.ID{}, 0, status.Error(codes.InvalidArgument, "node ID and a valid region are required")
	}
	if durationMS < minimumLease.Milliseconds() || durationMS > maximumLease.Milliseconds() {
		return region.ID{}, 0, status.Errorf(codes.InvalidArgument, "lease must be between %s and %s", minimumLease, maximumLease)
	}
	return parsed, time.Duration(durationMS) * time.Millisecond, nil
}

func parseRegion(id *regionv1.Region) (region.ID, error) {
	if id == nil {
		return region.ID{}, errors.New("region is required")
	}
	parsed := region.ID{World: id.GetWorld(), X: int(id.GetX()), Z: int(id.GetZ())}
	if err := parsed.Validate(); err != nil {
		return region.ID{}, err
	}
	return parsed, nil
}

func regionError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, region.ErrLeaseExpired) {
		// Expiry is not proof that the data is stale. Moonrise must retain the
		// current write instead of discarding it like an old-epoch write.
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	if errors.Is(err, region.ErrStaleEpoch) || errors.Is(err, region.ErrNotOwner) ||
		errors.Is(err, authority.ErrRegionNotAssigned) {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	log.Printf("region authority operation failed: %v", err)
	return status.Error(codes.Unavailable, "region authority operation failed")
}

func leaseResponse(snapshot region.Snapshot, err error) (*regionv1.LeaseResponse, error) {
	if err != nil {
		return nil, regionError(err)
	}
	if err := snapshot.Validate(); err != nil {
		return nil, status.Error(codes.Internal, "validate region snapshot failed")
	}
	return &regionv1.LeaseResponse{
		Epoch:          snapshot.Epoch,
		Owner:          snapshot.Owner,
		State:          string(snapshot.State),
		LeaseExpiresAt: timestamppb.New(snapshot.LeaseExpiresAt),
		Sequence:       snapshot.Sequence,
	}, nil
}

func transferResponse(nodeID string, transfer region.Transfer, err error) (*regionv1.TransferResponse, error) {
	if err != nil {
		return nil, regionError(err)
	}
	encoded, err := transferToProto(transfer)
	if err != nil {
		return nil, status.Error(codes.Internal, "encode region transfer failed")
	}
	return &regionv1.TransferResponse{NodeId: nodeID, Transfer: encoded}, nil
}

func snapshotToProto(snapshot region.Snapshot) (*regionv1.RegionSnapshot, error) {
	if err := snapshot.Validate(); err != nil {
		return nil, err
	}
	chunks := make(map[string][]byte, len(snapshot.Chunks))
	for key, value := range snapshot.Chunks {
		chunks[key] = append([]byte(nil), value...)
	}
	return &regionv1.RegionSnapshot{
		FormatVersion:  snapshot.FormatVersion,
		Region:         regionToProto(snapshot.Region),
		Epoch:          snapshot.Epoch,
		Owner:          snapshot.Owner,
		State:          string(snapshot.State),
		LeaseExpiresAt: timestamppb.New(snapshot.LeaseExpiresAt),
		Sequence:       snapshot.Sequence,
		Chunks:         chunks,
		Checksum:       snapshot.Checksum,
	}, nil
}

func snapshotFromProto(snapshot *regionv1.RegionSnapshot) (region.Snapshot, error) {
	if snapshot == nil {
		return region.Snapshot{}, errors.New("snapshot is required")
	}
	parsed, err := parseRegion(snapshot.GetRegion())
	if err != nil {
		return region.Snapshot{}, err
	}
	result := region.Snapshot{
		FormatVersion:  snapshot.GetFormatVersion(),
		Region:         parsed,
		Epoch:          snapshot.GetEpoch(),
		Owner:          snapshot.GetOwner(),
		State:          region.Lifecycle(snapshot.GetState()),
		LeaseExpiresAt: snapshot.GetLeaseExpiresAt().AsTime(),
		Sequence:       snapshot.GetSequence(),
		Chunks:         make(map[string][]byte, len(snapshot.GetChunks())),
		Checksum:       snapshot.GetChecksum(),
	}
	for key, value := range snapshot.GetChunks() {
		result.Chunks[key] = append([]byte(nil), value...)
	}
	if err := result.Validate(); err != nil {
		return region.Snapshot{}, fmt.Errorf("invalid snapshot: %w", err)
	}
	return result, nil
}

func regionToProto(id region.ID) *regionv1.Region {
	return &regionv1.Region{World: id.World, X: int32(id.X), Z: int32(id.Z)}
}

func transferToProto(transfer region.Transfer) (*regionv1.Transfer, error) {
	snapshot, err := snapshotToProto(transfer.Snapshot)
	if err != nil {
		return nil, err
	}
	return &regionv1.Transfer{
		FormatVersion: transfer.FormatVersion,
		Epoch:         transfer.Epoch,
		Source:        transfer.Source,
		Target:        transfer.Target,
		Snapshot:      snapshot,
		Activated:     transfer.Activated,
	}, nil
}

func transferFromProto(transfer *regionv1.Transfer) (region.Transfer, error) {
	if transfer == nil {
		return region.Transfer{}, errors.New("transfer is required")
	}
	snapshot, err := snapshotFromProto(transfer.GetSnapshot())
	if err != nil {
		return region.Transfer{}, err
	}
	result := region.Transfer{
		FormatVersion: transfer.GetFormatVersion(),
		Epoch:         transfer.GetEpoch(),
		Source:        transfer.GetSource(),
		Target:        transfer.GetTarget(),
		Snapshot:      snapshot,
		Activated:     transfer.GetActivated(),
	}
	if err := result.Validate(); err != nil {
		return region.Transfer{}, fmt.Errorf("invalid transfer: %w", err)
	}
	return result, nil
}
