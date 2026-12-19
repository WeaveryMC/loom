package sidecar

import (
	"context"
	"errors"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// AuthorityService is served only on the allowlisted libp2p listener.
type AuthorityService struct {
	regionv1.UnimplementedRegionServiceServer
	authority *authority.Service
	members   *authority.Membership
}

func NewAuthorityService(service *authority.Service, members *authority.Membership) (*AuthorityService, error) {
	if service == nil || members == nil {
		return nil, errors.New("shared Region authority and worker allowlist are required")
	}
	return &AuthorityService{authority: service, members: members}, nil
}

func (service *AuthorityService) caller(ctx context.Context, claimed string) (string, error) {
	return authenticatedWorker(ctx, service.members, claimed)
}

func authenticatedWorker(ctx context.Context, members *authority.Membership, claimed string) (string, error) {
	id, ok := members.Caller(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "an authenticated worker stream is required")
	}
	if id != claimed {
		return "", status.Error(codes.PermissionDenied, "node ID does not match the authenticated worker")
	}
	return id, nil
}

func (service *AuthorityService) Acquire(ctx context.Context, request *regionv1.AcquireRequest) (*regionv1.LeaseResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, duration, err := regionRequest(nodeID, request.GetRegion(), request.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	return authorityLeaseResponse(service.authority.Acquire(ctx, nodeID, id, duration))
}

func (service *AuthorityService) ForceHandoff(ctx context.Context, request *regionv1.ForceHandoffRequest) (*regionv1.LeaseResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, duration, err := regionRequest(nodeID, request.GetRegion(), request.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	return authorityLeaseResponse(service.authority.ForceHandoff(ctx, nodeID, id, duration))
}

func (service *AuthorityService) Renew(ctx context.Context, request *regionv1.RenewRequest) (*regionv1.LeaseResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, duration, err := regionRequest(nodeID, request.GetRegion(), request.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	return authorityLeaseResponse(service.authority.Renew(ctx, nodeID, id, request.GetEpoch(), duration))
}

func (service *AuthorityService) Release(ctx context.Context, request *regionv1.ReleaseRequest) (*regionv1.LeaseResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return authorityLeaseResponse(service.authority.Release(ctx, nodeID, id, request.GetEpoch()))
}

func (service *AuthorityService) AuthorizeWrite(ctx context.Context, request *regionv1.AuthorizeWriteRequest) (*regionv1.LeaseResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	return authorityLeaseResponse(service.authority.AuthorizeWrite(ctx, nodeID, id, request.GetEpoch()))
}

func (service *AuthorityService) PrepareTransfer(ctx context.Context, request *regionv1.TransferRequest) (*regionv1.TransferResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	target := request.GetTargetNodeId()
	if !service.members.HasNode(target) {
		return nil, status.Error(codes.InvalidArgument, "transfer target must be an allowlisted worker")
	}
	id, duration, err := regionRequest(nodeID, request.GetRegion(), request.GetLeaseDurationMs())
	if err != nil {
		return nil, err
	}
	plan, err := service.authority.Prepare(ctx, nodeID, id, request.GetEpoch(), target, duration)
	return authorityTransferResponse(nodeID, plan, err)
}

func (service *AuthorityService) JoinTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.TransferResponse, error) {
	nodeID, plan, err := service.handoffRequest(ctx, request)
	if err != nil {
		return nil, err
	}
	joined, err := service.authority.Join(ctx, nodeID, plan)
	return authorityTransferResponse(nodeID, joined, err)
}

func (service *AuthorityService) ActivateTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.TransferResponse, error) {
	nodeID, plan, err := service.handoffRequest(ctx, request)
	if err != nil {
		return nil, err
	}
	activated, err := service.authority.Activate(ctx, nodeID, plan)
	return authorityTransferResponse(nodeID, activated, err)
}

func (service *AuthorityService) CompleteTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.LeaseResponse, error) {
	nodeID, plan, err := service.handoffRequest(ctx, request)
	if err != nil {
		return nil, err
	}
	if !service.members.HasNode(plan.Target) {
		return nil, status.Error(codes.FailedPrecondition, "transfer target is not allowlisted")
	}
	return authorityLeaseResponse(service.authority.Complete(ctx, nodeID, plan))
}

func (service *AuthorityService) AbortTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.LeaseResponse, error) {
	nodeID, plan, err := service.handoffRequest(ctx, request)
	if err != nil {
		return nil, err
	}
	return authorityLeaseResponse(service.authority.Abort(ctx, nodeID, plan))
}

func (service *AuthorityService) handoffRequest(ctx context.Context, request *regionv1.TransferResponse) (string, authority.Plan, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return "", authority.Plan{}, err
	}
	transfer := request.GetTransfer()
	payload := transfer.GetAuthority()
	if transfer.GetFormatVersion() != region.FormatVersion || transfer.GetSnapshot() != nil || payload == nil {
		return "", authority.Plan{}, status.Error(codes.InvalidArgument, "a metadata-only authority handoff is required")
	}
	id, err := parseRegion(payload.GetRegion())
	if err != nil {
		return "", authority.Plan{}, status.Error(codes.InvalidArgument, err.Error())
	}
	// The persisted plan, not the caller's Activated flag or timestamp, governs transitions.
	return nodeID, authority.Plan{Region: id, Epoch: transfer.GetEpoch(), Source: transfer.GetSource(), Target: transfer.GetTarget()}, nil
}

func authorityTransferResponse(nodeID string, plan authority.Plan, err error) (*regionv1.TransferResponse, error) {
	if err != nil {
		return nil, authorityError(err)
	}
	return &regionv1.TransferResponse{NodeId: nodeID, Transfer: &regionv1.Transfer{
		FormatVersion: region.FormatVersion,
		Epoch:         plan.Epoch,
		Source:        plan.Source,
		Target:        plan.Target,
		Activated:     plan.Activated,
		Authority: &regionv1.AuthorityTransfer{
			Region:     regionToProto(plan.Region),
			DrainUntil: timestamppb.New(plan.DrainUntil),
		},
	}}, nil
}

func authorityLeaseResponse(lease authority.Lease, err error) (*regionv1.LeaseResponse, error) {
	if err != nil {
		return nil, authorityError(err)
	}
	return &regionv1.LeaseResponse{Epoch: lease.Epoch, Owner: lease.Owner, State: string(lease.State),
		LeaseExpiresAt: timestamppb.New(lease.ExpiresAt)}, nil
}

func authorityError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, authority.ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, authority.ErrMigrationRequired), errors.Is(err, authority.ErrLeaseDraining), errors.Is(err, authority.ErrEpochExhausted):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return regionError(err)
	}
}
