package sidecar

import (
	"context"
	"errors"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/checkpoint"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RegionProxy forwards the JVM's loopback RPCs to one configured authority.
// It must never fall back to the local development store on failure.
type RegionProxy struct {
	regionv1.UnimplementedRegionServiceServer
	nodeID      string
	upstream    regionv1.RegionServiceClient
	checkpoints *checkpoint.Store
	members     *authority.Membership
	timeout     time.Duration
	observer    *UpstreamObserver
}

func NewRegionProxy(nodeID string, upstream regionv1.RegionServiceClient, checkpoints *checkpoint.Store, members *authority.Membership, options ...ProxyOption) (*RegionProxy, error) {
	if !authority.ValidNodeID(nodeID) || upstream == nil || checkpoints != nil && members == nil {
		return nil, errors.New("valid node ID, upstream Region authority, and checkpoint membership are required")
	}
	resolved, err := resolveProxyOptions(options)
	if err != nil {
		return nil, err
	}
	return &RegionProxy{nodeID: nodeID, upstream: upstream, checkpoints: checkpoints, members: members, timeout: resolved.timeout, observer: resolved.observer}, nil
}

func (proxy *RegionProxy) Acquire(ctx context.Context, request *regionv1.AcquireRequest) (*regionv1.LeaseResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.Acquire", request, proxy.upstream.Acquire)
}

func (proxy *RegionProxy) ForceHandoff(ctx context.Context, request *regionv1.ForceHandoffRequest) (*regionv1.LeaseResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.ForceHandoff", request, proxy.upstream.ForceHandoff)
}

func (proxy *RegionProxy) Renew(ctx context.Context, request *regionv1.RenewRequest) (*regionv1.LeaseResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.Renew", request, proxy.upstream.Renew)
}

func (proxy *RegionProxy) Release(ctx context.Context, request *regionv1.ReleaseRequest) (*regionv1.LeaseResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.Release", request, proxy.upstream.Release)
}

func (proxy *RegionProxy) AuthorizeWrite(ctx context.Context, request *regionv1.AuthorizeWriteRequest) (*regionv1.LeaseResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.AuthorizeWrite", request, proxy.upstream.AuthorizeWrite)
}

func (proxy *RegionProxy) PrepareTransfer(ctx context.Context, request *regionv1.TransferRequest) (*regionv1.TransferResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.PrepareTransfer", request, proxy.upstream.PrepareTransfer)
}

func (proxy *RegionProxy) JoinTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.TransferResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.JoinTransfer", request, proxy.upstream.JoinTransfer)
}

func (proxy *RegionProxy) ActivateTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.TransferResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.ActivateTransfer", request, proxy.upstream.ActivateTransfer)
}

func (proxy *RegionProxy) CompleteTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.LeaseResponse, error) {
	if request.GetNodeId() != proxy.nodeID {
		return nil, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	transfer := request.GetTransfer()
	if proxy.checkpoints == nil {
		return nil, status.Error(codes.FailedPrecondition, "shared-authority completion requires a checkpoint store")
	}
	if transfer.GetSource() != proxy.nodeID || transfer.GetTarget() == proxy.nodeID || transfer.GetEpoch() < 2 ||
		transfer.GetAuthority() == nil || request.GetCheckpointId() == "" {
		return nil, status.Error(codes.InvalidArgument, "completion requires a source plan and checkpoint ID")
	}
	if !proxy.members.HasNode(transfer.GetTarget()) {
		return nil, status.Error(codes.FailedPrecondition, "completion target is not allowlisted")
	}
	id, err := parseRegion(transfer.GetAuthority().GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	query := checkpoint.Query{
		ID: request.GetCheckpointId(), Source: transfer.GetSource(), Target: transfer.GetTarget(), Region: id, Epoch: transfer.GetEpoch() - 1,
	}
	if _, _, err := proxy.checkpoints.Status(ctx, query); err != nil {
		return nil, checkpointError(err)
	}
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.CompleteTransfer", request, proxy.upstream.CompleteTransfer)
}

func (proxy *RegionProxy) AbortTransfer(ctx context.Context, request *regionv1.TransferResponse) (*regionv1.LeaseResponse, error) {
	return forward(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "Region.AbortTransfer", request, proxy.upstream.AbortTransfer)
}

func forward[T interface{ GetNodeId() string }, R any](ctx context.Context, nodeID string, timeout time.Duration, observer *UpstreamObserver, operation string, request T, call func(context.Context, T, ...grpc.CallOption) (R, error)) (R, error) {
	if request.GetNodeId() != nodeID {
		var result R
		return result, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	return callUpstream(ctx, timeout, observer, operation, func(ctx context.Context) (R, error) {
		return call(ctx, request)
	})
}
