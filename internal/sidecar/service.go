// Package sidecar exposes Loom transport capabilities over local gRPC.
package sidecar

import (
	"context"
	"errors"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	transportv1 "github.com/WeaveryMC/loom/proto/loom/transport/v1"
)

// Service is a local-only bridge between a JVM and a transport node.
type Service struct {
	transportv1.UnimplementedTransportServiceServer
	transport transport.Transport
}

func NewService(node transport.Transport) (*Service, error) {
	if node == nil {
		return nil, errors.New("transport is required")
	}
	return &Service{transport: node}, nil
}

func (service *Service) NodeInfo(context.Context, *transportv1.NodeInfoRequest) (*transportv1.NodeInfoResponse, error) {
	return &transportv1.NodeInfoResponse{
		NodeId:          service.transport.NodeID(),
		ListenAddresses: service.transport.ListenAddresses(),
	}, nil
}

func (service *Service) Ping(ctx context.Context, request *transportv1.PingRequest) (*transportv1.PingResponse, error) {
	if request.GetPeer() == "" {
		return nil, status.Error(codes.InvalidArgument, "peer is required")
	}
	if request.GetTimeoutMs() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "timeout_ms must be positive")
	}
	if request.GetTimeoutMs() > int64((5*time.Minute)/time.Millisecond) {
		return nil, status.Error(codes.InvalidArgument, "timeout_ms must not exceed 300000")
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(request.GetTimeoutMs())*time.Millisecond)
	defer cancel()
	rtt, err := service.transport.Ping(ctx, request.GetPeer())
	if err != nil {
		return nil, status.Error(codes.Unavailable, "ping failed")
	}
	paths, err := service.transport.ConnectionPaths(request.GetPeer())
	if err != nil {
		return nil, status.Error(codes.Unavailable, "read connection paths failed")
	}
	return &transportv1.PingResponse{
		RttMs:           float64(rtt) / float64(time.Millisecond),
		ConnectionPaths: paths,
	}, nil
}
