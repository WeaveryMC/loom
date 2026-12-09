package sidecar

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/checkpoint"
	"github.com/WeaveryMC/loom/internal/transport"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const CheckpointProtocol = "/loom/checkpoint/0.1.0"

// CheckpointService separates local JVM writes from authenticated remote reads.
type CheckpointService struct {
	regionv1.UnimplementedCheckpointServiceServer
	localNodeID string
	store       *checkpoint.Store
	members     *authority.Membership
	node        transport.Transport
}

func NewLocalCheckpointService(nodeID string, store *checkpoint.Store, members *authority.Membership, node transport.Transport) (*CheckpointService, error) {
	if !authority.ValidNodeID(nodeID) {
		return nil, errors.New("a valid local checkpoint node ID is required")
	}
	return newCheckpointService(nodeID, store, members, node)
}

func NewPeerCheckpointService(store *checkpoint.Store, members *authority.Membership, node transport.Transport) (*CheckpointService, error) {
	return newCheckpointService("", store, members, node)
}

func newCheckpointService(localNodeID string, store *checkpoint.Store, members *authority.Membership, node transport.Transport) (*CheckpointService, error) {
	if store == nil || members == nil || node == nil {
		return nil, errors.New("checkpoint store, membership, and transport are required")
	}
	return &CheckpointService{localNodeID: localNodeID, store: store, members: members, node: node}, nil
}

func (service *CheckpointService) caller(ctx context.Context, claimed string) (string, error) {
	if service.localNodeID != "" {
		if claimed != service.localNodeID {
			return "", status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
		}
		return service.localNodeID, nil
	}
	id, ok := service.members.Caller(ctx)
	if !ok {
		return "", status.Error(codes.Unauthenticated, "an authenticated checkpoint stream is required")
	}
	if id != claimed {
		return "", status.Error(codes.PermissionDenied, "node ID does not match the authenticated worker")
	}
	return id, nil
}

func (service *CheckpointService) PutCheckpoint(ctx context.Context, request *regionv1.PutCheckpointRequest) (*regionv1.CheckpointMetadata, error) {
	if service.localNodeID == "" {
		return nil, status.Error(codes.PermissionDenied, "checkpoint writes are accepted only from the local JVM")
	}
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	target := request.GetTargetNodeId()
	if !service.members.HasNode(target) {
		return nil, status.Error(codes.InvalidArgument, "checkpoint target must be an allowlisted worker")
	}
	metadata, err := service.store.Write(ctx, checkpoint.Metadata{
		FormatVersion: checkpoint.FormatVersion,
		Region:        id,
		Epoch:         request.GetEpoch(),
		Source:        nodeID,
		Target:        target,
	}, request.GetPayload())
	if err != nil {
		return nil, checkpointError(err)
	}
	return checkpointMetadata(metadata), nil
}

func (service *CheckpointService) GetCheckpoint(ctx context.Context, request *regionv1.GetCheckpointRequest) (*regionv1.CheckpointPayload, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if !service.members.HasNode(request.GetSourceNodeId()) {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source is not allowlisted")
	}
	query := checkpoint.Query{ID: request.GetCheckpointId(), Source: request.GetSourceNodeId(), Target: nodeID, Region: id, Epoch: request.GetEpoch()}
	metadata, payload, err := service.store.Read(ctx, query)
	if err == nil {
		return checkpointPayload(metadata, payload), nil
	}
	if !errors.Is(err, checkpoint.ErrNotFound) {
		return nil, checkpointError(err)
	}
	if service.localNodeID == "" {
		return nil, checkpointError(err)
	}
	return service.fetchCheckpoint(ctx, request, query)
}

func (service *CheckpointService) fetchCheckpoint(ctx context.Context, request *regionv1.GetCheckpointRequest, query checkpoint.Query) (*regionv1.CheckpointPayload, error) {
	info, err := peer.AddrInfoFromString(request.GetSourceAddress())
	if err != nil || len(info.Addrs) == 0 {
		return nil, status.Error(codes.InvalidArgument, "checkpoint source address must include a reachable address and Peer ID")
	}
	expectedPeer, ok := service.members.PeerID(query.Source)
	if !ok || info.ID.String() != expectedPeer {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source address does not match the allowlisted worker")
	}
	connection, err := authority.DialProtocol(service.node, request.GetSourceAddress(), CheckpointProtocol)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "checkpoint source is unavailable")
	}
	defer connection.Close()
	response, err := regionv1.NewCheckpointServiceClient(connection).GetCheckpoint(ctx, &regionv1.GetCheckpointRequest{
		NodeId: query.Target, CheckpointId: query.ID, SourceNodeId: query.Source, Region: request.GetRegion(), Epoch: query.Epoch,
	})
	if err != nil {
		return nil, err
	}
	metadata, payload, err := checkpointFromProto(response)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if metadata.ID != query.ID || metadata.Source != query.Source || metadata.Target != query.Target ||
		metadata.Region != query.Region || metadata.Epoch != query.Epoch {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source returned mismatched metadata")
	}
	metadata, err = service.store.Write(ctx, metadata, payload)
	if errors.Is(err, checkpoint.ErrAlreadyExists) {
		metadata, payload, err = service.store.Read(ctx, query)
	}
	if err != nil {
		return nil, checkpointError(err)
	}
	return checkpointPayload(metadata, payload), nil
}

func checkpointMetadata(metadata checkpoint.Metadata) *regionv1.CheckpointMetadata {
	return &regionv1.CheckpointMetadata{
		Id: metadata.ID, Region: regionToProto(metadata.Region), Epoch: metadata.Epoch,
		SourceNodeId: metadata.Source, TargetNodeId: metadata.Target, Size: metadata.Size,
		Checksum: metadata.Checksum, CreatedAt: timestamppb.New(metadata.CreatedAt),
	}
}

func checkpointPayload(metadata checkpoint.Metadata, payload []byte) *regionv1.CheckpointPayload {
	return &regionv1.CheckpointPayload{Metadata: checkpointMetadata(metadata), Payload: payload}
}

func checkpointFromProto(response *regionv1.CheckpointPayload) (checkpoint.Metadata, []byte, error) {
	if response == nil || response.GetMetadata() == nil || response.GetMetadata().GetCreatedAt() == nil {
		return checkpoint.Metadata{}, nil, errors.New("checkpoint metadata and creation time are required")
	}
	encoded := response.GetMetadata()
	id, err := parseRegion(encoded.GetRegion())
	if err != nil {
		return checkpoint.Metadata{}, nil, err
	}
	metadata := checkpoint.Metadata{
		FormatVersion: checkpoint.FormatVersion,
		ID:            encoded.GetId(), Region: id, Epoch: encoded.GetEpoch(),
		Source: encoded.GetSourceNodeId(), Target: encoded.GetTargetNodeId(), Size: encoded.GetSize(),
		Checksum: encoded.GetChecksum(), CreatedAt: encoded.GetCreatedAt().AsTime(),
	}
	payload := response.GetPayload()
	if int64(len(payload)) != metadata.Size {
		return checkpoint.Metadata{}, nil, errors.New("checkpoint payload size mismatch")
	}
	digest := sha256.Sum256(payload)
	if metadata.Checksum != hex.EncodeToString(digest[:]) {
		return checkpoint.Metadata{}, nil, checkpoint.ErrChecksum
	}
	return metadata, payload, nil
}

func checkpointError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, checkpoint.ErrNotFound):
		return status.Error(codes.NotFound, "checkpoint not found")
	case errors.Is(err, checkpoint.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, "checkpoint already exists")
	case errors.Is(err, checkpoint.ErrPayloadTooLarge):
		return status.Error(codes.ResourceExhausted, "checkpoint payload is too large")
	case errors.Is(err, checkpoint.ErrInvalid), errors.Is(err, checkpoint.ErrChecksum):
		return status.Error(codes.InvalidArgument, "checkpoint validation failed")
	default:
		return status.Error(codes.Unavailable, fmt.Sprintf("checkpoint operation failed: %v", err))
	}
}
