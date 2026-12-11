package sidecar

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/checkpoint"
	"github.com/WeaveryMC/loom/internal/transport"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"github.com/libp2p/go-libp2p/core/peer"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const CheckpointProtocol = "/loom/checkpoint/0.2.0"

var errCheckpointMismatch = errors.New("checkpoint peer returned mismatched metadata")

// CheckpointService separates local JVM writes from authenticated remote reads.
type CheckpointService struct {
	regionv1.UnimplementedCheckpointServiceServer
	localNodeID string
	peerNodeID  string
	store       *checkpoint.Store
	members     *authority.Membership
	node        transport.Transport
}

func NewLocalCheckpointService(nodeID string, store *checkpoint.Store, members *authority.Membership, node transport.Transport) (*CheckpointService, error) {
	return newCheckpointService(nodeID, "", store, members, node)
}

func NewPeerCheckpointService(nodeID string, store *checkpoint.Store, members *authority.Membership, node transport.Transport) (*CheckpointService, error) {
	return newCheckpointService("", nodeID, store, members, node)
}

func newCheckpointService(localNodeID, peerNodeID string, store *checkpoint.Store, members *authority.Membership, node transport.Transport) (*CheckpointService, error) {
	if (localNodeID == "") == (peerNodeID == "") || localNodeID != "" && !authority.ValidNodeID(localNodeID) ||
		peerNodeID != "" && !authority.ValidNodeID(peerNodeID) {
		return nil, errors.New("exactly one valid local or peer checkpoint node ID is required")
	}
	if store == nil || members == nil || node == nil {
		return nil, errors.New("checkpoint store, membership, and transport are required")
	}
	return &CheckpointService{localNodeID: localNodeID, peerNodeID: peerNodeID, store: store, members: members, node: node}, nil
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
	if request.GetSourceNodeId() == nodeID {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source and target must be different workers")
	}
	query := checkpoint.Query{ID: request.GetCheckpointId(), Source: request.GetSourceNodeId(), Target: nodeID, Region: id, Epoch: request.GetEpoch()}
	if service.localNodeID == "" && query.Source != service.peerNodeID {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source does not match this sidecar")
	}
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
	connection, err := service.dialSource(request.GetSourceAddress(), query.Source)
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	response, err := regionv1.NewCheckpointServiceClient(connection).GetCheckpoint(ctx, &regionv1.GetCheckpointRequest{
		NodeId: query.Target, CheckpointId: query.ID, SourceNodeId: query.Source, Region: request.GetRegion(), Epoch: query.Epoch,
	}, grpc.MaxCallRecvMsgSize(checkpoint.MaxPayloadBytes+64<<10))
	if err != nil {
		return nil, err
	}
	metadata, payload, err := checkpointFromProto(response)
	if err != nil {
		return nil, status.Error(codes.DataLoss, "checkpoint source returned an invalid payload")
	}
	if metadata.ID != query.ID || metadata.Source != query.Source || metadata.Target != query.Target ||
		metadata.Region != query.Region || metadata.Epoch != query.Epoch {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source returned mismatched metadata")
	}
	query.Checksum = metadata.Checksum
	metadata, err = service.store.Write(ctx, metadata, payload)
	if errors.Is(err, checkpoint.ErrAlreadyExists) {
		metadata, payload, err = service.store.Read(ctx, query)
	}
	if err != nil {
		return nil, checkpointError(err)
	}
	return checkpointPayload(metadata, payload), nil
}

func (service *CheckpointService) dialSource(address, source string) (*grpc.ClientConn, error) {
	info, err := peer.AddrInfoFromString(address)
	if err != nil || len(info.Addrs) == 0 {
		return nil, status.Error(codes.InvalidArgument, "checkpoint source address must include a reachable address and Peer ID")
	}
	expectedPeer, ok := service.members.PeerID(source)
	if !ok || info.ID.String() != expectedPeer {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source address does not match the allowlisted worker")
	}
	connection, err := authority.DialProtocol(service.node, address, CheckpointProtocol)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "checkpoint source is unavailable")
	}
	return connection, nil
}

// ConfirmRestored accepts a receipt only from the authenticated target. A local
// target first verifies its own payload copy, then forwards the receipt to the source.
func (service *CheckpointService) ConfirmRestored(ctx context.Context, request *regionv1.CheckpointReceiptRequest) (*regionv1.CheckpointMetadata, error) {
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
	if request.GetTargetNodeId() != nodeID {
		return nil, status.Error(codes.PermissionDenied, "checkpoint receipt target does not match the caller")
	}
	if !service.members.HasNode(request.GetSourceNodeId()) {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source is not allowlisted")
	}
	if request.GetSourceNodeId() == nodeID {
		return nil, status.Error(codes.PermissionDenied, "checkpoint source and target must be different workers")
	}
	if request.GetChecksum() == "" {
		return nil, status.Error(codes.InvalidArgument, "checkpoint receipt checksum is required")
	}
	query := checkpoint.Query{
		ID: request.GetCheckpointId(), Source: request.GetSourceNodeId(), Target: request.GetTargetNodeId(),
		Region: id, Epoch: request.GetEpoch(), Checksum: request.GetChecksum(),
	}
	if service.localNodeID == "" {
		if query.Source != service.peerNodeID {
			return nil, status.Error(codes.PermissionDenied, "checkpoint source does not match this sidecar")
		}
		metadata, receipt, err := service.store.ConfirmRestored(ctx, query)
		if err != nil {
			return nil, checkpointError(err)
		}
		return checkpointReceiptMetadata(metadata, receipt), nil
	}
	if metadata, receipt, err := service.store.Status(ctx, query); err == nil {
		return checkpointReceiptMetadata(metadata, receipt), nil
	} else if !errors.Is(err, checkpoint.ErrNotConfirmed) {
		return nil, checkpointError(err)
	}
	if _, _, err := service.store.Read(ctx, query); err != nil {
		return nil, checkpointError(err)
	}
	connection, err := service.dialSource(request.GetSourceAddress(), query.Source)
	if err != nil {
		return nil, err
	}
	defer connection.Close()
	response, err := regionv1.NewCheckpointServiceClient(connection).ConfirmRestored(ctx, &regionv1.CheckpointReceiptRequest{
		NodeId: query.Target, CheckpointId: query.ID, SourceNodeId: query.Source,
		TargetNodeId: query.Target, Region: request.GetRegion(), Epoch: query.Epoch, Checksum: query.Checksum,
	})
	if err != nil {
		return nil, err
	}
	if err := validateCheckpointReceipt(response, query); err != nil {
		if errors.Is(err, errCheckpointMismatch) {
			return nil, status.Error(codes.PermissionDenied, err.Error())
		}
		return nil, status.Error(codes.DataLoss, "checkpoint source returned an invalid restore receipt")
	}
	metadata, receipt, err := service.store.ConfirmRestoredAt(ctx, query, response.GetRestoredAt().AsTime())
	if err != nil {
		return nil, checkpointError(err)
	}
	return checkpointReceiptMetadata(metadata, receipt), nil
}

// CheckpointStatus is local to the source JVM. Remote workers can submit a
// receipt, but cannot use this RPC to enumerate source checkpoint state.
func (service *CheckpointService) CheckpointStatus(ctx context.Context, request *regionv1.CheckpointReceiptRequest) (*regionv1.CheckpointMetadata, error) {
	if service.localNodeID == "" {
		return nil, status.Error(codes.PermissionDenied, "checkpoint status is available only to the local source JVM")
	}
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if request.GetSourceNodeId() != nodeID || request.GetTargetNodeId() == nodeID || !service.members.HasNode(request.GetTargetNodeId()) {
		return nil, status.Error(codes.PermissionDenied, "checkpoint status participants do not match this source sidecar")
	}
	id, err := parseRegion(request.GetRegion())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	query := checkpoint.Query{
		ID: request.GetCheckpointId(), Source: request.GetSourceNodeId(), Target: request.GetTargetNodeId(),
		Region: id, Epoch: request.GetEpoch(),
	}
	metadata, receipt, err := service.store.Status(ctx, query)
	if err != nil {
		return nil, checkpointError(err)
	}
	return checkpointReceiptMetadata(metadata, receipt), nil
}

func checkpointMetadata(metadata checkpoint.Metadata) *regionv1.CheckpointMetadata {
	return &regionv1.CheckpointMetadata{
		Id: metadata.ID, Region: regionToProto(metadata.Region), Epoch: metadata.Epoch,
		SourceNodeId: metadata.Source, TargetNodeId: metadata.Target, Size: metadata.Size,
		Checksum: metadata.Checksum, CreatedAt: timestamppb.New(metadata.CreatedAt),
	}
}

func checkpointReceiptMetadata(metadata checkpoint.Metadata, receipt checkpoint.Receipt) *regionv1.CheckpointMetadata {
	encoded := checkpointMetadata(metadata)
	encoded.Restored = true
	encoded.RestoredAt = timestamppb.New(receipt.RestoredAt)
	return encoded
}

func checkpointPayload(metadata checkpoint.Metadata, payload []byte) *regionv1.CheckpointPayload {
	return &regionv1.CheckpointPayload{Metadata: checkpointMetadata(metadata), Payload: payload}
}

func checkpointFromProto(response *regionv1.CheckpointPayload) (checkpoint.Metadata, []byte, error) {
	if response == nil {
		return checkpoint.Metadata{}, nil, errors.New("checkpoint payload is required")
	}
	metadata, err := checkpointMetadataFromProto(response.GetMetadata())
	if err != nil {
		return checkpoint.Metadata{}, nil, err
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

func checkpointMetadataFromProto(encoded *regionv1.CheckpointMetadata) (checkpoint.Metadata, error) {
	if encoded == nil || encoded.GetCreatedAt() == nil || encoded.GetCreatedAt().GetSeconds() == 0 || encoded.GetCreatedAt().CheckValid() != nil {
		return checkpoint.Metadata{}, errors.New("valid checkpoint metadata and creation time are required")
	}
	id, err := parseRegion(encoded.GetRegion())
	if err != nil {
		return checkpoint.Metadata{}, err
	}
	metadata := checkpoint.Metadata{
		FormatVersion: checkpoint.FormatVersion,
		ID:            encoded.GetId(), Region: id, Epoch: encoded.GetEpoch(),
		Source: encoded.GetSourceNodeId(), Target: encoded.GetTargetNodeId(), Size: encoded.GetSize(),
		Checksum: encoded.GetChecksum(), CreatedAt: encoded.GetCreatedAt().AsTime(),
	}
	if err := metadata.Validate(); err != nil {
		return checkpoint.Metadata{}, err
	}
	return metadata, nil
}

func validateCheckpointReceipt(encoded *regionv1.CheckpointMetadata, query checkpoint.Query) error {
	if encoded == nil || !encoded.GetRestored() || encoded.GetRestoredAt() == nil ||
		encoded.GetRestoredAt().GetSeconds() == 0 || encoded.GetRestoredAt().CheckValid() != nil {
		return errors.New("checkpoint source returned an invalid restore receipt")
	}
	metadata, err := checkpointMetadataFromProto(encoded)
	if err != nil {
		return err
	}
	if metadata.ID != query.ID || metadata.Source != query.Source || metadata.Target != query.Target ||
		metadata.Region != query.Region || metadata.Epoch != query.Epoch || metadata.Checksum != query.Checksum {
		return errCheckpointMismatch
	}
	return nil
}

func checkpointError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, checkpoint.ErrNotFound):
		return status.Error(codes.NotFound, "checkpoint not found")
	case errors.Is(err, checkpoint.ErrAlreadyExists):
		return status.Error(codes.AlreadyExists, "checkpoint already exists")
	case errors.Is(err, checkpoint.ErrNotConfirmed):
		return status.Error(codes.FailedPrecondition, "target has not confirmed the restored checkpoint")
	case errors.Is(err, checkpoint.ErrPayloadTooLarge):
		return status.Error(codes.ResourceExhausted, "checkpoint payload is too large")
	case errors.Is(err, checkpoint.ErrChecksum):
		return status.Error(codes.DataLoss, "checkpoint integrity validation failed")
	case errors.Is(err, checkpoint.ErrInvalid):
		return status.Error(codes.InvalidArgument, "checkpoint validation failed")
	default:
		log.Printf("checkpoint operation failed: %v", err)
		return status.Error(codes.Unavailable, "checkpoint operation failed")
	}
}
