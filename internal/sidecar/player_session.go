package sidecar

import (
	"context"
	"errors"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const playerSessionTimeout = 30 * time.Second

// TakeoverAuthorizer verifies that nodeID may take over a player session. The
// coordinator implements it with the Region placement source and the live
// leader lease for playerRegion; a nil authorizer fails closed.
type TakeoverAuthorizer interface {
	AuthorizeTakeover(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID) error
}

// TakeoverAuthorizerFunc adapts a function to TakeoverAuthorizer.
type TakeoverAuthorizerFunc func(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID) error

func (authorize TakeoverAuthorizerFunc) AuthorizeTakeover(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID) error {
	return authorize(ctx, nodeID, playerUUID, playerRegion)
}

// PlayerSessionAuthority serves the player-only state machine to authenticated workers.
type PlayerSessionAuthority struct {
	playerv1.UnimplementedPlayerSessionServiceServer
	store    *session.Store
	members  *authority.Membership
	takeover TakeoverAuthorizer
}

func NewPlayerSessionAuthority(store *session.Store, members *authority.Membership) (*PlayerSessionAuthority, error) {
	return NewPlayerSessionAuthorityWithAuthorizer(store, members, nil)
}

// NewPlayerSessionAuthorityWithAuthorizer enables authority-verified session
// takeover. A nil authorizer keeps takeover disabled and fail-closed.
func NewPlayerSessionAuthorityWithAuthorizer(store *session.Store, members *authority.Membership, takeover TakeoverAuthorizer) (*PlayerSessionAuthority, error) {
	if store == nil || members == nil {
		return nil, errors.New("player session store and worker allowlist are required")
	}
	return &PlayerSessionAuthority{store: store, members: members, takeover: takeover}, nil
}

func (service *PlayerSessionAuthority) caller(ctx context.Context, claimed string) (string, error) {
	return authenticatedWorker(ctx, service.members, claimed)
}

func (service *PlayerSessionAuthority) Acquire(ctx context.Context, request *playerv1.PlayerSessionAcquireRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return playerSessionResponse(service.store.Acquire(ctx, nodeID, request.GetPlayerUuid()))
}

func (service *PlayerSessionAuthority) Query(ctx context.Context, request *playerv1.PlayerSessionQueryRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return playerSessionResponse(service.store.Query(ctx, nodeID, request.GetPlayerUuid()))
}

func (service *PlayerSessionAuthority) Begin(ctx context.Context, request *playerv1.PlayerSessionBeginRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if !service.members.HasNode(request.GetTargetNodeId()) {
		return nil, status.Error(codes.InvalidArgument, "transfer target must be an allowlisted worker")
	}
	return playerSessionResponse(service.store.Begin(ctx, nodeID, request.GetPlayerUuid(), request.GetExpectedSessionEpoch(), request.GetTargetNodeId(), request.GetTransferId()))
}

func (service *PlayerSessionAuthority) Seal(ctx context.Context, request *playerv1.PlayerSessionSealRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return playerSessionResponse(service.store.Seal(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshot(), request.GetSnapshotChecksum()))
}

func (service *PlayerSessionAuthority) TargetReady(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return playerSessionResponse(service.store.TargetReady(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum()))
}

func (service *PlayerSessionAuthority) Commit(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return playerSessionResponse(service.store.Commit(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum()))
}

func (service *PlayerSessionAuthority) MarkTransferSent(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return playerSessionResponse(service.store.MarkTransferSent(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum()))
}

func (service *PlayerSessionAuthority) PrepareJoin(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionJoinResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	transferredIntent := true
	switch request.GetJoinIntent() {
	case playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_UNSPECIFIED,
		playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_TRANSFER:
	case playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_LOGIN:
		transferredIntent = false
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown player session join intent")
	}
	record, snapshot, restoreRequired, err := service.store.PrepareJoinWithIntent(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum(), transferredIntent)
	if err != nil {
		return nil, playerSessionError(err)
	}
	return &playerv1.PlayerSessionJoinResponse{Session: playerSessionProto(record), Snapshot: snapshot, RestoreRequired: restoreRequired}, nil
}

func (service *PlayerSessionAuthority) JoinComplete(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	return playerSessionResponse(service.store.JoinComplete(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum()))
}

func (service *PlayerSessionAuthority) PutPlayerData(ctx context.Context, request *playerv1.PlayerDataPutRequest) (*playerv1.PlayerDataPutResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	playerRegion := region.ID{World: request.GetRegionWorld(), X: int(request.GetRegionX()), Z: int(request.GetRegionZ())}
	record, err := service.store.PutPlayerData(ctx, nodeID, request.GetPlayerUuid(), request.GetSessionEpoch(), request.GetExpectedVersion(), request.GetSnapshot(), request.GetSnapshotChecksum(), playerRegion)
	if err != nil {
		return nil, playerDataError(err)
	}
	return &playerv1.PlayerDataPutResponse{Record: playerDataProto(record)}, nil
}

func (service *PlayerSessionAuthority) GetPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, snapshot, err := service.store.GetPlayerData(ctx, nodeID, request.GetPlayerUuid(), request.GetSessionEpoch())
	if err != nil {
		return nil, playerDataError(err)
	}
	return &playerv1.PlayerDataGetResponse{Record: playerDataProto(record), Snapshot: snapshot}, nil
}

// QueryPlayerData returns only the latest record metadata. It never returns
// snapshot bytes and lets a candidate node discover the recorded Region before
// requesting an authority-verified takeover.
func (service *PlayerSessionAuthority) QueryPlayerData(ctx context.Context, request *playerv1.PlayerDataQueryRequest) (*playerv1.PlayerDataRecord, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.store.QueryPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		return nil, playerDataError(err)
	}
	return playerDataProto(record), nil
}

func (service *PlayerSessionAuthority) GetPreviousPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, snapshot, err := service.store.GetPreviousPlayerData(ctx, nodeID, request.GetPlayerUuid(), request.GetSessionEpoch())
	if err != nil {
		return nil, playerDataError(err)
	}
	return &playerv1.PlayerDataGetResponse{Record: playerDataProto(record), Snapshot: snapshot}, nil
}

// Takeover moves a pristine ACTIVE session to the caller. The authority must
// verify that the caller owns the player's recorded Region; the authorizer is
// required so an unconfigured authority fails closed.
func (service *PlayerSessionAuthority) Takeover(ctx context.Context, request *playerv1.PlayerSessionTakeoverRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if service.takeover == nil {
		return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires an authority-verified Region placement or lease")
	}
	playerRegion := region.ID{World: request.GetRegionWorld(), X: int(request.GetRegionX()), Z: int(request.GetRegionZ())}
	if err := playerRegion.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, "player-session takeover requires a valid Region")
	}
	record, err := service.store.QueryPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		if errors.Is(err, session.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires a published player-data snapshot with a recorded Region")
		}
		return nil, playerDataError(err)
	}
	if record.RegionWorld == "" {
		return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires a Region recorded with the last player-data snapshot")
	}
	if record.RegionWorld != playerRegion.World || record.RegionX != playerRegion.X || record.RegionZ != playerRegion.Z {
		return nil, playerDataStatus(&session.PlayerDataFenceError{Reason: "region_mismatch", Version: record.Version,
			OwnerNodeID: record.OwnerNodeID, SessionEpoch: record.SessionEpoch})
	}
	if err := service.takeover.AuthorizeTakeover(ctx, nodeID, request.GetPlayerUuid(), playerRegion); err != nil {
		return nil, status.Errorf(codes.PermissionDenied, "player-session takeover is not authorized: %v", err)
	}
	return playerSessionResponse(service.store.Takeover(ctx, nodeID, request.GetPlayerUuid(), request.GetExpectedSessionEpoch(), playerRegion))
}

func playerDataProto(record session.PlayerDataRecord) *playerv1.PlayerDataRecord {
	return &playerv1.PlayerDataRecord{
		FormatVersion: record.FormatVersion, PlayerUuid: record.PlayerUUID, Version: record.Version,
		SourceNodeId: record.SourceNodeID, SnapshotChecksum: record.SnapshotChecksum, SnapshotSize: record.SnapshotSize,
		OwnerNodeId: record.OwnerNodeID, SessionEpoch: record.SessionEpoch,
		PreviousVersion: record.PreviousVersion, PreviousChecksum: record.PreviousChecksum,
		RegionWorld: record.RegionWorld, RegionX: int32(record.RegionX), RegionZ: int32(record.RegionZ),
	}
}

// playerDataError maps the cluster-specific fence and CAS errors to gRPC codes
// with structured PlayerDataFence details. Other errors use the session mapping.
func playerDataError(err error) error {
	var fence *session.PlayerDataFenceError
	if errors.As(err, &fence) {
		return playerDataStatus(fence)
	}
	var conflict *session.PlayerDataVersionConflictError
	if errors.As(err, &conflict) {
		return playerDataStatus(&session.PlayerDataFenceError{
			Reason: "version_conflict", Version: conflict.CurrentVersion, OwnerNodeID: conflict.OwnerNodeID,
			SessionEpoch: conflict.SessionEpoch, State: conflict.State, ExpectedVersion: conflict.ExpectedVersion,
		})
	}
	return playerSessionError(err)
}

func playerDataStatus(failure *session.PlayerDataFenceError) error {
	code := codes.FailedPrecondition
	if failure.Reason == "version_conflict" {
		code = codes.Aborted
	}
	base := status.New(code, failure.Error())
	detail := &playerv1.PlayerDataFence{
		Reason: failure.Reason, CurrentVersion: failure.Version, OwnerNodeId: failure.OwnerNodeID,
		SessionEpoch: failure.SessionEpoch, State: playerSessionStateProto(failure.State),
		ExpectedVersion: failure.ExpectedVersion,
	}
	if detailed, detailErr := base.WithDetails(detail); detailErr == nil {
		return detailed.Err()
	}
	return base.Err()
}

func playerSessionResponse(record session.Record, err error) (*playerv1.PlayerSessionResponse, error) {
	if err != nil {
		return nil, playerSessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func playerSessionStateProto(state session.State) playerv1.PlayerSessionState {
	switch state {
	case session.Active:
		return playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE
	case session.Sealing:
		return playerv1.PlayerSessionState_PLAYER_SESSION_STATE_SEALING
	case session.Sealed:
		return playerv1.PlayerSessionState_PLAYER_SESSION_STATE_SEALED
	case session.TargetReady:
		return playerv1.PlayerSessionState_PLAYER_SESSION_STATE_TARGET_READY
	case session.Committed:
		return playerv1.PlayerSessionState_PLAYER_SESSION_STATE_COMMITTED
	default:
		return playerv1.PlayerSessionState_PLAYER_SESSION_STATE_UNSPECIFIED
	}
}

func playerSessionProto(record session.Record) *playerv1.PlayerSession {
	state := playerSessionStateProto(record.State)
	return &playerv1.PlayerSession{
		FormatVersion: record.FormatVersion, PlayerUuid: record.PlayerUUID, SessionEpoch: record.SessionEpoch,
		OwnerNodeId: record.OwnerNodeID, State: state, SourceNodeId: record.SourceNodeID, TargetNodeId: record.TargetNodeID,
		TransferId: record.TransferID, TransferSourceEpoch: record.TransferSourceEpoch,
		SnapshotChecksum: record.SnapshotChecksum, SnapshotSize: record.SnapshotSize,
		TransferSent: record.TransferSent,
	}
}

func playerSessionError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, session.ErrInvalidRequest):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, session.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, session.ErrConflict):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, session.ErrPermission):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, session.ErrUnsupportedPlayerData):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, session.ErrPlayerDataFence):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, session.ErrPlayerDataVersionConflict):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, session.ErrClosed):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return status.Error(codes.Internal, "player session authority failed")
	}
}

// PlayerSessionProxy binds loopback callers to this sidecar and never falls back to a local authority.
type PlayerSessionProxy struct {
	playerv1.UnimplementedPlayerSessionServiceServer
	nodeID   string
	upstream playerv1.PlayerSessionServiceClient
}

func NewPlayerSessionProxy(nodeID string, upstream playerv1.PlayerSessionServiceClient) (*PlayerSessionProxy, error) {
	if !authority.ValidNodeID(nodeID) || upstream == nil {
		return nil, errors.New("valid node ID and upstream player session authority are required")
	}
	return &PlayerSessionProxy{nodeID: nodeID, upstream: upstream}, nil
}

func (proxy *PlayerSessionProxy) Acquire(ctx context.Context, request *playerv1.PlayerSessionAcquireRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.Acquire)
}

func (proxy *PlayerSessionProxy) Query(ctx context.Context, request *playerv1.PlayerSessionQueryRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.Query)
}

func (proxy *PlayerSessionProxy) Begin(ctx context.Context, request *playerv1.PlayerSessionBeginRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.Begin)
}

func (proxy *PlayerSessionProxy) Seal(ctx context.Context, request *playerv1.PlayerSessionSealRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.Seal)
}

func (proxy *PlayerSessionProxy) TargetReady(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.TargetReady)
}

func (proxy *PlayerSessionProxy) Commit(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.Commit)
}

func (proxy *PlayerSessionProxy) MarkTransferSent(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.MarkTransferSent)
}

func (proxy *PlayerSessionProxy) PrepareJoin(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionJoinResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.PrepareJoin)
}

func (proxy *PlayerSessionProxy) JoinComplete(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.JoinComplete)
}

func (proxy *PlayerSessionProxy) PutPlayerData(ctx context.Context, request *playerv1.PlayerDataPutRequest) (*playerv1.PlayerDataPutResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.PutPlayerData)
}

func (proxy *PlayerSessionProxy) GetPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.GetPlayerData)
}

func (proxy *PlayerSessionProxy) QueryPlayerData(ctx context.Context, request *playerv1.PlayerDataQueryRequest) (*playerv1.PlayerDataRecord, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.QueryPlayerData)
}

func (proxy *PlayerSessionProxy) GetPreviousPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.GetPreviousPlayerData)
}

func (proxy *PlayerSessionProxy) Takeover(ctx context.Context, request *playerv1.PlayerSessionTakeoverRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, request, proxy.upstream.Takeover)
}

func forwardPlayerSession[T interface{ GetNodeId() string }, R any](ctx context.Context, nodeID string, request T, call func(context.Context, T, ...grpc.CallOption) (R, error)) (R, error) {
	if request.GetNodeId() != nodeID {
		var result R
		return result, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	ctx, cancel := context.WithTimeout(ctx, playerSessionTimeout)
	defer cancel()
	return call(ctx, request,
		grpc.MaxCallRecvMsgSize(session.MaxSnapshotBytes+64<<10),
		grpc.MaxCallSendMsgSize(session.MaxSnapshotBytes+64<<10))
}
