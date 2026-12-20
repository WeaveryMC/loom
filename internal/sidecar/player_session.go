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

// PlayerSessionAuthorizer verifies that nodeID holds the Region placement and
// live leader lease for playerRegion and invokes use while the authority
// boundary is still held. Both player-data publish and player-session takeover
// or claim run their local write inside use, so a lease expiry, ForceHandoff,
// or ownership change cannot interleave between authorization and the store
// write. The verified lease is passed to use as a precondition and must not be
// discarded. The coordinator implements this with authority.Service
// WithLeaderLease; a nil authorizer fails closed.
type PlayerSessionAuthorizer interface {
	WithPlayerRegionLease(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID, use func(authority.Lease) error) error
}

// PlayerSessionAuthorizerFunc adapts a function to PlayerSessionAuthorizer.
type PlayerSessionAuthorizerFunc func(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID, use func(authority.Lease) error) error

func (authorize PlayerSessionAuthorizerFunc) WithPlayerRegionLease(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID, use func(authority.Lease) error) error {
	return authorize(ctx, nodeID, playerUUID, playerRegion, use)
}

// PlayerSessionAuthority serves the player-only state machine to authenticated workers.
type PlayerSessionAuthority struct {
	playerv1.UnimplementedPlayerSessionServiceServer
	store      *session.Store
	members    *authority.Membership
	authorizer PlayerSessionAuthorizer
}

func NewPlayerSessionAuthority(store *session.Store, members *authority.Membership) (*PlayerSessionAuthority, error) {
	return NewPlayerSessionAuthorityWithAuthorizer(store, members, nil)
}

// NewPlayerSessionAuthorityWithAuthorizer enables authority-verified player-data
// publish and session takeover/claim. A nil authorizer keeps all of them
// disabled and fail-closed.
func NewPlayerSessionAuthorityWithAuthorizer(store *session.Store, members *authority.Membership, authorizer PlayerSessionAuthorizer) (*PlayerSessionAuthority, error) {
	if store == nil || members == nil {
		return nil, errors.New("player session store and worker allowlist are required")
	}
	return &PlayerSessionAuthority{store: store, members: members, authorizer: authorizer}, nil
}

func (service *PlayerSessionAuthority) caller(ctx context.Context, claimed string) (string, error) {
	return authenticatedWorker(ctx, service.members, claimed)
}

func (service *PlayerSessionAuthority) Acquire(ctx context.Context, request *playerv1.PlayerSessionAcquireRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.store.Acquire(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		var missing *session.PlayerDataWithoutSessionError
		if errors.As(err, &missing) {
			return nil, playerDataStatus(&session.PlayerDataFenceError{
				Reason: "player_data_without_session", Version: missing.Version,
			})
		}
		return nil, playerSessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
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
	if err := playerRegion.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, "player-data publish requires a valid Region")
	}
	if service.authorizer == nil {
		return nil, status.Error(codes.FailedPrecondition, "player-data publish requires an authority-verified Region placement or lease")
	}
	var record session.PlayerDataRecord
	var storeErr error
	applied := false
	authErr := service.authorizer.WithPlayerRegionLease(ctx, nodeID, request.GetPlayerUuid(), playerRegion, func(lease authority.Lease) error {
		if err := requireSessionLease(lease, nodeID); err != nil {
			return err
		}
		applied = true
		record, storeErr = service.store.PutPlayerData(ctx, nodeID, request.GetPlayerUuid(), request.GetSessionEpoch(), request.GetExpectedVersion(), request.GetSnapshot(), request.GetSnapshotChecksum(), playerRegion)
		return storeErr
	})
	if storeErr != nil {
		return nil, playerDataError(storeErr)
	}
	if authErr != nil {
		return nil, sessionAuthorizationError("player-data publish", authErr)
	}
	if !applied {
		return nil, status.Error(codes.FailedPrecondition, "player-data publish was not authorized for this Region")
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

// QueryPlayerData returns the latest record metadata paired with the current
// session owner/epoch/state. It never returns snapshot bytes and lets a
// candidate node discover the recorded Region before requesting an
// authority-verified takeover or claim.
func (service *PlayerSessionAuthority) QueryPlayerData(ctx context.Context, request *playerv1.PlayerDataQueryRequest) (*playerv1.PlayerDataQueryResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	query, err := service.store.QueryPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		return nil, playerDataError(err)
	}
	response := &playerv1.PlayerDataQueryResponse{Record: playerDataProto(query.Record)}
	if query.HasSession {
		response.CurrentOwnerNodeId = query.Session.OwnerNodeID
		response.CurrentSessionEpoch = query.Session.SessionEpoch
		response.SessionState = playerSessionStateProto(query.Session.State)
	}
	return response, nil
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
// verify that the caller owns the player's recorded Region and keep that lease
// boundary held through the session write; the authorizer is required so an
// unconfigured authority fails closed.
func (service *PlayerSessionAuthority) Takeover(ctx context.Context, request *playerv1.PlayerSessionTakeoverRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if service.authorizer == nil {
		return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires an authority-verified Region placement or lease")
	}
	playerRegion := region.ID{World: request.GetRegionWorld(), X: int(request.GetRegionX()), Z: int(request.GetRegionZ())}
	if err := playerRegion.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, "player-session takeover requires a valid Region")
	}
	query, err := service.store.QueryPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		if errors.Is(err, session.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires a published player-data snapshot with a recorded Region")
		}
		return nil, playerDataError(err)
	}
	if !query.HasSession {
		return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires an existing player session; use Claim when only player data exists")
	}
	record := query.Record
	if record.RegionWorld == "" {
		return nil, playerDataStatus(playerDataRegionFence(query, "region_missing", record.Version))
	}
	if record.RegionWorld != playerRegion.World || record.RegionX != playerRegion.X || record.RegionZ != playerRegion.Z {
		return nil, playerDataStatus(playerDataRegionFence(query, "region_mismatch", record.Version))
	}
	var taken session.Record
	var storeErr error
	applied := false
	authErr := service.authorizer.WithPlayerRegionLease(ctx, nodeID, request.GetPlayerUuid(), playerRegion, func(lease authority.Lease) error {
		if err := requireSessionLease(lease, nodeID); err != nil {
			return err
		}
		applied = true
		taken, storeErr = service.store.Takeover(ctx, nodeID, request.GetPlayerUuid(), request.GetExpectedSessionEpoch(), playerRegion, regionLeasePrecondition(lease))
		return storeErr
	})
	if storeErr != nil {
		return nil, playerDataError(storeErr)
	}
	if authErr != nil {
		return nil, sessionAuthorizationError("player-session takeover", authErr)
	}
	if !applied {
		return nil, status.Error(codes.PermissionDenied, "player-session takeover is not authorized")
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(taken)}, nil
}

// Claim creates a pristine ACTIVE session at epoch 1 when player data exists
// without a session record. The caller must present the recorded Region and be
// authorized for that Region; Acquire deliberately fails closed for this state.
func (service *PlayerSessionAuthority) Claim(ctx context.Context, request *playerv1.PlayerSessionClaimRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if service.authorizer == nil {
		return nil, status.Error(codes.FailedPrecondition, "player-session claim requires an authority-verified Region placement or lease")
	}
	playerRegion := region.ID{World: request.GetRegionWorld(), X: int(request.GetRegionX()), Z: int(request.GetRegionZ())}
	if err := playerRegion.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, "player-session claim requires a valid Region")
	}
	query, err := service.store.QueryPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		if errors.Is(err, session.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session claim requires a published player-data snapshot with a recorded Region")
		}
		return nil, playerDataError(err)
	}
	if query.HasSession {
		return nil, status.Error(codes.FailedPrecondition, "player-session claim requires a missing session record; use Takeover")
	}
	record := query.Record
	if record.RegionWorld == "" {
		return nil, playerDataStatus(playerDataRegionFence(query, "region_missing", record.Version))
	}
	if record.RegionWorld != playerRegion.World || record.RegionX != playerRegion.X || record.RegionZ != playerRegion.Z {
		return nil, playerDataStatus(playerDataRegionFence(query, "region_mismatch", record.Version))
	}
	var claimed session.Record
	var storeErr error
	applied := false
	authErr := service.authorizer.WithPlayerRegionLease(ctx, nodeID, request.GetPlayerUuid(), playerRegion, func(lease authority.Lease) error {
		if err := requireSessionLease(lease, nodeID); err != nil {
			return err
		}
		applied = true
		claimed, storeErr = service.store.Claim(ctx, nodeID, request.GetPlayerUuid(), playerRegion, regionLeasePrecondition(lease))
		return storeErr
	})
	if storeErr != nil {
		return nil, playerDataError(storeErr)
	}
	if authErr != nil {
		return nil, sessionAuthorizationError("player-session claim", authErr)
	}
	if !applied {
		return nil, status.Error(codes.PermissionDenied, "player-session claim is not authorized")
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(claimed)}, nil
}

func requireSessionLease(lease authority.Lease, nodeID string) error {
	if lease.Owner != nodeID || lease.State != region.Leader || lease.Epoch == 0 {
		return region.ErrNotOwner
	}
	if !lease.ExpiresAt.After(time.Now().UTC()) {
		return region.ErrLeaseExpired
	}
	return nil
}

func regionLeasePrecondition(lease authority.Lease) session.RegionLeasePrecondition {
	return session.RegionLeasePrecondition{Epoch: lease.Epoch, Owner: lease.Owner, State: lease.State, ExpiresAt: lease.ExpiresAt}
}

func playerDataRegionFence(query session.PlayerDataQuery, reason string, version uint64) *session.PlayerDataFenceError {
	fence := &session.PlayerDataFenceError{Reason: reason, Version: version}
	if query.HasSession {
		fence.OwnerNodeID = query.Session.OwnerNodeID
		fence.SessionEpoch = query.Session.SessionEpoch
		fence.State = query.Session.State
	}
	return fence
}

func sessionAuthorizationError(operation string, err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	return status.Errorf(codes.PermissionDenied, "%s is not authorized: %v", operation, err)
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
	case errors.Is(err, session.ErrRegionLease):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, session.ErrUnsupportedPlayerData):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, session.ErrPlayerDataFence):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, session.ErrPlayerDataWithoutSession):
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
	timeout  time.Duration
	observer *UpstreamObserver
}

func NewPlayerSessionProxy(nodeID string, upstream playerv1.PlayerSessionServiceClient, options ...ProxyOption) (*PlayerSessionProxy, error) {
	if !authority.ValidNodeID(nodeID) || upstream == nil {
		return nil, errors.New("valid node ID and upstream player session authority are required")
	}
	resolved, err := resolveProxyOptions(options)
	if err != nil {
		return nil, err
	}
	return &PlayerSessionProxy{nodeID: nodeID, upstream: upstream, timeout: resolved.timeout, observer: resolved.observer}, nil
}

func (proxy *PlayerSessionProxy) Acquire(ctx context.Context, request *playerv1.PlayerSessionAcquireRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.Acquire", request, proxy.upstream.Acquire)
}

func (proxy *PlayerSessionProxy) Query(ctx context.Context, request *playerv1.PlayerSessionQueryRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.Query", request, proxy.upstream.Query)
}

func (proxy *PlayerSessionProxy) Begin(ctx context.Context, request *playerv1.PlayerSessionBeginRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.Begin", request, proxy.upstream.Begin)
}

func (proxy *PlayerSessionProxy) Seal(ctx context.Context, request *playerv1.PlayerSessionSealRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.Seal", request, proxy.upstream.Seal)
}

func (proxy *PlayerSessionProxy) TargetReady(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.TargetReady", request, proxy.upstream.TargetReady)
}

func (proxy *PlayerSessionProxy) Commit(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.Commit", request, proxy.upstream.Commit)
}

func (proxy *PlayerSessionProxy) MarkTransferSent(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.MarkTransferSent", request, proxy.upstream.MarkTransferSent)
}

func (proxy *PlayerSessionProxy) PrepareJoin(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionJoinResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.PrepareJoin", request, proxy.upstream.PrepareJoin)
}

func (proxy *PlayerSessionProxy) JoinComplete(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.JoinComplete", request, proxy.upstream.JoinComplete)
}

func (proxy *PlayerSessionProxy) PutPlayerData(ctx context.Context, request *playerv1.PlayerDataPutRequest) (*playerv1.PlayerDataPutResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.PutPlayerData", request, proxy.upstream.PutPlayerData)
}

func (proxy *PlayerSessionProxy) GetPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.GetPlayerData", request, proxy.upstream.GetPlayerData)
}

func (proxy *PlayerSessionProxy) QueryPlayerData(ctx context.Context, request *playerv1.PlayerDataQueryRequest) (*playerv1.PlayerDataQueryResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.QueryPlayerData", request, proxy.upstream.QueryPlayerData)
}

func (proxy *PlayerSessionProxy) GetPreviousPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.GetPreviousPlayerData", request, proxy.upstream.GetPreviousPlayerData)
}

func (proxy *PlayerSessionProxy) Takeover(ctx context.Context, request *playerv1.PlayerSessionTakeoverRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.Takeover", request, proxy.upstream.Takeover)
}

func (proxy *PlayerSessionProxy) Claim(ctx context.Context, request *playerv1.PlayerSessionClaimRequest) (*playerv1.PlayerSessionResponse, error) {
	return forwardPlayerSession(ctx, proxy.nodeID, proxy.timeout, proxy.observer, "PlayerSession.Claim", request, proxy.upstream.Claim)
}

func forwardPlayerSession[T interface{ GetNodeId() string }, R any](ctx context.Context, nodeID string, timeout time.Duration, observer *UpstreamObserver, operation string, request T, call func(context.Context, T, ...grpc.CallOption) (R, error)) (R, error) {
	if request.GetNodeId() != nodeID {
		var result R
		return result, status.Error(codes.PermissionDenied, "node ID does not match this sidecar")
	}
	return callUpstream(ctx, timeout, observer, operation, func(ctx context.Context) (R, error) {
		return call(ctx, request,
			grpc.MaxCallRecvMsgSize(session.MaxSnapshotBytes+64<<10),
			grpc.MaxCallSendMsgSize(session.MaxSnapshotBytes+64<<10))
	})
}
