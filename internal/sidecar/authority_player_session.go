package sidecar

import (
	"context"
	"errors"

	authn "github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	unit "github.com/WeaveryMC/loom/internal/unitauthority"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// AuthorityPlayerSession serves the existing PlayerSessionService proto from the
// unitized authority store. It differs from the legacy PlayerSessionAuthority:
// every operation goes through Store.PlayerSessions() (tx-scoped authority
// facade), never a standalone session.Store, so unit ownership/lease/entity
// fences and the ErrUnitizedBypass guard stay in force. The legacy standalone
// service remains available for legacy worlds; callers must choose a mode
// explicitly (W6 mode boundary), there is no automatic fallback.
type AuthorityPlayerSession struct {
	playerv1.UnimplementedPlayerSessionServiceServer
	authority  *unit.Store
	members    *authn.Membership
	authorizer PlayerSessionAuthorizer
}

// NewAuthorityPlayerSession constructs the unitized gRPC adapter. The existing
// PlayerSessionAuthorizer is reused for region placement/lease verification of
// PutPlayerData/Takeover/Claim; a nil authorizer keeps those calls fail-closed.
func NewAuthorityPlayerSession(authority *unit.Store, members *authn.Membership, authorizer PlayerSessionAuthorizer) (*AuthorityPlayerSession, error) {
	if authority == nil || members == nil {
		return nil, errors.New("unit authority store and worker allowlist are required")
	}
	return &AuthorityPlayerSession{authority: authority, members: members, authorizer: authorizer}, nil
}

func (service *AuthorityPlayerSession) caller(ctx context.Context, claimed string) (string, error) {
	return authenticatedWorker(ctx, service.members, claimed)
}

func (service *AuthorityPlayerSession) facade() *unit.PlayerSessionService {
	return service.authority.PlayerSessions()
}

// authorityError maps unitized authority errors before delegating to the legacy
// session/player-data status mapping, preserving structured fence detail.
func authoritySessionError(err error) error {
	if err == nil {
		return nil
	}
	var fence *session.PlayerDataFenceError
	if errors.As(err, &fence) {
		return playerDataStatus(fence)
	}
	var conflict *session.PlayerDataVersionConflictError
	if errors.As(err, &conflict) {
		return playerDataError(err)
	}
	switch {
	case errors.Is(err, unit.ErrNotReady):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, session.ErrClosed):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, session.ErrUnitizedBypass):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, unit.ErrInvalid):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, unit.ErrNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, unit.ErrNotOwner), errors.Is(err, unit.ErrLeaseRevoked), errors.Is(err, unit.ErrLeaseExpired):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, unit.ErrLeaseHeld):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, unit.ErrOldEpoch), errors.Is(err, unit.ErrConflict), errors.Is(err, unit.ErrUnresolvedHandoff), errors.Is(err, unit.ErrRequiredBoundary), errors.Is(err, unit.ErrTargetNotJoined), errors.Is(err, unit.ErrTransferPhase):
		return status.Error(codes.FailedPrecondition, err.Error())
	default:
		return playerDataError(err)
	}
}

func (service *AuthorityPlayerSession) Acquire(ctx context.Context, request *playerv1.PlayerSessionAcquireRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.facade().Acquire(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		var missing *session.PlayerDataWithoutSessionError
		if errors.As(err, &missing) {
			return nil, playerDataStatus(&session.PlayerDataFenceError{Reason: "player_data_without_session", Version: missing.Version})
		}
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) Query(ctx context.Context, request *playerv1.PlayerSessionQueryRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.facade().Query(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) Begin(ctx context.Context, request *playerv1.PlayerSessionBeginRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	if !service.members.HasNode(request.GetTargetNodeId()) {
		return nil, status.Error(codes.InvalidArgument, "transfer target must be an allowlisted worker")
	}
	record, err := service.facade().Begin(ctx, nodeID, request.GetPlayerUuid(), request.GetExpectedSessionEpoch(), request.GetTargetNodeId(), request.GetTransferId())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) Seal(ctx context.Context, request *playerv1.PlayerSessionSealRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.facade().Seal(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshot(), request.GetSnapshotChecksum())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) TargetReady(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.facade().TargetReady(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) Commit(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.facade().Commit(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) MarkTransferSent(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.facade().MarkTransferSent(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) PrepareJoin(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionJoinResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	transferredIntent := true
	switch request.GetJoinIntent() {
	case playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_UNSPECIFIED, playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_TRANSFER:
	case playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_LOGIN:
		transferredIntent = false
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown player session join intent")
	}
	record, snapshot, restoreRequired, err := service.facade().PrepareJoinWithIntent(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum(), transferredIntent)
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionJoinResponse{Session: playerSessionProto(record), Snapshot: snapshot, RestoreRequired: restoreRequired}, nil
}

func (service *AuthorityPlayerSession) JoinComplete(ctx context.Context, request *playerv1.PlayerSessionTransitionRequest) (*playerv1.PlayerSessionResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, err := service.facade().JoinComplete(ctx, nodeID, request.GetPlayerUuid(), request.GetTransferId(), request.GetExpectedSessionEpoch(), request.GetSnapshotChecksum())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(record)}, nil
}

func (service *AuthorityPlayerSession) PutPlayerData(ctx context.Context, request *playerv1.PlayerDataPutRequest) (*playerv1.PlayerDataPutResponse, error) {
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
	authErr := service.authorizer.WithPlayerRegionLease(ctx, nodeID, request.GetPlayerUuid(), playerRegion, func(lease authn.Lease) error {
		if err := requireSessionLease(lease, nodeID); err != nil {
			return err
		}
		applied = true
		record, storeErr = service.facade().PutPlayerData(ctx, nodeID, request.GetPlayerUuid(), request.GetSessionEpoch(), request.GetExpectedVersion(), request.GetSnapshot(), request.GetSnapshotChecksum(), playerRegion)
		return storeErr
	})
	if storeErr != nil {
		return nil, authoritySessionError(storeErr)
	}
	if authErr != nil {
		return nil, sessionAuthorizationError("player-data publish", authErr)
	}
	if !applied {
		return nil, status.Error(codes.FailedPrecondition, "player-data publish was not authorized for this Region")
	}
	return &playerv1.PlayerDataPutResponse{Record: playerDataProto(record)}, nil
}

func (service *AuthorityPlayerSession) GetPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, snapshot, err := service.facade().GetPlayerData(ctx, nodeID, request.GetPlayerUuid(), request.GetSessionEpoch())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerDataGetResponse{Record: playerDataProto(record), Snapshot: snapshot}, nil
}

func (service *AuthorityPlayerSession) QueryPlayerData(ctx context.Context, request *playerv1.PlayerDataQueryRequest) (*playerv1.PlayerDataQueryResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	query, err := service.facade().QueryPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	response := &playerv1.PlayerDataQueryResponse{Record: playerDataProto(query.Record)}
	if query.HasSession {
		response.CurrentOwnerNodeId = query.Session.OwnerNodeID
		response.CurrentSessionEpoch = query.Session.SessionEpoch
		response.SessionState = playerSessionStateProto(query.Session.State)
	}
	return response, nil
}

func (service *AuthorityPlayerSession) GetPreviousPlayerData(ctx context.Context, request *playerv1.PlayerDataGetRequest) (*playerv1.PlayerDataGetResponse, error) {
	nodeID, err := service.caller(ctx, request.GetNodeId())
	if err != nil {
		return nil, err
	}
	record, snapshot, err := service.facade().GetPreviousPlayerData(ctx, nodeID, request.GetPlayerUuid(), request.GetSessionEpoch())
	if err != nil {
		return nil, authoritySessionError(err)
	}
	return &playerv1.PlayerDataGetResponse{Record: playerDataProto(record), Snapshot: snapshot}, nil
}

// preflightPlayerData mirrors the legacy gRPC Takeover/Claim preflight: it
// reads the committed player-data metadata (read-only, no snapshot) before the
// region authorizer is consulted, so missing data, missing session state and
// recorded-Region mismatches keep legacy gRPC code/detail precedence. The
// unitized mutation itself still goes through Store.PlayerSessions() runMove;
// this read never writes and never bypasses unit ownership for a mutation.
func (service *AuthorityPlayerSession) preflightPlayerData(ctx context.Context, nodeID, playerUUID string) (session.PlayerDataQuery, error) {
	if !service.authority.Ready() {
		return session.PlayerDataQuery{}, unit.ErrNotReady
	}
	return service.authority.SessionStore().QueryPlayerData(ctx, nodeID, playerUUID)
}

// Takeover/Claim use the region authorizer for the Region lease precondition and
// the unitized facade's runMove for unit ownership/membership.
func (service *AuthorityPlayerSession) regionLeaseFor(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID, use func(session.RegionLeasePrecondition) error) error {
	if service.authorizer == nil {
		return status.Error(codes.FailedPrecondition, "player-session authorization requires an authority-verified Region placement or lease")
	}
	applied := false
	authErr := service.authorizer.WithPlayerRegionLease(ctx, nodeID, playerUUID, playerRegion, func(lease authn.Lease) error {
		if err := requireSessionLease(lease, nodeID); err != nil {
			return err
		}
		applied = true
		return use(regionLeasePrecondition(lease))
	})
	if authErr != nil {
		return sessionAuthorizationError("player-session authorization", authErr)
	}
	if !applied {
		return status.Error(codes.PermissionDenied, "player-session authorization is not authorized")
	}
	return nil
}

func (service *AuthorityPlayerSession) Takeover(ctx context.Context, request *playerv1.PlayerSessionTakeoverRequest) (*playerv1.PlayerSessionResponse, error) {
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
	query, err := service.preflightPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		if errors.Is(err, session.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires a published player-data snapshot with a recorded Region")
		}
		return nil, authoritySessionError(err)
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
	authErr := service.regionLeaseFor(ctx, nodeID, request.GetPlayerUuid(), playerRegion, func(lease session.RegionLeasePrecondition) error {
		taken, storeErr = service.facade().Takeover(ctx, nodeID, request.GetPlayerUuid(), request.GetExpectedSessionEpoch(), playerRegion, lease)
		return storeErr
	})
	if storeErr != nil {
		if errors.Is(storeErr, session.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires an existing player session; use Claim when only player data exists")
		}
		if errors.Is(storeErr, unit.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session takeover requires an existing target unit")
		}
		return nil, authoritySessionError(storeErr)
	}
	if authErr != nil {
		return nil, authErr
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(taken)}, nil
}

func (service *AuthorityPlayerSession) Claim(ctx context.Context, request *playerv1.PlayerSessionClaimRequest) (*playerv1.PlayerSessionResponse, error) {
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
	query, err := service.preflightPlayerData(ctx, nodeID, request.GetPlayerUuid())
	if err != nil {
		if errors.Is(err, session.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session claim requires a published player-data snapshot with a recorded Region")
		}
		return nil, authoritySessionError(err)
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
	authErr := service.regionLeaseFor(ctx, nodeID, request.GetPlayerUuid(), playerRegion, func(lease session.RegionLeasePrecondition) error {
		claimed, storeErr = service.facade().Claim(ctx, nodeID, request.GetPlayerUuid(), playerRegion, lease)
		return storeErr
	})
	if storeErr != nil {
		if errors.Is(storeErr, session.ErrConflict) {
			return nil, status.Error(codes.FailedPrecondition, "player-session claim requires a missing session record; use Takeover")
		}
		if errors.Is(storeErr, unit.ErrNotFound) {
			return nil, status.Error(codes.FailedPrecondition, "player-session claim requires an existing target unit")
		}
		return nil, authoritySessionError(storeErr)
	}
	if authErr != nil {
		return nil, authErr
	}
	return &playerv1.PlayerSessionResponse{Session: playerSessionProto(claimed)}, nil
}
