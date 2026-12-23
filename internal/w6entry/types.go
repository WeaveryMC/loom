// Package w6entry is the B1 W6 lab entry/mode/readiness layer. It is a
// read-only projection over W1/W2/W5 plus PR A compatibility models; it never
// writes authority/session/ledger/SavedData state and never deploys/contacts
// production VPS or 25565.
package w6entry

import (
	"context"
	"errors"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

var (
	ErrUnauthenticated      = errors.New("entry principal is not authenticated")
	ErrModeMismatch         = errors.New("world/configured/authority/marker mode mismatch")
	ErrCutoverRecovery      = errors.New("cutover recovery required; refusing admission")
	ErrLegacyFacadeUnitized = errors.New("legacy facade is not allowed on a unitized world")
	ErrNoOwner              = errors.New("player has no unit ownership")
	ErrAmbiguousOwner       = errors.New("player belongs to multiple units")
	ErrRouteUnavailable     = errors.New("route is not active/available")
	ErrStaleRoute           = errors.New("route/owner/epoch expectation is stale")
	ErrHintInvalid          = errors.New("route hint is invalid")
	ErrHintExpired          = errors.New("route hint is expired or outside clock skew")
	ErrHintMismatch         = errors.New("route hint does not match current ownership/session")
	ErrSessionMissing       = errors.New("reconnect session is missing")
	ErrHandoffPending       = errors.New("session handoff is not complete")
	ErrGlobalUnavailable    = errors.New("global WorldData is not ready")
	ErrReadinessUnavailable = errors.New("real readiness source unavailable")
	ErrInvalidRequest       = errors.New("invalid W6 entry request")
	ErrNotLifecycleOwner    = errors.New("caller is not the world mode owner")
)

type Mode string

const (
	ModeLegacy   Mode = "legacy"
	ModeUnitized Mode = "unitized"
)

func (m Mode) valid() bool { return m == ModeLegacy || m == ModeUnitized }

type FacadeKind string

const (
	FacadeUnitized     FacadeKind = "unitized-authority-facade"
	FacadeUnitizedGRPC FacadeKind = "unitized-authority-grpc-t142-adapter"
	FacadeLegacy       FacadeKind = "legacy-sessions-db-or-legacy-grpc"
)

type Intent string

const (
	IntentLogin     Intent = "login"
	IntentReconnect Intent = "reconnect"
)

func (i Intent) valid() bool { return i == IntentLogin || i == IntentReconnect }

// Principal is the authenticated entry identity. PlayerID/WorldID are bound by
// the authenticator, never trusted from the client request or hint.
type Principal struct {
	Subject  string
	PlayerID string
	WorldID  string
}

type Authenticator interface {
	Authenticate(ctx context.Context, token string) (Principal, error)
}

// EntryRequest intentionally has no client-supplied player/world fields; those
// come from the authenticated principal. Mode is the configured entry mode and
// is still checked against authority/marker by ModeGuard.
type EntryRequest struct {
	Token     string
	Mode      Mode
	Intent    Intent
	Hint      *RouteHint
	RequestID string
}

type DecisionKind string

const (
	DecisionRoute  DecisionKind = "route"
	DecisionRetry  DecisionKind = "retry"
	DecisionReject DecisionKind = "reject"
)

type EntryDecision struct {
	Decision         DecisionKind `json:"decision"`
	Reason           string       `json:"reason"`
	PlayerID         string       `json:"player_id,omitempty"`
	WorldID          string       `json:"world_id,omitempty"`
	UnitID           string       `json:"unit_id,omitempty"`
	OwnerNode        string       `json:"owner_node,omitempty"`
	OwnershipEpoch   uint64       `json:"ownership_epoch,omitempty"`
	AuthorityVersion uint64       `json:"authority_version,omitempty"`
	RouteVersion     uint64       `json:"route_version,omitempty"`
	SessionEpoch     uint64       `json:"session_epoch,omitempty"`
	// SessionState/SessionOwnerNode are the fresh W5 session projection used
	// by this decision (empty when the player has no session yet). They are
	// additive W6 read-model fields for B signed RouteView/NodeGate payloads.
	SessionState     string        `json:"session_state,omitempty"`
	SessionOwnerNode string        `json:"session_owner_node,omitempty"`
	RetryAfter       time.Duration `json:"retry_after,omitempty"`
	HintAccepted     bool          `json:"hint_accepted,omitempty"`
}

type UnitLister interface {
	ListUnits() ([]unitauthority.Unit, error)
}

// RouteReader is the read-only W2 route projection (RouteCache.Entry).
type RouteReader interface {
	Entry(unitID string) (unitroute.RouteEntry, bool)
}

// SessionQuery is the read-only W5 PlayerSessionService Query surface. W6
// derives the current owner from W1 and passes it as nodeID; it never writes.
type SessionQuery interface {
	Query(ctx context.Context, nodeID, playerUUID string) (session.Record, error)
}

// GlobalReady is the PR A global WorldData readiness projection.
type GlobalReady interface {
	GlobalWorldDataReady() (GlobalWorldDataStatus, error)
}
