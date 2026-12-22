// Package unitroute is the B1 W2 lab projection for scheduler placement,
// route state, lease caching/forwarding, and readiness/health stubs. It is
// deliberately not a production VPS/entry implementation: it only projects
// W1 authority ownership/lease state and must fail closed when authority or
// projection inputs are unavailable. W6 owns real readiness and ingress.
package unitroute

import (
	"context"
	"errors"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// RouteState is the projection state of one unit route.
type RouteState string

const (
	RoutePlanned     RouteState = "planned"
	RouteActive      RouteState = "active"
	RouteDraining    RouteState = "draining"
	RouteFenced      RouteState = "fenced"
	RouteUnavailable RouteState = "unavailable"
)

// Reasons are stable, observable rejection/state reasons (W2-G8).
const (
	ReasonActive            = "active"
	ReasonPlanned           = "planned"
	ReasonDraining          = "draining"
	ReasonFenced            = "fenced"
	ReasonNotRecovered      = "not_recovered"
	ReasonAuthorityDown     = "authority_unavailable"
	ReasonAuthorityMismatch = "authority_mismatch"
	ReasonAuthorityEvent    = "authority_event"
	ReasonReadiness         = "readiness_not_ready"
	ReasonReadinessStale    = "readiness_stale"
	ReasonNodeUnhealthy     = "node_unhealthy"
	ReasonLeaseMissing      = "lease_missing"
	ReasonLeaseExpired      = "lease_expired"
	ReasonLeaseInvalid      = "lease_invalid"
	ReasonLeaseMismatch     = "lease_mismatch"
	ReasonRouteTTLExpired   = "route_ttl_expired"
	ReasonRouteEvicted      = "route_evicted"
	ReasonUnknownState      = "unknown_authority_state"
)

var (
	ErrNotRecovered         = errors.New("unit route cache is not recovered/ready")
	ErrRouteUnavailable     = errors.New("unit route is not available")
	ErrNoRoute              = errors.New("no route for unit/player/region")
	ErrStaleRoute           = errors.New("route expectation is stale")
	ErrAuthorityUnavailable = errors.New("unit authority unavailable")
	ErrReadinessNotReady    = errors.New("unit readiness is not ready")
	ErrNodeUnhealthy        = errors.New("target node is unhealthy")
	ErrNoCapacity           = errors.New("target node has no placement capacity")
	ErrNoTarget             = errors.New("no healthy target node")
	ErrPlanInvalid          = errors.New("placement request is invalid")
	ErrIdempotencyConflict  = errors.New("placement request id reused with a different payload")
	ErrLeaseMissing         = errors.New("cached lease missing")
	ErrLeaseExpired         = errors.New("cached lease expired")
	ErrLeaseInvalid         = errors.New("cached lease invalid")
	ErrKeysetInvalid        = errors.New("authority keyset invalid")
	ErrKeysetStale          = errors.New("authority keyset version regressed")
	ErrNoMint               = errors.New("lease cache cannot mint or extend tokens")
)

// Readiness is the W2 controlled readiness/health stub. It is not proof of
// production tick/data/subscription/WorldData readiness; W6 must supply real
// values and re-run W2-G7.
type Readiness struct {
	TickReady            bool      `json:"tick_ready"`
	DataReady            bool      `json:"data_ready"`
	SubscriptionReady    bool      `json:"subscription_ready"`
	GlobalWorldDataReady bool      `json:"global_worlddata_ready"`
	UpdatedAt            time.Time `json:"updated_at"`
}

func (r Readiness) AllReady() bool {
	return r.TickReady && r.DataReady && r.SubscriptionReady && r.GlobalWorldDataReady
}

// RouteEntry is the route projection for one unit. It never carries a lease
// token; tokens stay in LeaseCache and are forwarded/validated by authority.
type RouteEntry struct {
	World               string                 `json:"world"`
	UnitID              string                 `json:"unit_id"`
	CoreRegions         []unitauthority.Region `json:"core_regions"`
	Players             []string               `json:"players,omitempty"`
	OwnerNode           string                 `json:"owner_node"`
	OwnershipEpoch      uint64                 `json:"ownership_epoch"`
	AuthorityVersion    uint64                 `json:"authority_version"`
	PlacementGeneration uint64                 `json:"placement_generation"`
	State               RouteState             `json:"route_state"`
	Ready               bool                   `json:"ready"`
	Readiness           Readiness              `json:"readiness"`
	NodeHealthy         bool                   `json:"node_healthy"`
	LeaseID             string                 `json:"lease_id,omitempty"`
	LeaseExpiresAt      time.Time              `json:"lease_expires_at,omitempty"`
	RouteVersion        uint64                 `json:"route_version"`
	TTLMS               int64                  `json:"ttl_ms"`
	UpdatedAt           time.Time              `json:"updated_at"`
	StaleAfter          time.Time              `json:"stale_after"`
	Reason              string                 `json:"reason"`
}

// RouteExpectation fences a caller holding an older route projection. Zero
// fields are wildcards; callers that need stale-route rejection should pass
// the route_version/authority_version/ownership_epoch they observed.
type RouteExpectation struct {
	World            string
	RouteVersion     uint64
	AuthorityVersion uint64
	OwnershipEpoch   uint64
}

// RouteEvent is W2 observability evidence. It is emitted by RouteCache and
// by scheduler decisions; it does not carry tokens or private keys.
type RouteEvent struct {
	Sequence         uint64    `json:"sequence"`
	At               time.Time `json:"at"`
	Kind             string    `json:"kind"` // route | lease | readiness | scheduler | authority
	Action           string    `json:"action"`
	UnitID           string    `json:"unit_id,omitempty"`
	Node             string    `json:"node,omitempty"`
	LeaseID          string    `json:"lease_id,omitempty"`
	State            string    `json:"state,omitempty"`
	Reason           string    `json:"reason,omitempty"`
	RouteVersion     uint64    `json:"route_version,omitempty"`
	AuthorityVersion uint64    `json:"authority_version,omitempty"`
	OwnershipEpoch   uint64    `json:"ownership_epoch,omitempty"`
	TTLMs            int64     `json:"ttl_ms,omitempty"`
}

// Config controls W2 lab projection TTLs and trust pin. All durations are
// injectable; zero uses conservative lab defaults (5s route/cache, 2s
// readiness). PinnedRootID/PinnedRootPublicHex are an out-of-band trust pin.
type Config struct {
	RouteTTL            time.Duration
	CacheTTL            time.Duration
	ReadinessTTL        time.Duration
	PollInterval        time.Duration
	PinnedRootID        string
	PinnedRootPublicHex string
	Now                 func() time.Time
	EventLimit          int
}

func (c Config) withDefaults() Config {
	if c.RouteTTL <= 0 {
		c.RouteTTL = 5 * time.Second
	}
	if c.CacheTTL <= 0 {
		c.CacheTTL = 5 * time.Second
	}
	if c.ReadinessTTL <= 0 {
		c.ReadinessTTL = 2 * time.Second
	}
	if c.PollInterval <= 0 {
		c.PollInterval = 100 * time.Millisecond
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.EventLimit <= 0 {
		c.EventLimit = 512
	}
	if c.RouteTTL > c.CacheTTL {
		c.RouteTTL = c.CacheTTL
	}
	return c
}

// Authority is the W1 public surface used by W2. W2 never reads the authority
// bbolt DB directly and never signs/mints leases.
type Authority interface {
	CreateUnit(caller, opID string, plan unitauthority.UnitPlan) (unitauthority.Unit, error)
	GetUnit(unitID string) (unitauthority.Unit, error)
	ListUnits() ([]unitauthority.Unit, error)
	AcquireUnitLease(caller, opID, unitID, node string, ttl time.Duration) (unitauthority.Lease, error)
	RenewUnitLease(caller, opID, leaseID, node string, ttl time.Duration) (unitauthority.Lease, error)
	ReleaseUnitLease(caller, opID, leaseID, node string) (unitauthority.Lease, error)
	RevokeUnitLease(caller, opID, leaseID string) (unitauthority.Lease, error)
	ValidateLease(leaseID, node string) (unitauthority.Lease, error)
	AuthorizeUnitWrite(unitID, node string, epoch uint64, leaseID string) error
	GetKeySet() (unitauthority.AuthorityKeySet, error)
	GetEvents(afterSequence uint64) ([]unitauthority.AuthorityEvent, error)
	GetAuthorityHead() (uint64, error)
	WatchOwnership(ctx context.Context, afterSequence uint64, poll time.Duration) (<-chan unitauthority.AuthorityEvent, error)
}

type regionKey struct {
	world string
	x, z  int
}

func cloneRegions(in []unitauthority.Region) []unitauthority.Region {
	if len(in) == 0 {
		return nil
	}
	out := make([]unitauthority.Region, len(in))
	copy(out, in)
	return out
}
