// Package ingress provides a read-only route/readiness projection for the
// Velocity keeper. It never authorizes player-session Takeover/Claim or world
// writes; those remain enforced by the authority and player-session services.
package ingress

import (
	"context"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

const (
	SchemaVersion         = 1
	DefaultStaleMillis    = int64(15000)
	MinStaleMillis        = int64(1000)
	MaxStaleMillis        = int64(3600000)
	DefaultMaxWaitMillis  = int64(5000)
	MaxRouteRequestMillis = int64(5000)
)

// RegionRef is a JSON representation of one Minecraft Region.
type RegionRef struct {
	World string `json:"world"`
	X     int    `json:"x"`
	Z     int    `json:"z"`
}

func regionRef(id region.ID) RegionRef {
	return RegionRef{World: id.World, X: id.X, Z: id.Z}
}

func (ref RegionRef) id() region.ID { return region.ID{World: ref.World, X: ref.X, Z: ref.Z} }

// Placement is the read-only coordinator placement projection for one Region.
// It is not an authority lease.
type Placement struct {
	OwnerNodeID string
	Generation  uint64
	State       string
}

// PlacementSource returns the desired owner of every placed Region.
type PlacementSource interface {
	Placements(ctx context.Context) (map[region.ID]Placement, error)
}

// SessionProjection exposes the live player-session owner/epoch/state without
// snapshot bytes. DataVersion is the latest replicated player-data version.
type SessionProjection struct {
	Present      bool   `json:"present"`
	OwnerNodeID  string `json:"owner_node_id,omitempty"`
	SessionEpoch uint64 `json:"session_epoch,omitempty"`
	State        string `json:"state,omitempty"`
}

// Session actions describe the existing authority operation a target would
// need after redirect; the route service itself never performs it.
const (
	SessionActionNone     = "none"
	SessionActionLogin    = "login"
	SessionActionTakeover = "takeover"
	SessionActionClaim    = "claim"
)

// RouteChecks are the fail-closed readiness projection inputs. A false value
// means the target must not receive a redirect.
type RouteChecks struct {
	Placement               bool `json:"placement"`
	PlacementActive         bool `json:"placement_active"`
	TargetIsPlacementOwner  bool `json:"target_is_placement_owner"`
	TargetNotExcluded       bool `json:"target_not_excluded"`
	NodeHealthy             bool `json:"node_healthy"`
	NodeActive              bool `json:"node_active"`
	NodeNotStandby          bool `json:"node_not_standby"`
	NodeReady               bool `json:"node_ready"`
	ServerReady             bool `json:"server_ready"`
	GameplayAdmissionDone   bool `json:"gameplay_admission_done"`
	RegionReady             bool `json:"region_ready"`
	RegionGenerationMatches bool `json:"region_generation_matches"`
	LeaseEpochPresent       bool `json:"lease_epoch_present"`
	WorldDataReady          bool `json:"world_data_ready"`
	WorldStoreReady         bool `json:"worldstore_ready"`
	ReadinessFresh          bool `json:"readiness_fresh"`
	PlayerDataAvailable     bool `json:"player_data_available"`
	SessionActionAllowed    bool `json:"session_action_allowed"`
}

// Candidate is the placement owner node evaluated for redirect.
type Candidate struct {
	NodeID               string      `json:"node_id"`
	PlacementOwner       bool        `json:"placement_owner"`
	TargetReady          bool        `json:"target_ready"`
	PlacementGeneration  uint64      `json:"placement_generation,omitempty"`
	ReportedGeneration   uint64      `json:"reported_placement_generation,omitempty"`
	LeaseEpoch           uint64      `json:"lease_epoch,omitempty"`
	ReadinessAgeMillis   *int64      `json:"readiness_age_ms,omitempty"`
	ReadinessStaleMillis int64       `json:"readiness_stale_ms,omitempty"`
	SessionAction        string      `json:"session_action,omitempty"`
	Checks               RouteChecks `json:"checks"`
	Reasons              []string    `json:"reasons"`
}

// RouteResponse is the GET /v1/routes/{player_uuid} projection. Ready is only
// a permission to attempt a proxy redirect; Takeover/Claim and fencing remain
// authority operations and can still fail closed after the redirect.
type RouteResponse struct {
	SchemaVersion       int               `json:"schema_version"`
	PlayerUUID          string            `json:"player_uuid"`
	ObservedAtMillis    int64             `json:"observed_at_ms"`
	Regions             []RegionRef       `json:"regions"`
	CurrentOwnerNodeID  string            `json:"current_owner_node_id,omitempty"`
	PlacementGeneration uint64            `json:"placement_generation,omitempty"`
	PlacementState      string            `json:"placement_state,omitempty"`
	LeaseEpoch          uint64            `json:"lease_epoch,omitempty"`
	DataVersion         uint64            `json:"data_version,omitempty"`
	DataSize            int64             `json:"data_size,omitempty"`
	DataSourceNodeID    string            `json:"data_source_node_id,omitempty"`
	Session             SessionProjection `json:"session"`
	SessionAction       string            `json:"session_action"`
	ExcludedNodeID      string            `json:"excluded_node_id,omitempty"`
	TargetNodeID        string            `json:"target_node_id,omitempty"`
	Ready               bool              `json:"ready"`
	Reasons             []string          `json:"reasons"`
	Candidates          []Candidate       `json:"candidates"`
}

// RegionReadiness is node-reported readiness for one Region. It is a
// projection, not a lease: lease_epoch is verified later by Takeover/Claim.
type RegionReadiness struct {
	World               string `json:"world"`
	X                   int    `json:"x"`
	Z                   int    `json:"z"`
	PlacementGeneration uint64 `json:"placement_generation"`
	LeaseEpoch          uint64 `json:"lease_epoch"`
	RegionReady         bool   `json:"region_ready"`
	WorldDataReady      bool   `json:"world_data_ready"`
	WorldStoreReady     bool   `json:"worldstore_ready"`
}

// ReadinessReport is reported by the node/agent after the JVM is READY and
// GameplayAdmission has completed (and only for its current placement). A
// standby that has not been ACTIVATED must report standby=true, ready=false.
type ReadinessReport struct {
	Active                bool              `json:"active"`
	Standby               bool              `json:"standby"`
	Healthy               bool              `json:"healthy"`
	Ready                 bool              `json:"ready"`
	ServerReady           bool              `json:"server_ready"`
	GameplayAdmissionDone bool              `json:"gameplay_admission_done"`
	StaleMillis           int64             `json:"stale_ms,omitempty"`
	Regions               []RegionReadiness `json:"regions"`
}

// ReadinessAck is returned after a readiness report is accepted.
type ReadinessAck struct {
	NodeID           string `json:"node_id"`
	ObservedAtMillis int64  `json:"observed_at_ms"`
	StaleMillis      int64  `json:"stale_ms"`
}

// ReadinessStore is the in-memory readiness projection used by the HTTP
// handler and engine. The prototype receives reports over an authenticated
// control channel; production will derive them from agent/supervisor events.
type ReadinessStore interface {
	Report(nodeID string, report ReadinessReport, observedAt time.Time)
	Snapshot(nodeID string, now time.Time) (ReadinessReport, time.Time, bool)
	Wait(ctx context.Context, timeout time.Duration) bool
}
