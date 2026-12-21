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
	// SchemaVersion is the GET /v1/routes and readiness schema version. Version 2
	// adds main-3x3 footprint checks, explicit standby fields and per-node
	// readiness identities.
	SchemaVersion = 2
	// PlacementViewSchemaVersion is the read-only placement projection schema.
	PlacementViewSchemaVersion = 1
	// ReadinessSchemaVersion is the readiness report schema version.
	ReadinessSchemaVersion = 2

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

// FootprintCenter identifies a 3x3 footprint center in a unit's world.
type FootprintCenter struct {
	X int `json:"x"`
	Z int `json:"z"`
}

// UnitFootprint is one placement unit in one world. MainX/MainZ is the tick and
// WorldStore footprint; ExtraFootprints are additional 3x3 footprints that move
// with the unit (for example the WorldData anchor) and are NOT tick/WorldStore
// domains for the purposes of target_ready.
type UnitFootprint struct {
	Unit            string            `json:"unit,omitempty"`
	World           string            `json:"world"`
	MainX           int               `json:"main_x"`
	MainZ           int               `json:"main_z"`
	ExtraFootprints []FootprintCenter `json:"extra_footprints,omitempty"`
}

func (unit UnitFootprint) validate() error {
	if err := (region.ID{World: unit.World, X: unit.MainX, Z: unit.MainZ}).Validate(); err != nil {
		return err
	}
	for _, extra := range unit.ExtraFootprints {
		if err := (region.ID{World: unit.World, X: extra.X, Z: extra.Z}).Validate(); err != nil {
			return err
		}
	}
	return nil
}

// MainRegions returns the nine Regions of the unit's main 3x3 footprint.
func (unit UnitFootprint) MainRegions() []region.ID {
	regions := make([]region.ID, 0, 9)
	for dx := -1; dx <= 1; dx++ {
		for dz := -1; dz <= 1; dz++ {
			regions = append(regions, region.ID{World: unit.World, X: unit.MainX + dx, Z: unit.MainZ + dz})
		}
	}
	return regions
}

// MainCenter returns the center Region of the main 3x3 footprint.
func (unit UnitFootprint) MainCenter() region.ID {
	return region.ID{World: unit.World, X: unit.MainX, Z: unit.MainZ}
}

// ContainsMain reports whether id belongs to the unit's main 3x3 footprint.
func (unit UnitFootprint) ContainsMain(id region.ID) bool {
	return id.World == unit.World && absInt(id.X-unit.MainX) <= 1 && absInt(id.Z-unit.MainZ) <= 1
}

// ContainsExtra reports whether id belongs to one of the unit's extra 3x3
// footprints. Extra footprints are never eligible for player target readiness.
func (unit UnitFootprint) ContainsExtra(id region.ID) bool {
	if id.World != unit.World {
		return false
	}
	for _, extra := range unit.ExtraFootprints {
		if absInt(id.X-extra.X) <= 1 && absInt(id.Z-extra.Z) <= 1 {
			return true
		}
	}
	return false
}

func absInt(value int) int {
	if value < 0 {
		return -value
	}
	return value
}

// Placement is the read-only coordinator placement projection for one Region.
// It is not an authority lease.
type Placement struct {
	OwnerNodeID string
	Generation  uint64
	State       string
}

// PlacementRecord is the JSON form of a placement in the read-only projection.
type PlacementRecord struct {
	World       string `json:"world"`
	X           int    `json:"x"`
	Z           int    `json:"z"`
	OwnerNodeID string `json:"owner_node_id"`
	Generation  uint64 `json:"generation"`
	State       string `json:"state"`
}

// PlacementView is a read-only coordinator placement projection. Revision is an
// opaque change identifier (for example a content hash); ObservedAtMillis and
// StaleMillis bound its freshness. Units identify each unit's main 3x3
// footprint and extra footprints; extra footprints are not tick/WorldStore
// domains for target_ready.
type PlacementView struct {
	SchemaVersion    int               `json:"schema_version"`
	Revision         string            `json:"revision"`
	ObservedAtMillis int64             `json:"observed_at_ms"`
	StaleMillis      int64             `json:"stale_ms"`
	Units            []UnitFootprint   `json:"units"`
	Placements       []PlacementRecord `json:"placements"`
}

// PlacementSource returns the current read-only placement view.
type PlacementSource interface {
	View(ctx context.Context) (PlacementView, error)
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
// means the target must not receive a redirect. Region* and Node* fields are
// aggregate values over the main 3x3 footprint and the target report.
type RouteChecks struct {
	MainFootprintResolved     bool `json:"main_footprint_resolved"`
	Placement                 bool `json:"placement"`
	PlacementActive           bool `json:"placement_active"`
	TargetIsPlacementOwner    bool `json:"target_is_placement_owner"`
	TargetNotExcluded         bool `json:"target_not_excluded"`
	NodeHealthy               bool `json:"node_healthy"`
	NodeActive                bool `json:"node_active"`
	StandbyReady              bool `json:"standby_ready"`
	ServerReady               bool `json:"server_ready"`
	GameplayAdmissionDone     bool `json:"gameplay_admission_done"`
	NodeWorldStoreOnlineReady bool `json:"node_worldstore_online_ready"`
	NodeWorldDataReady        bool `json:"node_world_data_ready"`
	RegionReady               bool `json:"region_ready"`
	RegionGenerationMatches   bool `json:"region_generation_matches"`
	LeaseEpochPresent         bool `json:"lease_epoch_present"`
	RegionWorldDataReady      bool `json:"region_world_data_ready"`
	RegionWorldStoreReady     bool `json:"region_worldstore_ready"`
	ReadinessFresh            bool `json:"readiness_fresh"`
	ReadinessComplete         bool `json:"readiness_complete"`
	PlayerDataAvailable       bool `json:"player_data_available"`
	SessionActionAllowed      bool `json:"session_action_allowed"`
}

// MainFootprint describes the resolved main 3x3 footprint of the player's unit.
type MainFootprint struct {
	Unit            string            `json:"unit,omitempty"`
	World           string            `json:"world"`
	CenterX         int               `json:"center_x"`
	CenterZ         int               `json:"center_z"`
	Regions         []RegionRef       `json:"regions"`
	ExtraFootprints []FootprintCenter `json:"extra_footprints,omitempty"`
}

// FootprintRegionStatus is the per-Region projection of the main 3x3
// footprint. Every one of the nine entries must be ready and generation-exact.
type FootprintRegionStatus struct {
	Region               RegionRef `json:"region"`
	PlacementOwnerNodeID string    `json:"placement_owner_node_id,omitempty"`
	PlacementGeneration  uint64    `json:"placement_generation,omitempty"`
	PlacementState       string    `json:"placement_state,omitempty"`
	ReportedGeneration   uint64    `json:"reported_placement_generation,omitempty"`
	LeaseEpoch           uint64    `json:"lease_epoch,omitempty"`
	RegionReady          bool      `json:"region_ready"`
	WorldDataReady       bool      `json:"world_data_ready"`
	WorldStoreReady      bool      `json:"worldstore_ready"`
	Ready                bool      `json:"ready"`
	Reasons              []string  `json:"reasons"`
}

// Candidate is the placement owner node evaluated for redirect.
type Candidate struct {
	NodeID               string                  `json:"node_id"`
	PlacementOwner       bool                    `json:"placement_owner"`
	TargetReady          bool                    `json:"target_ready"`
	PlacementGeneration  uint64                  `json:"placement_generation,omitempty"`
	ReportedGeneration   uint64                  `json:"reported_placement_generation,omitempty"`
	LeaseEpoch           uint64                  `json:"lease_epoch,omitempty"`
	ReadinessAgeMillis   *int64                  `json:"readiness_age_ms,omitempty"`
	ReadinessStaleMillis int64                   `json:"readiness_stale_ms,omitempty"`
	SessionAction        string                  `json:"session_action,omitempty"`
	Checks               RouteChecks             `json:"checks"`
	FootprintRegions     []FootprintRegionStatus `json:"footprint_regions"`
	Reasons              []string                `json:"reasons"`
}

// RouteResponse is the GET /v1/routes/{player_uuid} projection. Ready is only
// a permission to attempt a proxy redirect; Takeover/Claim and fencing remain
// authority operations and can still fail closed after the redirect.
type RouteResponse struct {
	SchemaVersion       int               `json:"schema_version"`
	PlayerUUID          string            `json:"player_uuid"`
	ObservedAtMillis    int64             `json:"observed_at_ms"`
	Regions             []RegionRef       `json:"regions"`
	MainFootprint       *MainFootprint    `json:"main_footprint,omitempty"`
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

// RegionReadiness is node-reported readiness for one Region of the main 3x3
// footprint. It is a projection, not a lease: lease_epoch is verified later by
// Takeover/Claim.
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

// ReadinessReport is reported by a node/agent. Presence is explicit: missing
// required fields are invalid and fail closed. Standby semantics:
//   - standby_enabled=false: an active non-standby node; standby_activated must
//     be absent/false and standby_state empty or none.
//   - standby_enabled=true: standby_state must be one of waiting, activated,
//     ready or failed; standby_activated must be present. target_ready requires
//     standby_state=ready AND standby_activated=true AND active=true.
//
// Reports must include the nine Regions of the node's main 3x3 footprint.
type ReadinessReport struct {
	SchemaVersion         int               `json:"schema_version"`
	Active                *bool             `json:"active"`
	StandbyEnabled        *bool             `json:"standby_enabled"`
	StandbyState          string            `json:"standby_state,omitempty"`
	StandbyActivated      *bool             `json:"standby_activated,omitempty"`
	Healthy               *bool             `json:"healthy"`
	ServerReady           *bool             `json:"server_ready"`
	GameplayAdmissionDone *bool             `json:"gameplay_admission_done"`
	WorldStoreOnlineReady *bool             `json:"worldstore_online_ready"`
	WorldDataReady        *bool             `json:"world_data_ready"`
	StaleMillis           int64             `json:"stale_ms"`
	Sequence              uint64            `json:"sequence,omitempty"`
	Regions               []RegionReadiness `json:"regions"`
}

// Standby states accepted in schema version 2.
const (
	StandbyStateWaiting   = "waiting"
	StandbyStateActivated = "activated"
	StandbyStateReady     = "ready"
	StandbyStateFailed    = "failed"
)

// ReadinessAck is returned after a readiness report is accepted.
type ReadinessAck struct {
	SchemaVersion    int    `json:"schema_version"`
	NodeID           string `json:"node_id"`
	ObservedAtMillis int64  `json:"observed_at_ms"`
	StaleMillis      int64  `json:"stale_ms"`
	Sequence         uint64 `json:"sequence,omitempty"`
}

// ReadinessStore is the in-memory readiness projection used by the HTTP
// handler and engine. The prototype receives reports over an authenticated
// per-node control channel; production will derive them from agent events.
type ReadinessStore interface {
	Report(nodeID string, report ReadinessReport, observedAt time.Time)
	Invalidate(nodeID string)
	Snapshot(nodeID string, now time.Time) (ReadinessReport, time.Time, bool)
	Wait(ctx context.Context, timeout time.Duration) bool
}
