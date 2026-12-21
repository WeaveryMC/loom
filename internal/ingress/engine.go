package ingress

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
)

var (
	// ErrInvalidPlayerUUID is returned for a non-canonical player UUID.
	ErrInvalidPlayerUUID = errors.New("invalid player UUID")
	// ErrInvalidNodeID is returned for a malformed exclude_node/readiness node id.
	ErrInvalidNodeID = errors.New("invalid node id")
)

// PlayerDataReader is the read-only player/session projection used to discover
// the recorded Region, live session owner/epoch/state and latest player-data
// version. Implementations must not expose snapshot bytes.
type PlayerDataReader interface {
	QueryPlayerData(ctx context.Context, playerUUID string) (session.PlayerDataQuery, error)
}

// Engine evaluates one player's redirect readiness from placement, player-data,
// session and node-readiness projections. It never performs Takeover/Claim or
// any authority write.
type Engine struct {
	Placements PlacementSource
	PlayerData PlayerDataReader
	Readiness  ReadinessStore
	Now        func() time.Time
}

// NewEngine creates a route engine with a real-time clock.
func NewEngine(placements PlacementSource, playerData PlayerDataReader, readiness ReadinessStore) *Engine {
	return &Engine{Placements: placements, PlayerData: playerData, Readiness: readiness, Now: time.Now}
}

func (engine *Engine) now() time.Time {
	if engine.Now != nil {
		return engine.Now()
	}
	return time.Now()
}

func boolValue(value *bool) bool {
	return value != nil && *value
}

func allRegions(unit UnitFootprint) []RegionRef {
	ids := unit.MainRegions()
	refs := make([]RegionRef, 0, len(ids))
	for _, id := range ids {
		refs = append(refs, regionRef(id))
	}
	return refs
}

// Route returns the fail-closed redirect projection. A ready result is only a
// permission to attempt a proxy redirect; the target still performs the
// existing authority-authorized Takeover/Claim and can fail closed.
func (engine *Engine) Route(ctx context.Context, playerUUID, excludeNode string) (RouteResponse, error) {
	if !IsUUID(playerUUID) {
		return RouteResponse{}, ErrInvalidPlayerUUID
	}
	if excludeNode != "" && !IsNodeID(excludeNode) {
		return RouteResponse{}, ErrInvalidNodeID
	}
	now := engine.now()
	response := RouteResponse{
		SchemaVersion:    SchemaVersion,
		PlayerUUID:       playerUUID,
		ObservedAtMillis: now.UnixMilli(),
		Regions:          []RegionRef{},
		Reasons:          []string{},
		Candidates:       []Candidate{},
		SessionAction:    SessionActionNone,
		ExcludedNodeID:   excludeNode,
	}
	if engine.PlayerData == nil || engine.Placements == nil || engine.Readiness == nil {
		return RouteResponse{}, errors.New("route engine is missing a projection source")
	}
	query, err := engine.PlayerData.QueryPlayerData(ctx, playerUUID)
	if errors.Is(err, session.ErrNotFound) {
		response.Reasons = append(response.Reasons, "player_data_missing")
		return response, nil
	}
	if err != nil {
		return RouteResponse{}, fmt.Errorf("query player data: %w", err)
	}
	record := query.Record
	response.Session = SessionProjection{
		Present:      query.HasSession,
		OwnerNodeID:  query.Session.OwnerNodeID,
		SessionEpoch: query.Session.SessionEpoch,
		State:        string(query.Session.State),
	}
	if !query.HasSession {
		response.Session = SessionProjection{Present: false}
	}
	response.DataVersion = record.Version
	response.DataSize = record.SnapshotSize
	response.DataSourceNodeID = record.SourceNodeID
	if record.Version == 0 || record.SnapshotSize <= 0 || len(record.SnapshotChecksum) != 64 {
		response.Reasons = append(response.Reasons, "player_data_invalid")
		return response, nil
	}
	if record.RegionWorld == "" {
		response.Reasons = append(response.Reasons, "player_region_missing")
		return response, nil
	}
	playerRegion := region.ID{World: record.RegionWorld, X: record.RegionX, Z: record.RegionZ}
	if err := playerRegion.Validate(); err != nil {
		response.Reasons = append(response.Reasons, "player_region_invalid")
		return response, nil
	}
	response.Regions = []RegionRef{regionRef(playerRegion)}

	view, err := engine.Placements.View(ctx)
	if err != nil {
		return RouteResponse{}, fmt.Errorf("load placement view: %w", err)
	}
	placements, err := ValidatePlacementView(view, now)
	if err != nil {
		return RouteResponse{}, err
	}

	// Resolve the player's Region to exactly one main 3x3 unit footprint. Extra
	// footprints are never tick/WorldStore domains for target_ready.
	matches := make([]UnitFootprint, 0, 1)
	inExtra := false
	for _, unit := range view.Units {
		if unit.ContainsMain(playerRegion) {
			matches = append(matches, unit)
		} else if unit.ContainsExtra(playerRegion) {
			inExtra = true
		}
	}
	if len(matches) == 0 {
		if inExtra {
			response.Reasons = append(response.Reasons, "player_region_in_extra_footprint")
		}
		response.Reasons = append(response.Reasons, "main_footprint_missing")
		return response, nil
	}
	if len(matches) > 1 {
		response.Reasons = append(response.Reasons, "main_footprint_ambiguous")
		return response, nil
	}
	unit := matches[0]
	mainRegions := unit.MainRegions()
	center := unit.MainCenter()
	mainFootprint := &MainFootprint{
		Unit:            unit.Unit,
		World:           unit.World,
		CenterX:         unit.MainX,
		CenterZ:         unit.MainZ,
		Regions:         allRegions(unit),
		ExtraFootprints: append([]FootprintCenter(nil), unit.ExtraFootprints...),
	}
	response.MainFootprint = mainFootprint

	checks := RouteChecks{
		MainFootprintResolved: true,
		PlayerDataAvailable:   true,
	}
	candidate := Candidate{
		Checks:           checks,
		FootprintRegions: make([]FootprintRegionStatus, 0, len(mainRegions)),
		Reasons:          []string{},
		SessionAction:    SessionActionNone,
	}
	centerPlacement, centerExists := placements[center]
	if centerExists {
		response.PlacementGeneration = centerPlacement.Generation
		response.PlacementState = centerPlacement.State
		candidate.PlacementGeneration = centerPlacement.Generation
	}

	// Determine the common main-footprint owner. Every one of the nine Regions
	// must agree; otherwise there is no safe target.
	owner := ""
	for _, id := range mainRegions {
		if placement, exists := placements[id]; exists {
			owner = placement.OwnerNodeID
			break
		}
	}
	ownerConsistent := owner != "" && IsNodeID(owner)
	allPlacements := true
	allActive := true
	for _, id := range mainRegions {
		status := FootprintRegionStatus{Region: regionRef(id), Reasons: []string{}}
		placement, exists := placements[id]
		if !exists {
			allPlacements = false
			status.Reasons = append(status.Reasons, "placement_missing")
		} else {
			status.PlacementOwnerNodeID = placement.OwnerNodeID
			status.PlacementGeneration = placement.Generation
			status.PlacementState = placement.State
			if placement.OwnerNodeID != owner {
				ownerConsistent = false
				status.Reasons = append(status.Reasons, "region_owner_mismatch")
			}
			switch placement.State {
			case "active":
			case "planned":
				allActive = false
				status.Reasons = append(status.Reasons, "placement_planned")
			case "draining":
				allActive = false
				status.Reasons = append(status.Reasons, "placement_draining")
			default:
				allActive = false
				status.Reasons = append(status.Reasons, "placement_not_active")
			}
		}
		candidate.FootprintRegions = append(candidate.FootprintRegions, status)
	}
	if !ownerConsistent && owner != "" {
		// An invalid owner id is surfaced as an owner mismatch reason.
		candidate.Reasons = append(candidate.Reasons, "main_footprint_owner_mismatch")
	}
	checks.Placement = allPlacements && ownerConsistent
	checks.PlacementActive = allPlacements && allActive && ownerConsistent
	if !allPlacements {
		candidate.Reasons = append(candidate.Reasons, "main_footprint_placement_missing")
	}
	if !allActive {
		candidate.Reasons = append(candidate.Reasons, "main_footprint_not_active")
	}
	target := ""
	if ownerConsistent {
		target = owner
	}
	targetValid := target != ""
	checks.TargetIsPlacementOwner = targetValid
	candidate.NodeID = target
	candidate.PlacementOwner = targetValid
	if !targetValid && !ownerConsistent {
		candidate.Reasons = append(candidate.Reasons, "placement_owner_invalid")
	}
	if targetValid {
		response.CurrentOwnerNodeID = target
		checks.TargetNotExcluded = excludeNode == "" || target != excludeNode
		if !checks.TargetNotExcluded {
			candidate.Reasons = append(candidate.Reasons, "target_is_excluded_node")
		}
	}

	action := SessionActionNone
	switch {
	case !query.HasSession:
		action = SessionActionClaim
	case query.Session.State == session.Active:
		if targetValid && target == query.Session.OwnerNodeID {
			action = SessionActionLogin
		} else if targetValid {
			action = SessionActionTakeover
		}
	default:
		candidate.Reasons = append(candidate.Reasons, "session_state_"+strings.ToLower(string(query.Session.State)))
	}
	candidate.SessionAction = action
	response.SessionAction = action
	checks.SessionActionAllowed = action != SessionActionNone
	if action == SessionActionNone && query.HasSession && query.Session.State == session.Active {
		candidate.Reasons = append(candidate.Reasons, "session_action_unavailable")
	}

	if targetValid {
		report, observedAt, found := engine.Readiness.Snapshot(target, now)
		if !found {
			candidate.Reasons = append(candidate.Reasons, "readiness_missing")
		} else {
			age := now.Sub(observedAt)
			if age < 0 {
				age = 0
			}
			ageMillis := age.Milliseconds()
			candidate.ReadinessAgeMillis = &ageMillis
			candidate.ReadinessStaleMillis = report.StaleMillis
			fresh := report.StaleMillis > 0 && age <= time.Duration(report.StaleMillis)*time.Millisecond
			checks.ReadinessFresh = fresh
			if !fresh {
				candidate.Reasons = append(candidate.Reasons, "readiness_stale")
			}
			if err := ValidateReadinessReport(report); err != nil {
				candidate.Reasons = append(candidate.Reasons, "readiness_invalid")
				if !readinessRequiredFieldsPresent(report) {
					candidate.Reasons = append(candidate.Reasons, "readiness_incomplete")
				}
				if report.SchemaVersion != ReadinessSchemaVersion {
					candidate.Reasons = append(candidate.Reasons, "readiness_schema_mismatch")
				}
			} else {
				checks.ReadinessComplete = true
			}
			healthy := boolValue(report.Healthy)
			checks.NodeHealthy = healthy
			if !healthy {
				candidate.Reasons = append(candidate.Reasons, "target_not_healthy")
			}
			active := boolValue(report.Active)
			checks.NodeActive = active
			if !active {
				candidate.Reasons = append(candidate.Reasons, "target_not_active")
			}
			standbyEnabled := boolValue(report.StandbyEnabled)
			standbyActivated := boolValue(report.StandbyActivated)
			if !standbyEnabled {
				checks.StandbyReady = true
			} else {
				switch report.StandbyState {
				case StandbyStateWaiting:
					candidate.Reasons = append(candidate.Reasons, "standby_waiting")
				case StandbyStateActivated:
					if !standbyActivated {
						candidate.Reasons = append(candidate.Reasons, "standby_not_activated")
					} else {
						candidate.Reasons = append(candidate.Reasons, "standby_activated_not_ready")
					}
				case StandbyStateFailed:
					candidate.Reasons = append(candidate.Reasons, "standby_failed")
				case StandbyStateReady:
					checks.StandbyReady = standbyActivated
					if !standbyActivated {
						candidate.Reasons = append(candidate.Reasons, "standby_not_activated")
					}
				default:
					candidate.Reasons = append(candidate.Reasons, "standby_state_unknown")
				}
			}
			serverReady := boolValue(report.ServerReady)
			checks.ServerReady = serverReady
			if !serverReady {
				candidate.Reasons = append(candidate.Reasons, "server_not_ready")
			}
			admission := boolValue(report.GameplayAdmissionDone)
			checks.GameplayAdmissionDone = admission
			if !admission {
				candidate.Reasons = append(candidate.Reasons, "gameplay_not_admitted")
			}
			worldStoreOnline := boolValue(report.WorldStoreOnlineReady)
			checks.NodeWorldStoreOnlineReady = worldStoreOnline
			if !worldStoreOnline {
				candidate.Reasons = append(candidate.Reasons, "worldstore_online_not_ready")
			}
			nodeWorldData := boolValue(report.WorldDataReady)
			checks.NodeWorldDataReady = nodeWorldData
			if !nodeWorldData {
				candidate.Reasons = append(candidate.Reasons, "node_world_data_not_ready")
			}

			regionReadiness := make(map[region.ID]RegionReadiness, len(report.Regions))
			for _, entry := range report.Regions {
				regionReadiness[region.ID{World: entry.World, X: entry.X, Z: entry.Z}] = entry
			}
			allRegionReady := true
			allRegionGeneration := true
			allRegionLease := true
			allRegionWorldData := true
			allRegionWorldStore := true
			for index, id := range mainRegions {
				status := &candidate.FootprintRegions[index]
				placement, placementExists := placements[id]
				rr, found := regionReadiness[id]
				if !found {
					status.Reasons = append(status.Reasons, "region_readiness_missing")
					status.Ready = false
					allRegionReady = false
					allRegionGeneration = false
					allRegionLease = false
					allRegionWorldData = false
					allRegionWorldStore = false
					continue
				}
				status.ReportedGeneration = rr.PlacementGeneration
				status.LeaseEpoch = rr.LeaseEpoch
				status.RegionReady = rr.RegionReady
				status.WorldDataReady = rr.WorldDataReady
				status.WorldStoreReady = rr.WorldStoreReady
				if !rr.RegionReady {
					status.Reasons = append(status.Reasons, "region_not_ready")
					allRegionReady = false
				}
				generationMatches := placementExists && rr.PlacementGeneration == placement.Generation
				if placementExists && !generationMatches {
					status.Reasons = append(status.Reasons, "region_generation_mismatch")
				}
				if !generationMatches {
					allRegionGeneration = false
				}
				if rr.LeaseEpoch == 0 {
					status.Reasons = append(status.Reasons, "region_lease_epoch_missing")
					allRegionLease = false
				}
				if !rr.WorldDataReady {
					status.Reasons = append(status.Reasons, "region_world_data_not_ready")
					allRegionWorldData = false
				}
				if !rr.WorldStoreReady {
					status.Reasons = append(status.Reasons, "region_worldstore_not_ready")
					allRegionWorldStore = false
				}
				if placementExists && placement.OwnerNodeID != target {
					status.Reasons = append(status.Reasons, "region_owner_mismatch")
					allRegionReady = false
				}
				status.Ready = len(status.Reasons) == 0
				if !status.Ready {
					allRegionReady = false
				}
			}
			checks.RegionReady = allRegionReady
			checks.RegionGenerationMatches = allRegionGeneration
			checks.LeaseEpochPresent = allRegionLease
			checks.RegionWorldDataReady = allRegionWorldData
			checks.RegionWorldStoreReady = allRegionWorldStore
			for index := range candidate.FootprintRegions {
				candidate.Reasons = append(candidate.Reasons, candidate.FootprintRegions[index].Reasons...)
			}
			if !allRegionReady || !allRegionGeneration || !allRegionLease || !allRegionWorldData || !allRegionWorldStore {
				candidate.Reasons = append(candidate.Reasons, "main_footprint_not_ready")
			}
			if centerReady, ok := regionReadiness[center]; ok {
				candidate.ReportedGeneration = centerReady.PlacementGeneration
				candidate.LeaseEpoch = centerReady.LeaseEpoch
				response.LeaseEpoch = centerReady.LeaseEpoch
			}
		}
	}
	checks.PlayerDataAvailable = true
	checks.SessionActionAllowed = action != SessionActionNone
	candidate.Checks = checks
	candidate.TargetReady = checks.MainFootprintResolved && checks.Placement && checks.PlacementActive &&
		checks.TargetIsPlacementOwner && checks.TargetNotExcluded && checks.NodeHealthy && checks.NodeActive &&
		checks.StandbyReady && checks.ServerReady && checks.GameplayAdmissionDone &&
		checks.NodeWorldStoreOnlineReady && checks.NodeWorldDataReady && checks.RegionReady &&
		checks.RegionGenerationMatches && checks.LeaseEpochPresent && checks.RegionWorldDataReady &&
		checks.RegionWorldStoreReady && checks.ReadinessFresh && checks.ReadinessComplete &&
		checks.PlayerDataAvailable && checks.SessionActionAllowed
	if candidate.TargetReady {
		response.Ready = true
		response.TargetNodeID = target
		response.Reasons = []string{}
	} else {
		response.Reasons = dedupeReasons(candidate.Reasons)
		response.TargetNodeID = ""
	}
	response.Candidates = []Candidate{candidate}
	return response, nil
}

func dedupeReasons(reasons []string) []string {
	if len(reasons) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(reasons))
	result := make([]string, 0, len(reasons))
	for _, reason := range reasons {
		if _, exists := seen[reason]; exists {
			continue
		}
		seen[reason] = struct{}{}
		result = append(result, reason)
	}
	return result
}
