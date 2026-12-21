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

	placements, err := engine.Placements.Placements(ctx)
	if err != nil {
		return RouteResponse{}, fmt.Errorf("load placements: %w", err)
	}
	placement, exists := placements[playerRegion]
	if !exists {
		response.Reasons = append(response.Reasons, "placement_missing")
		return response, nil
	}
	response.CurrentOwnerNodeID = placement.OwnerNodeID
	response.PlacementGeneration = placement.Generation
	response.PlacementState = placement.State

	target := placement.OwnerNodeID
	targetValid := IsNodeID(target)
	placementActive := placement.State == "active" || placement.State == "planned"
	checks := RouteChecks{
		Placement:              true,
		PlacementActive:        placementActive,
		TargetIsPlacementOwner: targetValid,
		TargetNotExcluded:      targetValid && (excludeNode == "" || target != excludeNode),
		PlayerDataAvailable:    true,
	}
	candidate := Candidate{
		NodeID:              target,
		PlacementOwner:      targetValid,
		PlacementGeneration: placement.Generation,
		Checks:              checks,
		Reasons:             []string{},
		SessionAction:       SessionActionNone,
	}
	if !targetValid {
		candidate.Reasons = append(candidate.Reasons, "placement_owner_invalid")
	}
	if !placementActive {
		candidate.Reasons = append(candidate.Reasons, "placement_not_active")
	}
	if targetValid && excludeNode != "" && target == excludeNode {
		candidate.Reasons = append(candidate.Reasons, "target_is_excluded_node")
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
			fresh := age <= time.Duration(report.StaleMillis)*time.Millisecond
			checks.ReadinessFresh = fresh
			if !fresh {
				candidate.Reasons = append(candidate.Reasons, "readiness_stale")
			}
			checks.NodeHealthy = report.Healthy
			checks.NodeActive = report.Active
			checks.NodeNotStandby = !report.Standby
			checks.NodeReady = report.Ready
			checks.ServerReady = report.ServerReady
			checks.GameplayAdmissionDone = report.GameplayAdmissionDone
			if !report.Healthy {
				candidate.Reasons = append(candidate.Reasons, "target_not_healthy")
			}
			if !report.Active {
				candidate.Reasons = append(candidate.Reasons, "target_not_active")
			}
			if report.Standby {
				candidate.Reasons = append(candidate.Reasons, "target_is_standby")
			}
			if !report.Ready {
				candidate.Reasons = append(candidate.Reasons, "target_not_ready")
			}
			if !report.ServerReady {
				candidate.Reasons = append(candidate.Reasons, "server_not_ready")
			}
			if !report.GameplayAdmissionDone {
				candidate.Reasons = append(candidate.Reasons, "gameplay_not_admitted")
			}
			var regionReport *RegionReadiness
			for index := range report.Regions {
				entry := &report.Regions[index]
				if entry.World == playerRegion.World && entry.X == playerRegion.X && entry.Z == playerRegion.Z {
					regionReport = entry
					break
				}
			}
			if regionReport == nil {
				candidate.Reasons = append(candidate.Reasons, "region_readiness_missing")
			} else {
				candidate.ReportedGeneration = regionReport.PlacementGeneration
				candidate.LeaseEpoch = regionReport.LeaseEpoch
				response.LeaseEpoch = regionReport.LeaseEpoch
				checks.RegionReady = regionReport.RegionReady
				checks.RegionGenerationMatches = regionReport.PlacementGeneration >= placement.Generation
				checks.LeaseEpochPresent = regionReport.LeaseEpoch > 0
				checks.WorldDataReady = regionReport.WorldDataReady
				checks.WorldStoreReady = regionReport.WorldStoreReady
				if !regionReport.RegionReady {
					candidate.Reasons = append(candidate.Reasons, "region_not_ready")
				}
				if !checks.RegionGenerationMatches {
					candidate.Reasons = append(candidate.Reasons, "region_stale_generation")
				}
				if !checks.LeaseEpochPresent {
					candidate.Reasons = append(candidate.Reasons, "region_lease_epoch_missing")
				}
				if !regionReport.WorldDataReady {
					candidate.Reasons = append(candidate.Reasons, "world_data_not_ready")
				}
				if !regionReport.WorldStoreReady {
					candidate.Reasons = append(candidate.Reasons, "worldstore_not_ready")
				}
			}
		}
	}
	checks.PlayerDataAvailable = true
	checks.SessionActionAllowed = action != SessionActionNone
	candidate.Checks = checks
	candidate.TargetReady = checks.Placement && checks.PlacementActive && checks.TargetIsPlacementOwner &&
		checks.TargetNotExcluded && checks.NodeHealthy && checks.NodeActive && checks.NodeNotStandby &&
		checks.NodeReady && checks.ServerReady && checks.GameplayAdmissionDone && checks.RegionReady &&
		checks.RegionGenerationMatches && checks.LeaseEpochPresent && checks.WorldDataReady &&
		checks.WorldStoreReady && checks.PlayerDataAvailable && checks.SessionActionAllowed && checks.ReadinessFresh
	if candidate.TargetReady {
		response.Ready = true
		response.TargetNodeID = target
		response.Reasons = []string{}
	} else {
		response.Reasons = dedupeReasons(candidate.Reasons)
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
