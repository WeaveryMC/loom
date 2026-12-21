package ingress

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
)

const testUUID = "0f108f32-520e-349c-81c4-3784941977eb"

var testRegion = region.ID{World: "minecraft:overworld", X: 100, Z: 100}

type fakePlacements map[region.ID]Placement

func (source fakePlacements) Placements(context.Context) (map[region.ID]Placement, error) {
	return source, nil
}

type fakePlayerData map[string]session.PlayerDataQuery

func (source fakePlayerData) QueryPlayerData(_ context.Context, playerUUID string) (session.PlayerDataQuery, error) {
	query, exists := source[playerUUID]
	if !exists {
		return session.PlayerDataQuery{}, session.ErrNotFound
	}
	return query, nil
}

func baseQuery() session.PlayerDataQuery {
	return session.PlayerDataQuery{
		Record: session.PlayerDataRecord{
			PlayerUUID:       testUUID,
			Version:          1,
			SourceNodeID:     "node-a",
			OwnerNodeID:      "node-a",
			SessionEpoch:     1,
			SnapshotChecksum: strings.Repeat("a", 64),
			SnapshotSize:     10,
			RegionWorld:      testRegion.World,
			RegionX:          testRegion.X,
			RegionZ:          testRegion.Z,
		},
		Session: session.Record{
			PlayerUUID:   testUUID,
			OwnerNodeID:  "node-a",
			State:        session.Active,
			SessionEpoch: 1,
		},
		HasSession: true,
	}
}

func basePlacements() fakePlacements {
	return fakePlacements{testRegion: {OwnerNodeID: "node-b", Generation: 2, State: "active"}}
}

func baseReport() ReadinessReport {
	return ReadinessReport{
		Active:                true,
		Standby:               false,
		Healthy:               true,
		Ready:                 true,
		ServerReady:           true,
		GameplayAdmissionDone: true,
		StaleMillis:           15000,
		Regions: []RegionReadiness{{
			World:               testRegion.World,
			X:                   testRegion.X,
			Z:                   testRegion.Z,
			PlacementGeneration: 2,
			LeaseEpoch:          2,
			RegionReady:         true,
			WorldDataReady:      true,
			WorldStoreReady:     true,
		}},
	}
}

func newTestEngine(now time.Time, query session.PlayerDataQuery, report *ReadinessReport) (*Engine, *MemoryReadiness) {
	readiness := NewMemoryReadiness()
	if report != nil {
		readiness.Report("node-b", *report, now)
	}
	engine := NewEngine(basePlacements(), fakePlayerData{testUUID: query}, readiness)
	engine.Now = func() time.Time { return now }
	return engine, readiness
}

func TestRouteReadyTakeover(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	engine, _ := newTestEngine(now, baseQuery(), &report)
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !response.Ready || response.TargetNodeID != "node-b" {
		t.Fatalf("expected ready node-b, got ready=%v target=%q reasons=%v", response.Ready, response.TargetNodeID, response.Reasons)
	}
	if response.SessionAction != SessionActionTakeover {
		t.Fatalf("expected takeover action, got %q", response.SessionAction)
	}
	if response.LeaseEpoch != 2 || response.PlacementGeneration != 2 || response.DataVersion != 1 {
		t.Fatalf("unexpected projections: %+v", response)
	}
	if len(response.Reasons) != 0 || len(response.Candidates) != 1 {
		t.Fatalf("unexpected reasons/candidates: %+v", response)
	}
	checks := response.Candidates[0].Checks
	if !checks.Placement || !checks.PlacementActive || !checks.NodeReady || !checks.GameplayAdmissionDone ||
		!checks.RegionReady || !checks.RegionGenerationMatches || !checks.LeaseEpochPresent ||
		!checks.WorldDataReady || !checks.WorldStoreReady || !checks.ReadinessFresh || !checks.SessionActionAllowed {
		t.Fatalf("expected all checks true, got %+v", checks)
	}
}

func TestRouteExcludedOwnerIsNotReady(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	engine, _ := newTestEngine(now, baseQuery(), &report)
	response, err := engine.Route(context.Background(), testUUID, "node-b")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if response.Ready || response.TargetNodeID != "" {
		t.Fatalf("excluded node must not be ready: %+v", response)
	}
	if !containsReason(response.Reasons, "target_is_excluded_node") {
		t.Fatalf("expected excluded reason, got %v", response.Reasons)
	}
}

func TestRoutePlacementStillOnFailedOwner(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	engine, _ := newTestEngine(now, baseQuery(), &report)
	engine.Placements = fakePlacements{testRegion: {OwnerNodeID: "node-a", Generation: 1, State: "active"}}
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if response.Ready {
		t.Fatalf("placement on failed owner must not be ready: %+v", response)
	}
	if !containsReason(response.Reasons, "target_is_excluded_node") {
		t.Fatalf("expected exclusion reason, got %v", response.Reasons)
	}
}

func TestRouteStaleReadiness(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	engine, readiness := newTestEngine(now, baseQuery(), &report)
	readiness.Report("node-b", report, now.Add(-20*time.Second))
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if response.Ready || !containsReason(response.Reasons, "readiness_stale") {
		t.Fatalf("expected stale readiness, got %+v", response)
	}
	if response.Candidates[0].ReadinessAgeMillis == nil || *response.Candidates[0].ReadinessAgeMillis != 20000 {
		t.Fatalf("unexpected readiness age: %+v", response.Candidates[0])
	}
}

func TestRouteFailClosedStandbyAndUnready(t *testing.T) {
	now := time.Unix(1700000000, 0)
	for name, mutate := range map[string]func(*ReadinessReport){
		"standby":          func(report *ReadinessReport) { report.Standby = true },
		"not-ready":        func(report *ReadinessReport) { report.Ready = false },
		"not-healthy":      func(report *ReadinessReport) { report.Healthy = false },
		"not-admitted":     func(report *ReadinessReport) { report.GameplayAdmissionDone = false },
		"not-active":       func(report *ReadinessReport) { report.Active = false },
		"server-not-ready": func(report *ReadinessReport) { report.ServerReady = false },
	} {
		t.Run(name, func(t *testing.T) {
			report := baseReport()
			mutate(&report)
			engine, _ := newTestEngine(now, baseQuery(), &report)
			response, err := engine.Route(context.Background(), testUUID, "node-a")
			if err != nil {
				t.Fatalf("Route: %v", err)
			}
			if response.Ready || response.TargetNodeID != "" {
				t.Fatalf("%s must not be ready: %+v", name, response)
			}
		})
	}
}

func TestRouteStaleGenerationAndMissingRegion(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	report.Regions[0].PlacementGeneration = 1
	engine, _ := newTestEngine(now, baseQuery(), &report)
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "region_stale_generation") {
		t.Fatalf("expected stale generation, got %+v", response)
	}
	report = baseReport()
	report.Regions = nil
	engine, _ = newTestEngine(now, baseQuery(), &report)
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "region_readiness_missing") {
		t.Fatalf("expected missing region readiness, got %+v", response)
	}
}

func TestRouteSessionActions(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	query := baseQuery()
	query.HasSession = false
	query.Session = session.Record{}
	engine, _ := newTestEngine(now, query, &report)
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if !response.Ready || response.SessionAction != SessionActionClaim {
		t.Fatalf("expected claim-ready, got %+v", response)
	}
	query = baseQuery()
	query.Session.State = session.Sealed
	engine, _ = newTestEngine(now, query, &report)
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || response.SessionAction != SessionActionNone || !containsReason(response.Reasons, "session_state_sealed") {
		t.Fatalf("sealed session must fail closed, got %+v", response)
	}
	query = baseQuery()
	query.Session.OwnerNodeID = "node-b"
	engine, _ = newTestEngine(now, query, &report)
	response, _ = engine.Route(context.Background(), testUUID, "")
	if !response.Ready || response.SessionAction != SessionActionLogin {
		t.Fatalf("expected login-ready for current owner, got %+v", response)
	}
}

func TestRouteMissingPlayerDataAndMissingReadiness(t *testing.T) {
	now := time.Unix(1700000000, 0)
	engine := NewEngine(basePlacements(), fakePlayerData{}, NewMemoryReadiness())
	engine.Now = func() time.Time { return now }
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route missing data: %v", err)
	}
	if response.Ready || !containsReason(response.Reasons, "player_data_missing") {
		t.Fatalf("expected player_data_missing, got %+v", response)
	}
	report := baseReport()
	engine, _ = newTestEngine(now, baseQuery(), nil)
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "readiness_missing") {
		t.Fatalf("expected readiness_missing, got %+v", response)
	}
	_ = report
}

func TestRouteMissingRegionAndInvalidInput(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	query := baseQuery()
	query.Record.RegionWorld = ""
	query.Record.RegionX = 0
	query.Record.RegionZ = 0
	engine, _ := newTestEngine(now, query, &report)
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "player_region_missing") {
		t.Fatalf("expected player_region_missing, got %+v", response)
	}
	if _, err := engine.Route(context.Background(), "not-a-uuid", "node-a"); !errors.Is(err, ErrInvalidPlayerUUID) {
		t.Fatalf("expected invalid UUID error, got %v", err)
	}
	if _, err := engine.Route(context.Background(), testUUID, "bad node"); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("expected invalid node error, got %v", err)
	}
}

func TestRoutePlacementMissing(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReport()
	engine, _ := newTestEngine(now, baseQuery(), &report)
	engine.Placements = fakePlacements{}
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "placement_missing") {
		t.Fatalf("expected placement_missing, got %+v", response)
	}
}

func TestMemoryReadinessWaitAndNormalize(t *testing.T) {
	store := NewMemoryReadiness()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	woke := make(chan bool, 1)
	go func() { woke <- store.Wait(ctx, 500*time.Millisecond) }()
	time.Sleep(20 * time.Millisecond)
	store.Report("node-b", baseReport(), time.Now())
	if !<-woke {
		t.Fatal("expected readiness wait to wake")
	}
	report := baseReport()
	if err := NormalizeReadinessReport("node-b", &report); err != nil {
		t.Fatalf("normalize valid report: %v", err)
	}
	if report.StaleMillis != 15000 {
		t.Fatalf("unexpected stale default: %d", report.StaleMillis)
	}
	bad := ReadinessReport{StaleMillis: 10}
	if err := NormalizeReadinessReport("node-b", &bad); err == nil {
		t.Fatal("expected stale range error")
	}
	duplicate := baseReport()
	duplicate.Regions = append(duplicate.Regions, duplicate.Regions[0])
	if err := NormalizeReadinessReport("node-b", &duplicate); err == nil {
		t.Fatal("expected duplicate region error")
	}
}

func containsReason(reasons []string, reason string) bool {
	for _, candidate := range reasons {
		if candidate == reason {
			return true
		}
	}
	return false
}
