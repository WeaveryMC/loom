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

type fakePlacementSource struct {
	view PlacementView
	err  error
}

func (source fakePlacementSource) View(context.Context) (PlacementView, error) {
	if source.err != nil {
		return PlacementView{}, source.err
	}
	return source.view, nil
}

type fakePlayerData map[string]session.PlayerDataQuery

func (source fakePlayerData) QueryPlayerData(_ context.Context, playerUUID string) (session.PlayerDataQuery, error) {
	query, exists := source[playerUUID]
	if !exists {
		return session.PlayerDataQuery{}, session.ErrNotFound
	}
	return query, nil
}

func boolPointer(value bool) *bool {
	return &value
}

func baseUnit() UnitFootprint {
	return UnitFootprint{Unit: "main-region", World: testRegion.World, MainX: testRegion.X, MainZ: testRegion.Z,
		ExtraFootprints: []FootprintCenter{{X: 0, Z: 0}}}
}

func basePlacementRecords(owner string, generation uint64, state string) []PlacementRecord {
	records := make([]PlacementRecord, 0, 9)
	for dx := -1; dx <= 1; dx++ {
		for dz := -1; dz <= 1; dz++ {
			records = append(records, PlacementRecord{World: testRegion.World, X: testRegion.X + dx, Z: testRegion.Z + dz,
				OwnerNodeID: owner, Generation: generation, State: state})
		}
	}
	return records
}

func baseView(now time.Time) PlacementView {
	return PlacementView{SchemaVersion: PlacementViewSchemaVersion, Revision: "rev-1",
		ObservedAtMillis: now.UnixMilli(), StaleMillis: 15000,
		Units: []UnitFootprint{baseUnit()}, Placements: basePlacementRecords("node-b", 2, "active")}
}

func baseQueryAt(playerRegion region.ID) session.PlayerDataQuery {
	return session.PlayerDataQuery{
		Record: session.PlayerDataRecord{
			PlayerUUID: testUUID, Version: 1, SourceNodeID: "node-a", OwnerNodeID: "node-a", SessionEpoch: 1,
			SnapshotChecksum: strings.Repeat("a", 64), SnapshotSize: 10,
			RegionWorld: playerRegion.World, RegionX: playerRegion.X, RegionZ: playerRegion.Z,
		},
		Session:    session.Record{PlayerUUID: testUUID, OwnerNodeID: "node-a", State: session.Active, SessionEpoch: 1},
		HasSession: true,
	}
}

func baseQuery() session.PlayerDataQuery { return baseQueryAt(testRegion) }

func baseReadinessReport() ReadinessReport {
	regions := make([]RegionReadiness, 0, 9)
	for dx := -1; dx <= 1; dx++ {
		for dz := -1; dz <= 1; dz++ {
			regions = append(regions, RegionReadiness{World: testRegion.World, X: testRegion.X + dx, Z: testRegion.Z + dz,
				PlacementGeneration: 2, LeaseEpoch: 2, RegionReady: true, WorldDataReady: true, WorldStoreReady: true})
		}
	}
	return ReadinessReport{
		SchemaVersion: ReadinessSchemaVersion, Active: boolPointer(true), StandbyEnabled: boolPointer(false),
		Healthy: boolPointer(true), ServerReady: boolPointer(true), GameplayAdmissionDone: boolPointer(true),
		WorldStoreOnlineReady: boolPointer(true), WorldDataReady: boolPointer(true), StaleMillis: 15000,
		Regions: regions,
	}
}

func newTestEngine(now time.Time, query session.PlayerDataQuery, report *ReadinessReport, view PlacementView) (*Engine, *MemoryReadiness) {
	readiness := NewMemoryReadiness()
	if report != nil {
		readiness.Report("node-b", *report, now)
	}
	engine := NewEngine(fakePlacementSource{view: view}, fakePlayerData{testUUID: query}, readiness)
	engine.Now = func() time.Time { return now }
	return engine, readiness
}

func TestRouteReadyTakeoverWithFullMainFootprint(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	engine, _ := newTestEngine(now, baseQuery(), &report, baseView(now))
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !response.Ready || response.TargetNodeID != "node-b" {
		t.Fatalf("expected ready node-b: %+v", response)
	}
	if response.SchemaVersion != 2 || response.SessionAction != SessionActionTakeover {
		t.Fatalf("unexpected schema/session action: %+v", response)
	}
	if response.MainFootprint == nil || len(response.MainFootprint.Regions) != 9 ||
		response.MainFootprint.CenterX != 100 || response.MainFootprint.CenterZ != 100 {
		t.Fatalf("unexpected main footprint: %+v", response.MainFootprint)
	}
	if len(response.Candidates) != 1 || len(response.Candidates[0].FootprintRegions) != 9 {
		t.Fatalf("expected one candidate with nine footprint regions: %+v", response.Candidates)
	}
	for _, status := range response.Candidates[0].FootprintRegions {
		if !status.Ready || len(status.Reasons) != 0 {
			t.Fatalf("footprint region not ready: %+v", status)
		}
	}
	checks := response.Candidates[0].Checks
	if !checks.MainFootprintResolved || !checks.Placement || !checks.PlacementActive ||
		!checks.TargetIsPlacementOwner || !checks.TargetNotExcluded || !checks.NodeHealthy ||
		!checks.NodeActive || !checks.StandbyReady || !checks.ServerReady || !checks.GameplayAdmissionDone ||
		!checks.NodeWorldStoreOnlineReady || !checks.NodeWorldDataReady || !checks.RegionReady ||
		!checks.RegionGenerationMatches || !checks.LeaseEpochPresent || !checks.RegionWorldDataReady ||
		!checks.RegionWorldStoreReady || !checks.ReadinessFresh || !checks.ReadinessComplete ||
		!checks.PlayerDataAvailable || !checks.SessionActionAllowed {
		t.Fatalf("expected all checks true: %+v", checks)
	}
}

func TestRouteFailsWhenAnyMainFootprintRegionIsMissingOrNotReady(t *testing.T) {
	now := time.Unix(1700000000, 0)
	baseReport := baseReadinessReport()
	tests := []struct {
		name       string
		mutate     func(*ReadinessReport)
		wantReason string
	}{
		{"missing-region", func(report *ReadinessReport) { report.Regions = report.Regions[:8] }, "region_readiness_missing"},
		{"region-not-ready", func(report *ReadinessReport) { report.Regions[4].RegionReady = false }, "region_not_ready"},
		{"region-world-data", func(report *ReadinessReport) { report.Regions[4].WorldDataReady = false }, "region_world_data_not_ready"},
		{"region-worldstore", func(report *ReadinessReport) { report.Regions[4].WorldStoreReady = false }, "region_worldstore_not_ready"},
		{"region-generation", func(report *ReadinessReport) { report.Regions[4].PlacementGeneration = 3 }, "region_generation_mismatch"},
		{"region-generation-old", func(report *ReadinessReport) { report.Regions[4].PlacementGeneration = 1 }, "region_generation_mismatch"},
		{"region-lease", func(report *ReadinessReport) { report.Regions[4].LeaseEpoch = 0 }, "region_lease_epoch_missing"},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			report := baseReport
			report.Regions = append([]RegionReadiness(nil), baseReport.Regions...)
			testCase.mutate(&report)
			engine, _ := newTestEngine(now, baseQuery(), &report, baseView(now))
			response, err := engine.Route(context.Background(), testUUID, "node-a")
			if err != nil {
				t.Fatalf("Route: %v", err)
			}
			if response.Ready || response.TargetNodeID != "" {
				t.Fatalf("%s must not be ready: %+v", testCase.name, response)
			}
			if !containsReason(response.Reasons, testCase.wantReason) {
				t.Fatalf("expected %s in reasons %v", testCase.wantReason, response.Reasons)
			}
			foundBad := false
			for _, status := range response.Candidates[0].FootprintRegions {
				if !status.Ready {
					foundBad = true
					if len(status.Reasons) == 0 {
						t.Fatalf("unready footprint region missing reason: %+v", status)
					}
				}
			}
			if !foundBad {
				t.Fatalf("expected at least one unready footprint region: %+v", response.Candidates[0].FootprintRegions)
			}
		})
	}
}

func TestRouteRequiresAllFootprintPlacementsAndActiveState(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	view := baseView(now)
	view.Placements = view.Placements[:8]
	engine, _ := newTestEngine(now, baseQuery(), &report, view)
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "main_footprint_placement_missing") ||
		!containsReason(response.Reasons, "placement_missing") {
		t.Fatalf("expected missing footprint placement failure, got %+v", response.Reasons)
	}
	for _, state := range []string{"planned", "draining"} {
		view = baseView(now)
		view.Placements = basePlacementRecords("node-b", 2, state)
		engine, _ = newTestEngine(now, baseQuery(), &report, view)
		response, _ = engine.Route(context.Background(), testUUID, "node-a")
		if response.Ready || response.Candidates[0].Checks.PlacementActive {
			t.Fatalf("state %s must not be serving-ready: %+v", state, response)
		}
		if !containsReason(response.Reasons, "main_footprint_not_active") {
			t.Fatalf("expected not-active reason for %s, got %v", state, response.Reasons)
		}
	}
}

func TestRouteRequiresConsistentFootprintOwner(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	view := baseView(now)
	view.Placements[0].OwnerNodeID = "node-c"
	engine, _ := newTestEngine(now, baseQuery(), &report, view)
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || response.TargetNodeID != "" || !containsReason(response.Reasons, "main_footprint_owner_mismatch") {
		t.Fatalf("expected owner mismatch fail-closed, got %+v", response)
	}
	if response.Candidates[0].PlacementOwner {
		t.Fatalf("candidate must not be placement owner: %+v", response.Candidates[0])
	}
}

func TestRouteExcludesFailedOwner(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	engine, _ := newTestEngine(now, baseQuery(), &report, baseView(now))
	response, _ := engine.Route(context.Background(), testUUID, "node-b")
	if response.Ready || response.TargetNodeID != "" || !containsReason(response.Reasons, "target_is_excluded_node") {
		t.Fatalf("expected excluded target, got %+v", response)
	}
}

func TestRouteFootprintResolutionFailures(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	// Player Region outside any main footprint.
	engine, _ := newTestEngine(now, baseQueryAt(region.ID{World: testRegion.World, X: 200, Z: 200}), &report, baseView(now))
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "main_footprint_missing") {
		t.Fatalf("expected main_footprint_missing, got %+v", response)
	}
	// Player Region only in an extra (non-tick/WorldStore) footprint.
	engine, _ = newTestEngine(now, baseQueryAt(region.ID{World: testRegion.World, X: 0, Z: 0}), &report, baseView(now))
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "player_region_in_extra_footprint") ||
		!containsReason(response.Reasons, "main_footprint_missing") {
		t.Fatalf("expected extra-footprint fail-closed, got %+v", response)
	}
	// Two unit main footprints contain the player Region.
	view := baseView(now)
	view.Units = append(view.Units, UnitFootprint{Unit: "overlap", World: testRegion.World, MainX: 99, MainZ: 100})
	engine, _ = newTestEngine(now, baseQuery(), &report, view)
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "main_footprint_ambiguous") {
		t.Fatalf("expected main_footprint_ambiguous, got %+v", response)
	}
}

func TestRouteStandbySemanticsFailClosed(t *testing.T) {
	now := time.Unix(1700000000, 0)
	tests := []struct {
		name       string
		state      string
		activated  bool
		active     bool
		wantReady  bool
		wantReason string
	}{
		{"waiting", StandbyStateWaiting, true, true, false, "standby_waiting"},
		{"activated-but-not-ready", StandbyStateActivated, true, true, false, "standby_activated_not_ready"},
		{"activated-false", StandbyStateActivated, false, true, false, "standby_not_activated"},
		{"failed", StandbyStateFailed, true, true, false, "standby_failed"},
		{"ready-not-activated", StandbyStateReady, false, true, false, "standby_not_activated"},
		{"ready-inactive", StandbyStateReady, true, false, false, "target_not_active"},
		{"ready", StandbyStateReady, true, true, true, ""},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			report := baseReadinessReport()
			report.StandbyEnabled = boolPointer(true)
			report.StandbyState = testCase.state
			report.StandbyActivated = boolPointer(testCase.activated)
			report.Active = boolPointer(testCase.active)
			if err := NormalizeReadinessReport("node-b", &report); err != nil {
				t.Fatalf("Normalize valid standby report: %v", err)
			}
			engine, _ := newTestEngine(now, baseQuery(), &report, baseView(now))
			response, err := engine.Route(context.Background(), testUUID, "node-a")
			if err != nil {
				t.Fatalf("Route: %v", err)
			}
			if response.Ready != testCase.wantReady {
				t.Fatalf("ready=%v want=%v response=%+v", response.Ready, testCase.wantReady, response)
			}
			if testCase.wantReason != "" && !containsReason(response.Reasons, testCase.wantReason) {
				t.Fatalf("expected reason %s, got %v", testCase.wantReason, response.Reasons)
			}
		})
	}
}

func TestRouteNonStandbyReportReady(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	engine, _ := newTestEngine(now, baseQuery(), &report, baseView(now))
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if !response.Ready || !response.Candidates[0].Checks.StandbyReady {
		t.Fatalf("non-standby active report must be eligible: %+v", response)
	}
}

func TestRouteStaleReadinessAndMissingReport(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	engine, readiness := newTestEngine(now, baseQuery(), &report, baseView(now))
	readiness.Report("node-b", report, now.Add(-20*time.Second))
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "readiness_stale") {
		t.Fatalf("expected stale readiness failure: %+v", response)
	}
	if response.Candidates[0].ReadinessAgeMillis == nil || *response.Candidates[0].ReadinessAgeMillis != 20000 {
		t.Fatalf("unexpected readiness age: %+v", response.Candidates[0])
	}
	engine, _ = newTestEngine(now, baseQuery(), nil, baseView(now))
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "readiness_missing") {
		t.Fatalf("expected readiness_missing, got %+v", response)
	}
}

func TestRouteSessionActions(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	query := baseQuery()
	query.HasSession = false
	query.Session = session.Record{}
	engine, _ := newTestEngine(now, query, &report, baseView(now))
	response, _ := engine.Route(context.Background(), testUUID, "node-a")
	if !response.Ready || response.SessionAction != SessionActionClaim {
		t.Fatalf("expected claim-ready, got %+v", response)
	}
	query = baseQuery()
	query.Session.State = session.Sealed
	engine, _ = newTestEngine(now, query, &report, baseView(now))
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || response.SessionAction != SessionActionNone || !containsReason(response.Reasons, "session_state_sealed") {
		t.Fatalf("sealed session must fail closed: %+v", response)
	}
	query = baseQuery()
	query.Session.OwnerNodeID = "node-b"
	engine, _ = newTestEngine(now, query, &report, baseView(now))
	response, _ = engine.Route(context.Background(), testUUID, "")
	if !response.Ready || response.SessionAction != SessionActionLogin {
		t.Fatalf("expected login-ready for current owner, got %+v", response)
	}
}

func TestRouteMissingDataAndInputValidation(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	engine := NewEngine(fakePlacementSource{view: baseView(now)}, fakePlayerData{}, NewMemoryReadiness())
	engine.Now = func() time.Time { return now }
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil || response.Ready || !containsReason(response.Reasons, "player_data_missing") {
		t.Fatalf("expected player_data_missing, got %+v err=%v", response, err)
	}
	query := baseQuery()
	query.Record.RegionWorld = ""
	engine, _ = newTestEngine(now, query, &report, baseView(now))
	response, _ = engine.Route(context.Background(), testUUID, "node-a")
	if response.Ready || !containsReason(response.Reasons, "player_region_missing") {
		t.Fatalf("expected player_region_missing, got %+v", response)
	}
	if _, err := engine.Route(context.Background(), "not-a-uuid", "node-a"); !errors.Is(err, ErrInvalidPlayerUUID) {
		t.Fatalf("expected invalid UUID error, got %v", err)
	}
	if _, err := engine.Route(context.Background(), testUUID, "bad node"); !errors.Is(err, ErrInvalidNodeID) {
		t.Fatalf("expected invalid node error, got %v", err)
	}
	// View-level fail-closed errors.
	staleEngine := NewEngine(fakePlacementSource{view: baseView(now.Add(-20 * time.Second))}, fakePlayerData{testUUID: baseQuery()}, NewMemoryReadiness())
	staleEngine.Now = func() time.Time { return now }
	if _, err := staleEngine.Route(context.Background(), testUUID, "node-a"); !errors.Is(err, ErrPlacementViewStale) {
		t.Fatalf("expected stale placement view error, got %v", err)
	}
	badView := baseView(now)
	badView.Revision = ""
	badEngine := NewEngine(fakePlacementSource{view: badView}, fakePlayerData{testUUID: baseQuery()}, NewMemoryReadiness())
	badEngine.Now = func() time.Time { return now }
	if _, err := badEngine.Route(context.Background(), testUUID, "node-a"); !errors.Is(err, ErrInvalidPlacementView) {
		t.Fatalf("expected invalid placement view error, got %v", err)
	}
}

func TestRouteRejectsIncompleteAndOldSchemaReadiness(t *testing.T) {
	now := time.Unix(1700000000, 0)
	tests := []struct {
		name       string
		mutate     func(*ReadinessReport)
		wantReason []string
	}{
		{"missing-active", func(report *ReadinessReport) { report.Active = nil }, []string{"readiness_invalid", "readiness_incomplete"}},
		{"missing-standby-enabled", func(report *ReadinessReport) { report.StandbyEnabled = nil }, []string{"readiness_invalid", "readiness_incomplete"}},
		{"old-schema", func(report *ReadinessReport) { report.SchemaVersion = 1 }, []string{"readiness_invalid", "readiness_schema_mismatch"}},
		{"invalid-standby-combo", func(report *ReadinessReport) {
			report.StandbyEnabled = boolPointer(true)
			report.StandbyState = ""
			report.StandbyActivated = boolPointer(true)
		}, []string{"readiness_invalid"}},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			report := baseReadinessReport()
			testCase.mutate(&report)
			engine, _ := newTestEngine(now, baseQuery(), &report, baseView(now))
			response, err := engine.Route(context.Background(), testUUID, "node-a")
			if err != nil {
				t.Fatalf("Route: %v", err)
			}
			if response.Ready || response.TargetNodeID != "" {
				t.Fatalf("incomplete/invalid readiness must fail closed: %+v", response)
			}
			if response.Candidates[0].Checks.ReadinessComplete {
				t.Fatalf("ReadinessComplete must be false: %+v", response.Candidates[0].Checks)
			}
			for _, reason := range testCase.wantReason {
				if !containsReason(response.Reasons, reason) {
					t.Fatalf("expected reason %s in %v", reason, response.Reasons)
				}
			}
		})
	}
}

// TestRouteDirectStoreBypassCannotFailOpen exercises the engine's second gate:
// a ReadinessStore implementation that bypasses NormalizeReadinessReport must
// still produce ready=false when schema/required fields are incomplete.
func TestRouteDirectStoreBypassCannotFailOpen(t *testing.T) {
	now := time.Unix(1700000000, 0)
	report := baseReadinessReport()
	report.StandbyEnabled = nil
	store := &rawReadinessStore{report: report, observedAt: now}
	engine := NewEngine(fakePlacementSource{view: baseView(now)}, fakePlayerData{testUUID: baseQuery()}, store)
	engine.Now = func() time.Time { return now }
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if response.Ready || response.Candidates[0].Checks.ReadinessComplete {
		t.Fatalf("direct store missing standby_enabled must fail closed: %+v", response)
	}
	if !containsReason(response.Reasons, "readiness_invalid") &&
		!containsReason(response.Reasons, "readiness_incomplete") {
		t.Fatalf("expected readiness_invalid/incomplete, got %v", response.Reasons)
	}
}

type rawReadinessStore struct {
	report     ReadinessReport
	observedAt time.Time
}

func (store *rawReadinessStore) Report(string, ReadinessReport, time.Time) {}
func (store *rawReadinessStore) Invalidate(string)                         {}
func (store *rawReadinessStore) Wait(context.Context, time.Duration) bool  { return false }
func (store *rawReadinessStore) Snapshot(string, time.Time) (ReadinessReport, time.Time, bool) {
	return store.report, store.observedAt, true
}

func containsReason(reasons []string, reason string) bool {
	for _, candidate := range reasons {
		if candidate == reason {
			return true
		}
	}
	return false
}
