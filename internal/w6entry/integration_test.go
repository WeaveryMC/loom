package w6entry

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
	"github.com/WeaveryMC/loom/internal/unitstore"
)

type w6RootPin struct {
	RootKeyID    string `json:"root_key_id"`
	PublicKeyHex string `json:"public_key_hex"`
}

func TestW6RealReadinessW1W2W3W5Integration(t *testing.T) {
	ctx := context.Background()
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	store, err := unitauthority.Open(dir, []byte("w6-real-seed"), unitauthority.Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	store.SetClock(clock.Now)
	if err := store.Recover(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	raw, err := os.ReadFile(filepath.Join(dir, "authority-root-public.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pin w6RootPin
	if err := json.Unmarshal(raw, &pin); err != nil {
		t.Fatal(err)
	}
	plan, _ := unitauthority.FixedPlans(clock.Now())
	plan.Owner = "node-a"
	if _, err := store.CreateUnit("authority", "w6-create-u1", plan); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BootstrapUnit("authority", "w6-boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcquirePlayer("node-a", "w6-acquire-p1", "U1", "node-a", unitauthority.Player1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindEntity("node-a", "w6-bind-e1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	readiness := unitroute.NewReadinessRegistry(clock.Now, 5*time.Second)
	health := unitroute.NewNodeHealthRegistry(clock.Now, 5*time.Second)
	cfg := unitroute.Config{Now: clock.Now, RouteTTL: 5 * time.Second, CacheTTL: 5 * time.Second, ReadinessTTL: 5 * time.Second, PinnedRootID: pin.RootKeyID, PinnedRootPublicHex: pin.PublicKeyHex}
	leases := unitroute.NewLeaseCache(store, pin.RootKeyID, pin.PublicKeyHex, clock.Now, cfg.CacheTTL)
	routes := unitroute.NewRouteCache(store, leases, readiness, health, cfg)
	t.Cleanup(routes.StopWatch)
	if err := routes.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := leases.ForwardAcquire("node-a", "w6-lease-u1", "U1", "node-a", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	unit, err := store.GetUnit("U1")
	if err != nil {
		t.Fatal(err)
	}

	dataDir := filepath.Join(t.TempDir(), "U1")
	dataStore, err := unitstore.Open(dataDir, unitstore.Identity{UnitID: "U1", World: plan.World, OwnershipEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dataStore.Close() })
	dataSrc := &UnitstoreDataSource{Stores: map[string]*unitstore.Store{"U1": dataStore}, Now: clock.Now, TTL: 2 * time.Second}
	dataSrc.SetIdentity("U1", "node-a", unit.AuthorityVersion)
	sub := NewSubscriptionHealthSource(clock.Now, 2*time.Second)
	sub.Report("U1", "node-a", 1, unit.AuthorityVersion, true)
	healthSrc := NewHeartbeatHealthSource(clock.Now, 2*time.Second)
	healthSrc.Heartbeat("node-a", clock.Now())
	global, err := NewLabGlobalData(PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	global.Now = clock.Now
	global.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()})
	mgr := &ReadinessManager{Units: store, Tick: &AuthorityTickSource{Authority: store, Now: clock.Now, TTL: 2 * time.Second}, Data: dataSrc, Subscription: sub, Global: global, Health: healthSrc, Lease: &AuthorityLeaseSource{Authority: store, Now: clock.Now, TTL: 2 * time.Second}, Registry: readiness, HealthRegistry: health, Now: clock.Now}
	if err := mgr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	r, err := routes.LookupUnit("U1", nil)
	if err != nil || r.State != unitroute.RouteActive || !r.Ready {
		t.Fatalf("real readiness route: %+v %v", r, err)
	}

	// W5 facade is the read-only session source; create the active session
	// through W5 setup, then verify W6 entry routes it.
	sessions := store.PlayerSessions()
	if _, err := sessions.Acquire(ctx, "node-a", unitauthority.Player1); err != nil {
		t.Fatalf("W5 setup session: %v", err)
	}
	rec, err := sessions.Query(ctx, "node-a", unitauthority.Player1)
	if err != nil || rec.State != session.Active {
		t.Fatalf("W5 query: %+v %v", rec, err)
	}
	modes := &fakeModes{Rec: ModeRecord{WorldID: plan.World, Mode: ModeUnitized, CutoverID: "c1"}}
	marker := &fakeMarker{Marker: ModeMarker{WorldID: plan.World, Mode: ModeUnitized, CutoverID: "c1"}}
	router := &EntryRouter{Units: store, Routes: routes, Sessions: sessions, Global: global, Auth: StaticAuthenticator{Tokens: map[string]Principal{"tok": {Subject: "s1", PlayerID: unitauthority.Player1, WorldID: plan.World}}}, Modes: &ModeGuard{Authority: modes, Marker: marker}, Now: clock.Now}
	req := EntryRequest{Token: "tok", Mode: ModeUnitized, Intent: IntentReconnect, RequestID: "r1"}
	dec, err := router.Resolve(ctx, req)
	if err != nil || dec.Decision != DecisionRoute || dec.OwnerNode != "node-a" {
		t.Fatalf("real entry route: %+v %v", dec, err)
	}

	// Real subscription source fault removes the route; no W2 stub was set directly.
	sub.Report("U1", "node-a", 1, unit.AuthorityVersion, false)
	if err := mgr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if dec, err := router.Resolve(ctx, req); err == nil || dec.Decision != DecisionRetry {
		t.Fatalf("subscription fault route: %+v %v", dec, err)
	}
	sub.Report("U1", "node-a", 1, unit.AuthorityVersion, true)
	if err := mgr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if dec, err := router.Resolve(ctx, req); err != nil || dec.Decision != DecisionRoute {
		t.Fatalf("subscription recovery: %+v %v", dec, err)
	}

	// Real node heartbeat expiry fails closed and recovers.
	healthSrc.Heartbeat("node-a", clock.Now().Add(-3*time.Second))
	if err := mgr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if dec, err := router.Resolve(ctx, req); err == nil || dec.Decision != DecisionRetry {
		t.Fatalf("health fault route: %+v %v", dec, err)
	}
	healthSrc.Heartbeat("node-a", clock.Now())
	// Global readiness pending fails closed.
	global.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli(), Pending: 1})
	if err := mgr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if dec, err := router.Resolve(ctx, req); err == nil || dec.Decision != DecisionRetry {
		t.Fatalf("global pending route: %+v %v", dec, err)
	}
	global.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()})
	if err := mgr.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if err := routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if dec, err := router.Resolve(ctx, req); err != nil || dec.Decision != DecisionRoute {
		t.Fatalf("final recovery: %+v %v", dec, err)
	}
	_ = errors.Is
}

func TestW6UnitstoreDataSourceRequiresIdentity(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "U1")
	s, err := unitstore.Open(dataDir, unitstore.Identity{UnitID: "U1", World: "world", OwnershipEpoch: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	d := &UnitstoreDataSource{Stores: map[string]*unitstore.Store{"U1": s}, Now: func() time.Time { return time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC) }, TTL: time.Second}
	if sample, err := d.UnitDataReady("U1"); err != nil || sample.Ready || sample.OwnerNode != "" || sample.AuthorityVersion != 0 {
		t.Fatalf("missing identity must fail closed: %+v %v", sample, err)
	}
	d.SetIdentity("U1", "node-a", 10)
	if sample, err := d.UnitDataReady("U1"); err != nil || !sample.Ready || sample.OwnerNode != "node-a" || sample.AuthorityVersion != 10 {
		t.Fatalf("identified data source: %+v %v", sample, err)
	}
}

func TestW6LegacyIndependentSessionAndFacadeBoundary(t *testing.T) {
	ctx := context.Background()
	legacyDir := t.TempDir()
	legacy, err := session.Open(legacyDir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Acquire(ctx, "node-a", unitauthority.Player1); err != nil {
		t.Fatalf("legacy acquire: %v", err)
	}
	rec, err := legacy.Query(ctx, "node-a", unitauthority.Player1)
	if err != nil || rec.State != session.Active || rec.SessionEpoch != 1 {
		t.Fatalf("legacy query: %+v %v", rec, err)
	}
	if err := legacy.Close(); err != nil {
		t.Fatal(err)
	}
	// The W5 unitized facade rejects legacy direct Open; lifecycle remains authority-owned.
	svc, err := unitauthority.OpenPlayerSessionService(t.TempDir(), []byte("w6-facade-seed"), unitauthority.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Open(legacyDir); !errors.Is(err, session.ErrUnitizedBypass) {
		t.Fatalf("unitized facade legacy Open: %v", err)
	}
	if err := svc.CloseAuthority(); err != nil {
		t.Fatal(err)
	}
	g := &ModeGuard{Authority: &fakeModes{Rec: ModeRecord{WorldID: "world", Mode: ModeLegacy}}, Marker: &fakeMarker{Marker: ModeMarker{WorldID: "world", Mode: ModeLegacy}}}
	if err := g.Preflight(ModeLegacy, "world"); err != nil {
		t.Fatalf("legacy mode preflight: %v", err)
	}
	if err := g.ValidateFacade(ModeLegacy, FacadeLegacy); err != nil {
		t.Fatalf("legacy facade: %v", err)
	}
	if err := g.ValidateFacade(ModeUnitized, FacadeLegacy); !errors.Is(err, ErrLegacyFacadeUnitized) {
		t.Fatalf("unitized legacy facade: %v", err)
	}
}
