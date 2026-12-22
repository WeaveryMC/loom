package unitroute

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func TestW2G1RouteStatesAndStaleChecks(t *testing.T) {
	l := newLab(t)
	l.setupActive()
	e1 := l.activeEntry("U1")
	_ = l.activeEntry("U2")
	if e1.OwnerNode != "node-a" || e1.OwnershipEpoch != 1 || e1.RouteVersion == 0 || e1.LeaseID == "" {
		t.Fatalf("bad active route: %+v", e1)
	}
	// Player and core-region lookups route to the right unit; the gap is not guessed.
	if p, err := l.routes.LookupPlayer(unitauthority.Player1); err != nil || p.UnitID != "U1" {
		t.Fatalf("player1 route: %+v %v", p, err)
	}
	if p, err := l.routes.LookupPlayer(unitauthority.Player3); err != nil || p.UnitID != "U2" {
		t.Fatalf("player3 route: %+v %v", p, err)
	}
	if r, err := l.routes.LookupRegion(unitauthority.FixtureWorld, 100, 100); err != nil || r.UnitID != "U1" {
		t.Fatalf("U1 region: %+v %v", r, err)
	}
	if r, err := l.routes.LookupRegion(unitauthority.FixtureWorld, 104, 100); err != nil || r.UnitID != "U2" {
		t.Fatalf("U2 region: %+v %v", r, err)
	}
	if _, err := l.routes.LookupRegion(unitauthority.FixtureWorld, 102, 100); !errors.Is(err, ErrNoRoute) {
		t.Fatalf("gap should have no route, got %v", err)
	}
	if _, err := l.routes.ValidateRoute("U1", RouteExpectation{RouteVersion: e1.RouteVersion + 1, AuthorityVersion: e1.AuthorityVersion, OwnershipEpoch: e1.OwnershipEpoch}); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("route_version mismatch must be rejected, got %v", err)
	}
	if _, err := l.routes.ValidateRoute("U1", RouteExpectation{AuthorityVersion: e1.AuthorityVersion - 1, OwnershipEpoch: e1.OwnershipEpoch}); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("old authority_version must be rejected, got %v", err)
	}
	if _, err := l.routes.ValidateRoute("U1", RouteExpectation{AuthorityVersion: e1.AuthorityVersion, OwnershipEpoch: e1.OwnershipEpoch + 1}); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("old ownership_epoch must be rejected, got %v", err)
	}
	oldActive := e1

	// Readiness failure takes U1 out of service; U2 stays active.
	l.setAllReady("U1", "node-a", 1, false)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, ok := l.routes.Entry("U1"); !ok || e.State != RouteUnavailable || e.Ready || e.Reason != ReasonReadiness || e.RouteVersion <= e1.RouteVersion {
		t.Fatalf("U1 readiness failure route: %+v", e)
	}
	if _, err := l.routes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("U1 must not serve, got %v", err)
	}
	_ = l.activeEntry("U2")
	l.setAllReady("U1", "node-a", 1, true)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	e1 = l.activeEntry("U1")
	if e1.RouteVersion <= oldActive.RouteVersion {
		t.Fatalf("route_version did not advance after readiness change: %d -> %d", oldActive.RouteVersion, e1.RouteVersion)
	}
	if _, err := l.routes.ValidateRoute("U1", RouteExpectation{RouteVersion: oldActive.RouteVersion, AuthorityVersion: oldActive.AuthorityVersion, OwnershipEpoch: oldActive.OwnershipEpoch}); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("old route_version must be rejected, got %v", err)
	}

	// Node health failure also fails closed.
	l.health.Set("node-a", false)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable || e.Reason != ReasonNodeUnhealthy {
		t.Fatalf("node unhealthy route: %+v", e)
	}
	l.health.Set("node-a", true)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	l.activeEntry("U1")

	// Authority loss fails closed and recovers only after authority returns.
	l.toggled.down = true
	if _, err := l.routes.LookupUnit("U1", nil); !errors.Is(err, ErrAuthorityUnavailable) {
		t.Fatalf("authority down lookup: %v", err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable || e.Reason != ReasonAuthorityDown {
		t.Fatalf("authority down route: %+v", e)
	}
	l.toggled.down = false
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	l.activeEntry("U1")

	// PLANNED is projected but never served.
	l.createUnit(l.planAt("U3", unitauthority.Region{X: 200, Z: 200}, "node-a"), "create-U3")
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, ok := l.routes.Entry("U3"); !ok || e.State != RoutePlanned || e.Ready || e.Reason != ReasonPlanned {
		t.Fatalf("planned route: %+v", e)
	}
	if _, err := l.routes.LookupUnit("U3", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("planned route served: %v", err)
	}

	// FENCED mapping is fail-closed. W1 has no public API that sets FENCED in this lab,
	// so use a read-only authority wrapper around a real unit to exercise the projection.
	fencedUnit, err := l.store.GetUnit("U1")
	if err != nil {
		t.Fatal(err)
	}
	fencedUnit.State = unitauthority.StateFenced
	fa := &fencedAuthority{Authority: l.auth, fenced: fencedUnit}
	fencedLeases := NewLeaseCache(fa, l.pin.RootKeyID, l.pin.PublicKeyHex, l.clock.Now, l.cfg.CacheTTL)
	fencedRoutes := NewRouteCache(fa, fencedLeases, l.readiness, l.health, l.cfg)
	if err := fencedRoutes.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e, _ := fencedRoutes.Entry("U1"); e.State != RouteFenced || e.Ready || e.Reason != ReasonFenced {
		t.Fatalf("fenced mapping: %+v", e)
	}
	if _, err := fencedRoutes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("fenced route served: %v", err)
	}

	// PrepareTransfer makes U1 DRAINING; it must not serve new players and target is not active yet.
	if _, err := l.store.PrepareUnitTransfer("node-a", "prep-1", "cccccccccccccccccccccccccccccccc", "U1", "node-a", "node-b", 1, 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteDraining || e.Ready || e.Reason != ReasonDraining {
		t.Fatalf("draining route: %+v", e)
	}
	if _, err := l.routes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("draining route served: %v", err)
	}
	_ = l.activeEntry("U2")

	// Route projection TTL: without refresh, even a previously active route is unavailable.
	l.clock.Advance(6 * time.Second)
	if _, err := l.routes.LookupUnit("U2", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("expired route served: %v", err)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RouteUnavailable || e.Reason != ReasonRouteTTLExpired {
		t.Fatalf("expired route state: %+v", e)
	}
}

func TestW2G3NodeVerifiesNotTrustCache(t *testing.T) {
	l := newLab(t)
	l.setupActive()
	node, err := NewNodeVerifier(l.auth, l.pin.RootKeyID, l.pin.PublicKeyHex, l.clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	l1, err := l.leases.Get("U1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.VerifyLease(l1); err != nil {
		t.Fatalf("valid lease rejected: %v", err)
	}
	if err := node.AuthorizeWrite("U1", "node-a", 1, l1.LeaseID); err != nil {
		t.Fatalf("valid write fence rejected: %v", err)
	}
	if _, err := l.leases.ForwardRevoke("authority", "rev-u1", l1.LeaseID); err != nil {
		t.Fatal(err)
	}
	if _, err := node.VerifyLease(l1); err == nil {
		t.Fatal("node trusted a revoked lease token/cache")
	}
	if err := node.AuthorizeWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
		t.Fatal("authority accepted revoked write fence")
	}
	// ForwardRevoke evicts the route immediately; no separate Lookup is needed.
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable {
		t.Fatalf("revoked route not evicted immediately: %+v", e)
	}
	if _, err := l.routes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("revoked route served: %v", err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable {
		t.Fatalf("revoked route entry: %+v", e)
	}

	// A renewed token replaces the old token; the old token must fail at the node.
	l2, err := l.leases.Get("U2")
	if err != nil {
		t.Fatal(err)
	}
	newLease, err := l.leases.ForwardRenew("node-b", "ren-u2", l2.LeaseID, "node-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.VerifyLease(l2); err == nil {
		t.Fatal("old token accepted after renew")
	}
	if _, err := node.VerifyLease(newLease); err != nil {
		t.Fatalf("new token rejected: %v", err)
	}
	if err := node.AuthorizeWrite("U2", "node-b", 1, newLease.LeaseID); err != nil {
		t.Fatalf("new write fence rejected: %v", err)
	}
}

func TestW2G4SameOwnerIndependentRoutes(t *testing.T) {
	l := newLab(t)
	p1 := l.planU1()
	p1.Owner = "node-a"
	p2 := l.planU2()
	p2.Owner = "node-a"
	l.createUnit(p1, "create-U1")
	l.bootstrap("U1", "node-a")
	l.createUnit(p2, "create-U2")
	l.bootstrap("U2", "node-a")
	for _, player := range []string{unitauthority.Player1, unitauthority.Player2} {
		if _, err := l.store.AcquirePlayer("node-a", "acq-"+player, "U1", "node-a", player); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := l.store.AcquirePlayer("node-a", "acq-P3", "U2", "node-a", unitauthority.Player3); err != nil {
		t.Fatal(err)
	}
	if _, err := l.store.BindEntity("node-a", "bind-E1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	l.health.Set("node-a", true)
	l.setAllReady("U1", "node-a", 1, true)
	l.setAllReady("U2", "node-a", 1, true)
	if err := l.routes.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := l.leases.ForwardAcquire("node-a", "lease-u1", "U1", "node-a", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := l.leases.ForwardAcquire("node-a", "lease-u2", "U2", "node-a", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	e1 := l.activeEntry("U1")
	e2 := l.activeEntry("U2")
	if e1.OwnerNode != "node-a" || e2.OwnerNode != "node-a" {
		t.Fatalf("same owner setup: %+v %+v", e1, e2)
	}
	if r, err := l.routes.LookupPlayer(unitauthority.Player1); err != nil || r.UnitID != "U1" {
		t.Fatalf("P1 route: %+v %v", r, err)
	}
	if r, err := l.routes.LookupPlayer(unitauthority.Player3); err != nil || r.UnitID != "U2" {
		t.Fatalf("P3 route: %+v %v", r, err)
	}
	if r, err := l.routes.LookupRegion(unitauthority.FixtureWorld, 100, 100); err != nil || r.UnitID != "U1" {
		t.Fatalf("U1 region: %+v %v", r, err)
	}
	if r, err := l.routes.LookupRegion(unitauthority.FixtureWorld, 104, 100); err != nil || r.UnitID != "U2" {
		t.Fatalf("U2 region: %+v %v", r, err)
	}

	// U1 readiness failure must not touch U2.
	l.setAllReady("U1", "node-a", 1, false)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable {
		t.Fatalf("U1 should be unavailable: %+v", e)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RouteActive || e.RouteVersion != e2.RouteVersion {
		t.Fatalf("U2 disturbed by U1 readiness: %+v (was %+v)", e, e2)
	}
	l.setAllReady("U1", "node-a", 1, true)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	l.activeEntry("U1")

	// U1 lease revocation must not touch U2.
	l1, err := l.leases.Get("U1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.leases.ForwardRevoke("authority", "rev-u1", l1.LeaseID); err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable {
		t.Fatalf("U1 should be down: %+v", e)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RouteActive || e.RouteVersion != e2.RouteVersion {
		t.Fatalf("U2 disturbed by U1 lease: %+v (was %+v)", e, e2)
	}
	if _, err := l.leases.Get("U2"); err != nil {
		t.Fatalf("U2 lease cache disturbed: %v", err)
	}

	// U1 draining must not disturb U2 either.
	if _, err := l.store.PrepareUnitTransfer("node-a", "prep-same", "cccccccccccccccccccccccccccccccc", "U1", "node-a", "node-b", 1, 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteDraining {
		t.Fatalf("U1 draining: %+v", e)
	}
	if p, err := l.routes.LookupPlayer(unitauthority.Player1); !errors.Is(err, ErrRouteUnavailable) || p.UnitID != "U1" {
		t.Fatalf("draining U1 player must not be redirected to U2: %+v %v", p, err)
	}
	if p, err := l.routes.LookupPlayer(unitauthority.Player3); err != nil || p.UnitID != "U2" {
		t.Fatalf("U2 player disturbed by U1 drain: %+v %v", p, err)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RouteActive || e.RouteVersion != e2.RouteVersion {
		t.Fatalf("U2 disturbed by same-owner U1 drain: %+v (was %+v)", e, e2)
	}
}

type fencedAuthority struct {
	Authority
	fenced unitauthority.Unit
}

func (a *fencedAuthority) GetUnit(id string) (unitauthority.Unit, error) {
	if id == a.fenced.UnitID {
		return a.fenced, nil
	}
	return a.Authority.GetUnit(id)
}

func (a *fencedAuthority) ListUnits() ([]unitauthority.Unit, error) {
	us, err := a.Authority.ListUnits()
	if err != nil {
		return nil, err
	}
	for i := range us {
		if us[i].UnitID == a.fenced.UnitID {
			us[i] = a.fenced
		}
	}
	return us, nil
}

func TestW2G4TransferDrainingActivationAndOldEpoch(t *testing.T) {
	l := newLab(t)
	l1, _ := l.setupActive()
	e1 := l.activeEntry("U1")
	e2 := l.activeEntry("U2")
	if _, err := l.store.PrepareUnitTransfer("node-a", "prep-u1", "cccccccccccccccccccccccccccccccc", "U1", "node-a", "node-b", 1, 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteDraining || e.OwnerNode != "node-a" || e.OwnershipEpoch != 1 {
		t.Fatalf("draining projection: %+v", e)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RouteActive || e.RouteVersion != e2.RouteVersion {
		t.Fatalf("U2 disturbed while U1 draining: %+v", e)
	}
	l.setAllReady("U1", "node-b", 2, true)
	if _, err := l.store.JoinUnitTransfer("node-b", "join-u1", "cccccccccccccccccccccccccccccccc", "node-b", 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.store.ActivateUnitTransfer("authority", "activate-u1", "cccccccccccccccccccccccccccccccc", "node-b"); err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.OwnerNode != "node-b" || e.OwnershipEpoch != 2 || e.State != RouteUnavailable || e.Reason != ReasonLeaseMissing {
		t.Fatalf("target before new lease: %+v", e)
	}
	if _, err := l.routes.ValidateRoute("U1", RouteExpectation{RouteVersion: e1.RouteVersion, AuthorityVersion: e1.AuthorityVersion, OwnershipEpoch: e1.OwnershipEpoch}); err == nil {
		t.Fatal("old U1 route/epoch accepted after Activate")
	}
	node, err := NewNodeVerifier(l.auth, l.pin.RootKeyID, l.pin.PublicKeyHex, l.clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.VerifyLease(l1); err == nil {
		t.Fatal("old source lease accepted after Activate")
	}
	if err := node.AuthorizeWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
		t.Fatal("old source write accepted after Activate")
	}
	newLease, err := l.leases.ForwardAcquire("node-b", "lease-u1-e2", "U1", "node-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	e1new := l.activeEntry("U1")
	if e1new.OwnerNode != "node-b" || e1new.OwnershipEpoch != 2 || e1new.LeaseID != newLease.LeaseID {
		t.Fatalf("new owner route: %+v", e1new)
	}
	if err := node.AuthorizeWrite("U1", "node-b", 2, newLease.LeaseID); err != nil {
		t.Fatalf("new owner write rejected: %v", err)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RouteActive || e.RouteVersion != e2.RouteVersion {
		t.Fatalf("U2 disturbed by U1 transfer: %+v", e)
	}
}

func TestW2G5RestartAndAuthorityOutage(t *testing.T) {
	l := newLab(t)
	l1, _ := l.setupActive()
	old := l.activeEntry("U1")
	newLeases := NewLeaseCache(l.auth, l.pin.RootKeyID, l.pin.PublicKeyHex, l.clock.Now, l.cfg.CacheTTL)
	newRoutes := NewRouteCache(l.auth, newLeases, l.readiness, l.health, l.cfg)
	t.Cleanup(func() { newRoutes.StopWatch() })
	if _, err := newRoutes.LookupUnit("U1", nil); !errors.Is(err, ErrNotRecovered) {
		t.Fatalf("lookup before recover: %v", err)
	}
	if err := newRoutes.Recover(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e, _ := newRoutes.Entry("U1"); e.State != RouteUnavailable || e.Reason != ReasonLeaseMissing {
		t.Fatalf("route after restart must fail closed without lease cache: %+v", e)
	}
	if _, err := newRoutes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("restarted cache served before lease rebuild: %v", err)
	}
	if _, err := newLeases.ForwardValidate(l1.LeaseID, "node-a"); err != nil {
		t.Fatal(err)
	}
	if err := newRoutes.Refresh(); err != nil {
		t.Fatal(err)
	}
	rebuilt := l.activeEntryFor(newRoutes, "U1")
	if rebuilt.RouteVersion <= old.RouteVersion {
		t.Fatalf("route_version did not advance across rebuild: old=%d new=%d", old.RouteVersion, rebuilt.RouteVersion)
	}
	if _, err := newRoutes.ValidateRoute("U1", RouteExpectation{RouteVersion: old.RouteVersion, AuthorityVersion: old.AuthorityVersion, OwnershipEpoch: old.OwnershipEpoch}); !errors.Is(err, ErrStaleRoute) {
		t.Fatalf("old restart route accepted: %v", err)
	}

	// Authority outage: no lookup/refresh/new lease; restore needs revalidation.
	l.toggled.down = true
	if _, err := newRoutes.LookupUnit("U1", nil); !errors.Is(err, ErrAuthorityUnavailable) {
		t.Fatalf("authority-down lookup: %v", err)
	}
	if err := newRoutes.Refresh(); err == nil {
		t.Fatal("authority-down refresh succeeded")
	}
	if _, err := newLeases.ForwardAcquire("node-a", "lease-down", "U1", "node-a", 30*time.Second); err == nil {
		t.Fatal("authority-down acquire succeeded")
	}
	l.toggled.down = false
	if _, err := newLeases.ForwardValidate(l1.LeaseID, "node-a"); err != nil {
		t.Fatal(err)
	}
	if err := newRoutes.Refresh(); err != nil {
		t.Fatal(err)
	}
	l.activeEntryFor(newRoutes, "U1")

	// A node holding the old valid token may verify until authority TTL does not allow it; then it stops.
	node, err := NewNodeVerifier(l.auth, l.pin.RootKeyID, l.pin.PublicKeyHex, l.clock.Now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.VerifyLease(l1); err != nil {
		t.Fatalf("valid lease before TTL: %v", err)
	}
	l.clock.Advance(26 * time.Second)
	if _, err := node.VerifyLease(l1); err == nil {
		t.Fatal("expired/margin lease still accepted")
	}
	if _, err := newRoutes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("expired route served: %v", err)
	}
}

func TestW2G7ReadinessStubAndFailClosed(t *testing.T) {
	l := newLab(t)
	l.setupActive()
	// All-ready is required; one false component fails closed.
	_ = l.readiness.Set("U1", "node-a", 1, Readiness{TickReady: true, DataReady: true, SubscriptionReady: true, GlobalWorldDataReady: false})
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable || e.Reason != ReasonReadiness {
		t.Fatalf("partial readiness route: %+v", e)
	}
	// Stale readiness (TTL 2s) must not keep an old route active.
	_ = l.readiness.Set("U1", "node-a", 1, Readiness{TickReady: true, DataReady: true, SubscriptionReady: true, GlobalWorldDataReady: true, UpdatedAt: l.clock.Now().Add(-3 * time.Second)})
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable || e.Reason != ReasonReadinessStale {
		t.Fatalf("stale readiness route: %+v", e)
	}
	// Readiness for a different owner/epoch must not be accepted.
	_ = l.readiness.Set("U1", "node-b", 2, Readiness{TickReady: true, DataReady: true, SubscriptionReady: true, GlobalWorldDataReady: true})
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable {
		t.Fatalf("wrong-epoch readiness accepted: %+v", e)
	}
	// Node health staleness also fails closed.
	l.setAllReady("U1", "node-a", 1, true)
	l.health.SetAt("node-a", true, l.clock.Now().Add(-3*time.Second))
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U1"); e.State != RouteUnavailable || e.Reason != ReasonNodeUnhealthy {
		t.Fatalf("stale health route: %+v", e)
	}
	// Recovery of stub inputs restores service; this is still only a stub proof.
	l.health.Set("node-a", true)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	l.activeEntry("U1")
}

func TestW2WatchUpdatesProjection(t *testing.T) {
	l := newLab(t)
	l.setupActive()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := l.routes.StartWatch(ctx, 5*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	defer l.routes.StopWatch()
	if _, err := l.store.PrepareUnitTransfer("node-a", "prep-watch", "cccccccccccccccccccccccccccccccc", "U1", "node-a", "node-b", 1, 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		e, ok := l.routes.Entry("U1")
		if ok && e.State == RouteDraining {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("watch did not project draining: %+v", e)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, err := l.routes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("draining route after watch served: %v", err)
	}
}

func TestW2G8EventsAndNegativeReasons(t *testing.T) {
	l := newLab(t)
	l.setupActive()
	e := l.activeEntry("U1")
	foundActive := false
	for _, ev := range l.routes.Events() {
		if ev.Kind == "route" && ev.UnitID == "U1" && ev.State == string(RouteActive) && ev.Reason == ReasonActive {
			foundActive = true
			if ev.Sequence == 0 || ev.RouteVersion == 0 || ev.AuthorityVersion == 0 || ev.OwnershipEpoch != 1 || ev.TTLMs != 5000 || ev.At.IsZero() {
				t.Fatalf("incomplete active event: %+v", ev)
			}
		}
	}
	if !foundActive {
		t.Fatalf("missing active event: %+v", l.routes.Events())
	}
	l.setAllReady("U1", "node-a", 1, false)
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	foundReject := false
	for _, ev := range l.routes.Events() {
		if ev.Kind == "route" && ev.UnitID == "U1" && ev.State == string(RouteUnavailable) && ev.Reason == ReasonReadiness && ev.RouteVersion > e.RouteVersion {
			foundReject = true
		}
	}
	if !foundReject {
		t.Fatalf("missing readiness rejection event: %+v", l.routes.Events())
	}
	// Scheduler rejection/acceptance is observable too.
	l.health.Set("node-a", true)
	if _, err := l.scheduler.ProposePlacement(PlacementRequest{RequestID: "sched-u3", Plan: l.planAt("U3", unitauthority.Region{X: 200, Z: 200}, "node-a")}); err != nil {
		t.Fatal(err)
	}
	foundSched := false
	for _, ev := range l.scheduler.Events() {
		if ev.Kind == "scheduler" && ev.Action == "proposed" && ev.UnitID == "U3" && ev.Reason == ReasonPlanned {
			foundSched = true
		}
	}
	if !foundSched {
		t.Fatalf("missing scheduler event: %+v", l.scheduler.Events())
	}
}

func (l *lab) activeEntryFor(rc *RouteCache, unitID string) RouteEntry {
	l.t.Helper()
	e, err := rc.LookupUnit(unitID, nil)
	if err != nil {
		l.t.Fatalf("lookup %s: %v (entry %+v)", unitID, err, e)
	}
	if e.State != RouteActive || !e.Ready {
		l.t.Fatalf("route %s not active: %+v", unitID, e)
	}
	return e
}
