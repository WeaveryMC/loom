package pluginhost

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

type rootPinJSON struct {
	RootKeyID    string `json:"root_key_id"`
	PublicKeyHex string `json:"public_key_hex"`
}

// TestW7RouteOwnershipWithRealW2 exercises the adapter against the actual W2
// RouteCache/W1 Store rather than only a stub route reader.
func TestW7RouteOwnershipWithRealW2(t *testing.T) {
	ctx := context.Background()
	clock := &testClock{t: time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	store, err := unitauthority.Open(dir, []byte("w7-test-seed"), unitauthority.Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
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
	var pin rootPinJSON
	if err := json.Unmarshal(raw, &pin); err != nil {
		t.Fatal(err)
	}

	plan, _ := unitauthority.FixedPlans(clock.Now())
	plan.Owner = "node-a"
	plan.UnitID = "U1"
	if _, err := store.CreateUnit("authority", "w7-create-u1", plan); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BootstrapUnit("authority", "w7-boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcquirePlayer("node-a", "w7-acquire-p1", "U1", "node-a", unitauthority.Player1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindEntity("node-a", "w7-bind-e1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	readiness := unitroute.NewReadinessRegistry(clock.Now, 2*time.Second)
	health := unitroute.NewNodeHealthRegistry(clock.Now, 2*time.Second)
	health.Set("node-a", true)
	if err := readiness.Set("U1", "node-a", 1, unitroute.Readiness{TickReady: true, DataReady: true, SubscriptionReady: true, GlobalWorldDataReady: true}); err != nil {
		t.Fatal(err)
	}
	cfg := unitroute.Config{Now: clock.Now, RouteTTL: 5 * time.Second, CacheTTL: 5 * time.Second, ReadinessTTL: 2 * time.Second, PinnedRootID: pin.RootKeyID, PinnedRootPublicHex: pin.PublicKeyHex}
	leases := unitroute.NewLeaseCache(store, pin.RootKeyID, pin.PublicKeyHex, clock.Now, cfg.CacheTTL)
	routes := unitroute.NewRouteCache(store, leases, readiness, health, cfg)
	t.Cleanup(routes.StopWatch)
	if err := routes.Recover(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := leases.ForwardAcquire("node-a", "w7-lease-u1", "U1", "node-a", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := routes.Refresh(); err != nil {
		t.Fatal(err)
	}

	own := NewRouteOwnership(routes, store)
	region := unitauthority.Region{X: 100, Z: 100}
	o, err := own.ResolveRegion(plan.World, region)
	if err != nil || o.NodeID != "node-a" || o.UnitID != "U1" || o.OwnershipEpoch != 1 {
		t.Fatalf("real region owner: %+v %v", o, err)
	}
	if o, err := own.ResolvePlayer(unitauthority.Player1); err != nil || o.NodeID != "node-a" || o.UnitID != "U1" {
		t.Fatalf("real player owner: %+v %v", o, err)
	}
	if o, err := own.ResolveEntity("E1"); err != nil || o.NodeID != "node-a" || o.UnitID != "U1" {
		t.Fatalf("real entity owner: %+v %v", o, err)
	}
}
