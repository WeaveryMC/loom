package pluginhost

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func TestW7OwnerRoutingExactlyOnceAndHandoff(t *testing.T) {
	ctx := context.Background()
	own := newFakeOwnership()
	world := unitauthority.FixtureWorld
	region := unitauthority.Region{X: 100, Z: 100}
	own.SetRegion(world, region, Owner{NodeID: "node-a", UnitID: "U1", World: world, Region: region, OwnershipEpoch: 1, AuthorityVersion: 10})
	own.SetPlayer("P1", Owner{NodeID: "node-a", UnitID: "U1", PlayerID: "P1", OwnershipEpoch: 1, AuthorityVersion: 10})
	own.SetEntity("E1", Owner{NodeID: "node-a", UnitID: "U1", EntityID: "E1", OwnershipEpoch: 1, AuthorityVersion: 10})
	ledger := NewMemoryDeliveryLedger()
	pa := newTestPlugin(baseManifest())
	pb := newTestPlugin(baseManifest())
	ha := newHost(t, "node-a", own, ledger, nil, pa)
	hb := newHost(t, "node-b", own, ledger, nil, pb)
	target := Target{Kind: TargetRegion, World: world, Region: region}
	ev1 := Event{Plugin: "test-plugin", DeliveryID: "ev-1", Name: "region.block", Target: target}

	res, err := ha.HandleEvent(ctx, ev1)
	if err != nil || res.Result != "event:region.block" || res.Duplicate || pa.Count("event") != 1 {
		t.Fatalf("first event: %+v %v calls=%d", res, err, pa.Count("event"))
	}
	res, err = ha.HandleEvent(ctx, ev1)
	if err != nil || !res.Duplicate || res.Result != "event:region.block" || pa.Count("event") != 1 {
		t.Fatalf("duplicate event re-executed: %+v %v calls=%d", res, err, pa.Count("event"))
	}
	if _, err := hb.HandleEvent(ctx, ev1); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("non-owner event error = %v", err)
	}
	if pb.Count("event") != 0 {
		t.Fatal("non-owner handler executed")
	}

	cmd := Command{Plugin: "test-plugin", DeliveryID: "cmd-1", Name: "player.cmd", Target: Target{Kind: TargetPlayer, PlayerID: "P1"}}
	res, err = ha.HandleCommand(ctx, cmd)
	if err != nil || res.Result != "command:player.cmd" || pa.Count("command") != 1 {
		t.Fatalf("player command: %+v %v", res, err)
	}
	if _, err := hb.HandleCommand(ctx, cmd); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("non-owner command: %v", err)
	}
	evEntity := Event{Plugin: "test-plugin", DeliveryID: "ev-e1", Name: "entity.move", Target: Target{Kind: TargetEntity, EntityID: "E1"}}
	if res, err := ha.HandleEvent(ctx, evEntity); err != nil || res.Result != "event:entity.move" {
		t.Fatalf("entity event: %+v %v", res, err)
	}

	// Handoff: ownership changes to node-b/epoch 2; old host and old epoch must fail closed.
	own.SetRegion(world, region, Owner{NodeID: "node-b", UnitID: "U1", World: world, Region: region, OwnershipEpoch: 2, AuthorityVersion: 20})
	own.SetPlayer("P1", Owner{NodeID: "node-b", UnitID: "U1", PlayerID: "P1", OwnershipEpoch: 2, AuthorityVersion: 20})
	own.SetEntity("E1", Owner{NodeID: "node-b", UnitID: "U1", EntityID: "E1", OwnershipEpoch: 2, AuthorityVersion: 20})
	ev2 := Event{Plugin: "test-plugin", DeliveryID: "ev-2", Name: "region.block", Target: target}
	if _, err := ha.HandleEvent(ctx, ev2); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("old owner accepted after handoff: %v", err)
	}
	if _, err := hb.HandleEvent(ctx, ev2); err != nil {
		t.Fatalf("new owner event: %v", err)
	}
	if pb.Count("event") != 1 {
		t.Fatalf("new owner handler count = %d", pb.Count("event"))
	}
	// Replayed original delivery id is a duplicate, never re-executed by the new owner.
	res, err = hb.HandleEvent(ctx, ev1)
	if err != nil || !res.Duplicate || pb.Count("event") != 1 {
		t.Fatalf("handoff delivery duplicated: %+v %v calls=%d", res, err, pb.Count("event"))
	}
	// Stale expected epoch is rejected.
	ev3 := Event{Plugin: "test-plugin", DeliveryID: "ev-3", Name: "region.block", Target: target, Expected: &OwnerExpectation{OwnershipEpoch: 1}}
	if _, err := hb.HandleEvent(ctx, ev3); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("stale epoch error = %v", err)
	}
	// Unknown ownership scope fails closed.
	evGap := Event{Plugin: "test-plugin", DeliveryID: "ev-gap", Name: "region.block", Target: Target{Kind: TargetRegion, World: world, Region: unitauthority.Region{X: 102, Z: 100}}}
	if _, err := hb.HandleEvent(ctx, evGap); !errors.Is(err, ErrNoOwner) {
		t.Fatalf("unowned target error = %v", err)
	}
}

func TestW7DeclaredHandlersAndDeploymentMode(t *testing.T) {
	ctx := context.Background()
	own := newFakeOwnership()
	world := unitauthority.FixtureWorld
	region := unitauthority.Region{X: 100, Z: 100}
	own.SetRegion(world, region, Owner{NodeID: "node-a", UnitID: "U1", World: world, Region: region, OwnershipEpoch: 1, AuthorityVersion: 10})
	own.SetPlayer("P1", Owner{NodeID: "node-a", UnitID: "U1", PlayerID: "P1", OwnershipEpoch: 1, AuthorityVersion: 10})
	ledger := NewMemoryDeliveryLedger()
	p := newTestPlugin(baseManifest())
	h := newHost(t, "node-a", own, ledger, nil, p)
	target := Target{Kind: TargetRegion, World: world, Region: region}
	if _, err := h.HandleEvent(ctx, Event{Plugin: "test-plugin", DeliveryID: "ev-unknown", Name: "unknown.block", Target: target}); !errors.Is(err, ErrUnsupportedEvent) {
		t.Fatalf("undeclared event: %v", err)
	}
	if _, err := h.HandleCommand(ctx, Command{Plugin: "test-plugin", DeliveryID: "cmd-unknown", Name: "unknown.cmd", Target: Target{Kind: TargetPlayer, PlayerID: "P1"}}); !errors.Is(err, ErrUnsupportedCommand) {
		t.Fatalf("undeclared command: %v", err)
	}
	if p.Count("event") != 0 {
		t.Fatal("undeclared event executed")
	}

	// global-service-only plugins cannot receive owner-scoped events.
	gm := baseManifest()
	gm.Name = "global-only"
	gm.DeploymentMode = DeploymentGlobalServiceOnly
	gm.Capabilities = []string{CapabilityGlobalService}
	gm.GlobalServiceRole = "test-global"
	gm.Events = nil
	gm.Commands = nil
	gm.GlobalActions = []string{"global.action"}
	clock := &testClock{t: time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)}
	leaders := NewMemoryLeaderStore(clock.Now)
	gh := newHost(t, "node-a", own, NewMemoryDeliveryLedger(), leaders, newTestPlugin(gm))
	if _, err := gh.HandleEvent(ctx, Event{Plugin: "global-only", DeliveryID: "ge-1", Name: "region.block", Target: target}); !errors.Is(err, ErrUnsupportedDeployment) {
		t.Fatalf("global-only event: %v", err)
	}
	if _, err := gh.AcquireGlobalLeadership(ctx, "test-global", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	res, err := gh.HandleGlobal(ctx, GlobalRequest{Plugin: "global-only", DeliveryID: "gg-1", Service: "test-global", Action: "global.action"})
	if err != nil || res.Result != "global:global.action:term1" {
		t.Fatalf("global-only action: %+v %v", res, err)
	}
}

func TestW7RouterDispatch(t *testing.T) {
	ctx := context.Background()
	own := newFakeOwnership()
	world := unitauthority.FixtureWorld
	region := unitauthority.Region{X: 100, Z: 100}
	own.SetRegion(world, region, Owner{NodeID: "node-a", UnitID: "U1", World: world, Region: region, OwnershipEpoch: 1, AuthorityVersion: 10})
	ledger := NewMemoryDeliveryLedger()
	pa, pb := newTestPlugin(baseManifest()), newTestPlugin(baseManifest())
	ha := newHost(t, "node-a", own, ledger, nil, pa)
	hb := newHost(t, "node-b", own, ledger, nil, pb)
	router := NewRouter(own, nil, ha, hb)
	ev := Event{Plugin: "test-plugin", DeliveryID: "route-1", Name: "region.block", Target: Target{Kind: TargetRegion, World: world, Region: region}}
	res, err := router.DispatchEvent(ctx, ev)
	if err != nil || res.Duplicate || pa.Count("event") != 1 || pb.Count("event") != 0 {
		t.Fatalf("router event: %+v %v a=%d b=%d", res, err, pa.Count("event"), pb.Count("event"))
	}
	if _, err := router.DispatchEvent(ctx, ev); err != nil {
		t.Fatalf("router duplicate: %v", err)
	}
	if pa.Count("event") != 1 {
		t.Fatal("router duplicate executed handler again")
	}
	own.SetRegion(world, region, Owner{NodeID: "node-b", UnitID: "U1", World: world, Region: region, OwnershipEpoch: 2, AuthorityVersion: 20})
	ev2 := ev
	ev2.DeliveryID = "route-2"
	if _, err := router.DispatchEvent(ctx, ev2); err != nil {
		t.Fatal(err)
	}
	if pb.Count("event") != 1 {
		t.Fatalf("router did not follow handoff: b=%d", pb.Count("event"))
	}
}
