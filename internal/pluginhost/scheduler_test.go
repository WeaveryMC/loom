package pluginhost

import (
	"context"
	"errors"
	"testing"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func TestW7SchedulerBridgeReadOnlyOwnership(t *testing.T) {
	ctx := context.Background()
	own := newFakeOwnership()
	world := unitauthority.FixtureWorld
	region := unitauthority.Region{X: 100, Z: 100}
	own.SetRegion(world, region, Owner{NodeID: "node-a", UnitID: "U1", World: world, Region: region, OwnershipEpoch: 1, AuthorityVersion: 10})
	own.SetEntity("E1", Owner{NodeID: "node-a", UnitID: "U1", EntityID: "E1", OwnershipEpoch: 1, AuthorityVersion: 10})
	ledger := NewMemoryDeliveryLedger()
	pa, pb := newTestPlugin(baseManifest()), newTestPlugin(baseManifest())
	ha := newHost(t, "node-a", own, ledger, nil, pa)
	hb := newHost(t, "node-b", own, ledger, nil, pb)
	target := Target{Kind: TargetRegion, World: world, Region: region}
	task := SchedulerTask{Plugin: "test-plugin", DeliveryID: "task-region-1", Name: "tick", Target: target}
	res, err := ha.ScheduleRegionTask(ctx, task)
	if err != nil || res.Result != "region:tick" || pa.Count("region_task") != 1 {
		t.Fatalf("region task: %+v %v calls=%d", res, err, pa.Count("region_task"))
	}
	if calls := pa.Calls(); len(calls) == 0 || !calls[len(calls)-1].ReadOnly {
		t.Fatal("scheduler context was not read-only")
	}
	res, err = ha.ScheduleRegionTask(ctx, task)
	if err != nil || !res.Duplicate || pa.Count("region_task") != 1 {
		t.Fatalf("region task duplicate: %+v %v", res, err)
	}

	entityTask := SchedulerTask{Plugin: "test-plugin", DeliveryID: "task-entity-1", Name: "tick", Target: Target{Kind: TargetEntity, EntityID: "E1"}}
	if res, err := ha.ScheduleEntityTask(ctx, entityTask); err != nil || res.Result != "entity:tick" || pa.Count("entity_task") != 1 {
		t.Fatalf("entity task: %+v %v", res, err)
	}
	if _, err := ha.ScheduleRegionTask(ctx, SchedulerTask{Plugin: "test-plugin", DeliveryID: "task-bad-target", Name: "tick", Target: Target{Kind: TargetPlayer, PlayerID: "P1"}}); !errors.Is(err, ErrInvalidTarget) {
		t.Fatalf("bad scheduler target: %v", err)
	}

	// Unowned/old-epoch requests fail closed; handoff moves execution to node-b.
	if _, err := ha.ScheduleRegionTask(ctx, SchedulerTask{Plugin: "test-plugin", DeliveryID: "task-gap", Name: "tick", Target: Target{Kind: TargetRegion, World: world, Region: unitauthority.Region{X: 102, Z: 100}}}); !errors.Is(err, ErrNoOwner) {
		t.Fatalf("unowned task: %v", err)
	}
	own.SetRegion(world, region, Owner{NodeID: "node-b", UnitID: "U1", World: world, Region: region, OwnershipEpoch: 2, AuthorityVersion: 20})
	if _, err := ha.ScheduleRegionTask(ctx, SchedulerTask{Plugin: "test-plugin", DeliveryID: "task-old-owner", Name: "tick", Target: target}); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("old owner task: %v", err)
	}
	moved := SchedulerTask{Plugin: "test-plugin", DeliveryID: "task-new-owner", Name: "tick", Target: target}
	if _, err := hb.ScheduleRegionTask(ctx, moved); err != nil {
		t.Fatalf("new owner task: %v", err)
	}
	stale := moved
	stale.DeliveryID = "task-stale"
	stale.Expected = &OwnerExpectation{OwnershipEpoch: 1}
	if _, err := hb.ScheduleRegionTask(ctx, stale); !errors.Is(err, ErrStaleEpoch) {
		t.Fatalf("stale epoch task: %v", err)
	}

	// Unsupported plugins cannot register; no sync fallback exists.
	unsupported := baseManifest()
	unsupported.Name = "unsupported"
	unsupported.FoliaSupported = false
	if err := ha.Register(newTestPlugin(unsupported)); !errors.Is(err, ErrUnsupportedInSync) {
		t.Fatalf("unsupported plugin registered: %v", err)
	}
	syncFallback := baseManifest()
	syncFallback.Name = "sync-fallback"
	syncFallback.RunUnsupportedInSync = true
	if err := ha.Register(newTestPlugin(syncFallback)); !errors.Is(err, ErrUnsupportedInSync) {
		t.Fatalf("sync fallback plugin registered: %v", err)
	}

	// Missing scheduler capability is rejected.
	noSched := baseManifest()
	noSched.Name = "no-sched"
	noSched.Capabilities = []string{CapabilityRegionEvents}
	noSched.GlobalServiceRole = ""
	noSched.GlobalActions = nil
	if err := hb.Register(newTestPlugin(noSched)); err != nil {
		t.Fatalf("register no-sched: %v", err)
	}
	noSchedTask := SchedulerTask{Plugin: "no-sched", DeliveryID: "task-no-cap", Name: "tick", Target: target}
	if _, err := hb.ScheduleRegionTask(ctx, noSchedTask); !errors.Is(err, ErrCapabilityMissing) {
		t.Fatalf("missing scheduler capability: %v", err)
	}

	// Handler panic is isolated and recorded as failed; retry is not replayed.
	pb.mu.Lock()
	pb.panicRegion = true
	pb.mu.Unlock()
	panicTask := SchedulerTask{Plugin: "test-plugin", DeliveryID: "task-panic", Name: "tick", Target: target}
	if _, err := hb.ScheduleRegionTask(ctx, panicTask); !errors.Is(err, ErrHandlerPanic) {
		t.Fatalf("panic error = %v", err)
	}
	before := pb.Count("region_task")
	if _, err := hb.ScheduleRegionTask(ctx, panicTask); !errors.Is(err, ErrDeliveryFailed) {
		t.Fatalf("failed delivery retry = %v", err)
	}
	if pb.Count("region_task") != before {
		t.Fatal("failed delivery re-executed handler")
	}
}
