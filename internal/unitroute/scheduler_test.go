package unitroute

import (
	"errors"
	"testing"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func TestW2G6SchedulerPlacementIdempotencyOverlapAndProjection(t *testing.T) {
	l := newLab(t)
	l.health.Set("node-a", true)
	l.health.Set("node-b", true)
	p1 := l.planU1()
	p1.Owner = "node-a"
	res1, err := l.scheduler.ProposePlacement(PlacementRequest{RequestID: "req-u1", Plan: p1})
	if err != nil {
		t.Fatal(err)
	}
	if res1.Action != "planned" || res1.Unit.State != unitauthority.StatePlanned || res1.Target != "node-a" {
		t.Fatalf("bad placement proposal: %+v", res1)
	}
	if res1.Unit.UnitID != "U1" || res1.PlacementGeneration != 1 {
		t.Fatalf("unexpected planned unit: %+v", res1.Unit)
	}
	again, err := l.scheduler.ProposePlacement(PlacementRequest{RequestID: "req-u1", Plan: p1})
	if err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	if again.Unit.UnitID != res1.Unit.UnitID || again.Unit.AuthorityVersion != res1.Unit.AuthorityVersion || again.Unit.State != unitauthority.StatePlanned {
		t.Fatalf("replay changed proposal: %+v vs %+v", again, res1)
	}
	p2 := l.planU2()
	if _, err := l.scheduler.ProposePlacement(PlacementRequest{RequestID: "req-u1", Plan: p2}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("request id reuse with different plan: %v", err)
	}

	// T/H overlap (including same owner) is rejected before CreateUnit.
	overlapping := p1
	overlapping.UnitID = "U3"
	if _, err := l.scheduler.ProposePlacement(PlacementRequest{RequestID: "req-overlap", Plan: overlapping}); !errors.Is(err, unitauthority.ErrOverlap) {
		t.Fatalf("overlap not rejected: %v", err)
	}
	foundReject := false
	for _, ev := range l.scheduler.Events() {
		if ev.Kind == "scheduler" && ev.Action == "rejected" && ev.UnitID == "U3" && ev.Reason == "T/H overlap" {
			foundReject = true
		}
	}
	if !foundReject {
		t.Fatalf("missing overlap rejection event: %+v", l.scheduler.Events())
	}

	p2.Owner = "node-b"
	if _, err := l.scheduler.ProposePlacement(PlacementRequest{RequestID: "req-u2", Plan: p2}); err != nil {
		t.Fatal(err)
	}
	// Planned units are projected but not served; scheduler did not activate them.
	if err := l.routes.Recover(t.Context()); err != nil {
		t.Fatal(err)
	}
	if e, ok := l.routes.Entry("U1"); !ok || e.State != RoutePlanned || e.Ready {
		t.Fatalf("planned U1 route: %+v", e)
	}
	if _, err := l.routes.LookupUnit("U1", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("scheduler-planned U1 served: %v", err)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RoutePlanned {
		t.Fatalf("planned U2 route: %+v", e)
	}
	u, err := l.store.GetUnit("U1")
	if err != nil {
		t.Fatal(err)
	}
	if u.State != unitauthority.StatePlanned || u.Owner != "node-a" || u.OwnershipEpoch != 0 {
		t.Fatalf("scheduler mutated ownership: %+v", u)
	}
}

func TestW2G6SchedulerCapacityAndMigrationProposal(t *testing.T) {
	l := newLab(t)
	l.health.Set("node-a", true)
	l.health.Set("node-b", true)
	capSched := NewScheduler(l.auth, l.health, []NodeSpec{{ID: "node-a", Capacity: 1}, {ID: "node-b", Capacity: 1}}, l.clock.Now)
	p1 := l.planU1()
	p1.Owner = "node-a"
	if _, err := capSched.ProposePlacement(PlacementRequest{RequestID: "cap-u1", Plan: p1}); err != nil {
		t.Fatal(err)
	}
	p3 := l.planAt("U3", unitauthority.Region{X: 200, Z: 200}, "node-a")
	if _, err := capSched.ProposePlacement(PlacementRequest{RequestID: "cap-u3", Plan: p3}); !errors.Is(err, ErrNoCapacity) {
		t.Fatalf("capacity not enforced: %v", err)
	}
	p3.Owner = "node-b"
	if _, err := capSched.ProposePlacement(PlacementRequest{RequestID: "cap-u3b", Plan: p3}); err != nil {
		t.Fatal(err)
	}

	// Migration is advisory only; authority ownership/state remains unchanged.
	mig, err := l.scheduler.ProposeMigration(MigrationRequest{RequestID: "mig-u1", UnitID: "U1", Target: "node-b"})
	if err != nil {
		t.Fatal(err)
	}
	if mig.FromNode != "node-a" || mig.Target != "node-b" || mig.Action != "propose_migration" {
		t.Fatalf("bad migration proposal: %+v", mig)
	}
	mig2, err := l.scheduler.ProposeMigration(MigrationRequest{RequestID: "mig-u1", UnitID: "U1", Target: "node-b"})
	if err != nil || mig2 != mig {
		t.Fatalf("migration replay: %+v %v", mig2, err)
	}
	u, err := l.store.GetUnit("U1")
	if err != nil {
		t.Fatal(err)
	}
	if u.Owner != "node-a" || u.State != unitauthority.StatePlanned || u.OwnershipEpoch != 0 {
		t.Fatalf("migration proposal mutated authority: %+v", u)
	}
}
