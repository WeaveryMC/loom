package pluginhost

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestW7GlobalLeaderFencingAndFailClosed(t *testing.T) {
	ctx := context.Background()
	clock := &testClock{t: time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)}
	leaders := &FailingLeaderStore{LeaderStore: NewMemoryLeaderStore(clock.Now)}
	own := newFakeOwnership()
	ledger := NewMemoryDeliveryLedger()
	pa, pb := newTestPlugin(baseManifest()), newTestPlugin(baseManifest())
	ha := newHost(t, "node-a", own, ledger, leaders, pa)
	hb := newHost(t, "node-b", own, ledger, leaders, pb)

	lease, err := ha.AcquireGlobalLeadership(ctx, "test-global", 5*time.Second)
	if err != nil || lease.Node != "node-a" || lease.Term != 1 {
		t.Fatalf("A acquire: %+v %v", lease, err)
	}
	if _, err := hb.AcquireGlobalLeadership(ctx, "test-global", 5*time.Second); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("B acquire while A leader: %v", err)
	}
	req := GlobalRequest{Plugin: "test-plugin", DeliveryID: "global-1", Service: "test-global", Action: "global.action"}
	res, err := ha.HandleGlobal(ctx, req)
	if err != nil || res.Result != "global:global.action:term1" || pa.Count("global") != 1 {
		t.Fatalf("A global: %+v %v calls=%d", res, err, pa.Count("global"))
	}
	res, err = ha.HandleGlobal(ctx, req)
	if err != nil || !res.Duplicate || pa.Count("global") != 1 {
		t.Fatalf("global duplicate: %+v %v", res, err)
	}
	if _, err := hb.HandleGlobal(ctx, req); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("non-leader global accepted: %v", err)
	}

	clock.Advance(6 * time.Second)
	leaseB, err := hb.AcquireGlobalLeadership(ctx, "test-global", 5*time.Second)
	if err != nil || leaseB.Node != "node-b" || leaseB.Term != 2 {
		t.Fatalf("B acquire after expiry: %+v %v", leaseB, err)
	}
	oldReq := GlobalRequest{Plugin: "test-plugin", DeliveryID: "global-2", Service: "test-global", Action: "global.action"}
	if _, err := ha.HandleGlobal(ctx, oldReq); !errors.Is(err, ErrFenced) {
		t.Fatalf("old leader term not fenced: %v", err)
	}
	res, err = hb.HandleGlobal(ctx, oldReq)
	if err != nil || res.Result != "global:global.action:term2" || pb.Count("global") != 1 {
		t.Fatalf("new leader global: %+v %v", res, err)
	}
	errorReq := oldReq
	errorReq.DeliveryID = "global-3"
	errorReq.ExpectedTerm = 1
	if _, err := hb.HandleGlobal(ctx, errorReq); !errors.Is(err, ErrFenced) {
		t.Fatalf("stale expected term: %v", err)
	}

	// Leader store outage must fail closed; no local fallback executes the handler.
	leaders.Down = true
	outReq := oldReq
	outReq.DeliveryID = "global-4"
	if _, err := hb.HandleGlobal(ctx, outReq); !errors.Is(err, ErrLeaderUnavailable) {
		t.Fatalf("leader store down: %v", err)
	}
	if pb.Count("global") != 1 {
		t.Fatalf("handler ran during leader outage: %d", pb.Count("global"))
	}
	leaders.Down = false
	if res, err := hb.HandleGlobal(ctx, outReq); err != nil || res.Duplicate {
		t.Fatalf("post-outage global: %+v %v", res, err)
	}
	if pb.Count("global") != 2 {
		t.Fatalf("post-outage handler count = %d", pb.Count("global"))
	}

	// Router follows the current leader; a non-global service/role is rejected.
	router := NewRouter(own, leaders, ha, hb)
	routeReq := oldReq
	routeReq.DeliveryID = "global-5"
	if res, err := router.DispatchGlobal(ctx, "test-global", routeReq); err != nil || res.Duplicate {
		t.Fatalf("router global: %+v %v", res, err)
	}
	wrong := routeReq
	wrong.Service = "other-global"
	wrong.DeliveryID = "global-6"
	if _, err := hb.HandleGlobal(ctx, wrong); !errors.Is(err, ErrNotGlobalRole) {
		t.Fatalf("wrong global role: %v", err)
	}
	if _, err := ha.AcquireGlobalLeadership(ctx, "missing-service", time.Second); !errors.Is(err, ErrNotGlobalRole) {
		t.Fatalf("unknown service acquire: %v", err)
	}
}
