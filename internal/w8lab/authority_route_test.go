package w8lab

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

func callAuthorityHandle(t *testing.T, srv *AuthorityServer, op string, params any, out any) error {
	t.Helper()
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	res, err := srv.Handle(context.Background(), RPCRequest{Op: op, OpID: fmt.Sprintf("t225-%s-%d-%d", op, time.Now().UnixNano(), atomic.AddUint64(&t225OpSeq, 1)), Params: raw})
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	buf, err := json.Marshal(res)
	if err != nil {
		return err
	}
	return json.Unmarshal(buf, out)
}

func createLabUnit(t *testing.T, srv *AuthorityServer, unitID, owner string, plan unitauthority.UnitPlan) {
	t.Helper()
	plan.UnitID = unitID
	plan.World = "w8-lab"
	plan.Owner = owner
	plan.Players = nil
	plan.Entities = nil
	now := time.Now().UTC()
	params := map[string]any{
		"unit_id": unitID, "world": "w8-lab", "owner": owner,
		"core_regions": regionPairsForTest(plan.CoreRegions), "halo_regions": regionPairsForTest(plan.HaloRegions),
		"baseline": map[string]any{
			"source": plan.HBaseline.Source, "epoch": plan.HBaseline.Epoch, "sequence": plan.HBaseline.Sequence,
			"checksum": plan.HBaseline.Checksum, "snapshot_ref": plan.HBaseline.SnapshotRef,
			"max_staleness_ms": plan.HBaseline.MaxStaleness.Milliseconds(), "acquired_at_ms": now.UnixMilli(), "available": true,
		},
	}
	var unit unitauthority.Unit
	if err := callAuthorityHandle(t, srv, "create_unit", params, &unit); err != nil {
		t.Fatalf("create_unit %s: %v", unitID, err)
	}
}

func regionPairsForTest(regions []unitauthority.Region) [][]int {
	out := make([][]int, 0, len(regions))
	for _, r := range regions {
		out = append(out, []int{r.X, r.Z})
	}
	return out
}

func routeForTest(t *testing.T, srv *AuthorityServer, unitID string) unitroute.RouteEntry {
	t.Helper()
	var entry unitroute.RouteEntry
	if err := callAuthorityHandle(t, srv, "route_entry", map[string]any{"unit_id": unitID}, &entry); err != nil {
		t.Fatalf("route_entry %s: %v", unitID, err)
	}
	return entry
}

func acquireForTest(t *testing.T, srv *AuthorityServer, unitID, node string, ttlMS int64) {
	t.Helper()
	var lease unitauthority.Lease
	if err := callAuthorityHandle(t, srv, "acquire_lease", map[string]any{"unit_id": unitID, "node": node, "ttl_ms": ttlMS}, &lease); err != nil {
		t.Fatalf("acquire_lease %s: %v", unitID, err)
	}
}

// TestAuthorityRouteOutlivesFiveSecondCacheWindow is the t225 regression: a
// valid 5m W1 lease must keep route_entry active beyond the historical 5s W2
// lease cache window; a truly expired lease must fail closed; takeover must
// invalidate the old owner; reopening the authority must rebuild from W1.
func TestAuthorityRouteOutlivesFiveSecondCacheWindow(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "authority")
	opts := AuthorityOptions{Dir: dir, Seed: []byte("w8-lab-seed-v1"), WorldID: "w8-lab", LeaseTTL: 5 * time.Minute}
	srv, err := OpenAuthority(opts)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = srv.Close()
		}
	}()
	now := time.Now().UTC()
	p1, p2 := unitauthority.FixedPlans(now)
	createLabUnit(t, srv, "U1", "node-a", p1)
	createLabUnit(t, srv, "U2", "node-b", p2)
	acquireForTest(t, srv, "U1", "node-a", 300_000)
	acquireForTest(t, srv, "U2", "node-b", 1_000)
	if e := routeForTest(t, srv, "U1"); e.State != unitroute.RouteActive || !e.Ready {
		t.Fatalf("initial U1 route: %+v", e)
	}
	if e := routeForTest(t, srv, "U2"); e.State != unitroute.RouteActive || !e.Ready {
		t.Fatalf("initial U2 route: %+v", e)
	}
	time.Sleep(1500 * time.Millisecond)
	if e := routeForTest(t, srv, "U2"); e.State == unitroute.RouteActive || e.Ready {
		t.Fatalf("expired U2 lease still routed: %+v", e)
	}
	if e := routeForTest(t, srv, "U1"); e.State != unitroute.RouteActive || !e.Ready {
		t.Fatalf("U1 route after 1.5s: %+v", e)
	}
	time.Sleep(4500 * time.Millisecond) // total >5s historical cache window
	if e := routeForTest(t, srv, "U1"); e.State != unitroute.RouteActive || !e.Ready {
		t.Fatalf("U1 route after >5s valid lease: %+v", e)
	}
	// Expired U2 lease fail-closed, then takeover to node-a and new lease.
	var unit unitauthority.Unit
	if err := callAuthorityHandle(t, srv, "get_unit", map[string]any{"unit_id": "U2"}, &unit); err != nil {
		t.Fatalf("get_unit U2: %v", err)
	}
	var sealed unitauthority.Unit
	if err := callAuthorityHandle(t, srv, "seal_boundary", map[string]any{"unit_id": "U2", "caller": "authority", "epoch": unit.OwnershipEpoch, "seq": 1, "checksum": "t225-boundary"}, &sealed); err != nil {
		t.Fatalf("seal_boundary U2: %v", err)
	}
	var taken unitauthority.Unit
	if err := callAuthorityHandle(t, srv, "force_takeover", map[string]any{"unit_id": "U2", "target": "node-a", "expected_epoch": unit.OwnershipEpoch, "required_seq": sealed.SealedSeq, "required_checksum": sealed.SealedChecksum, "target_caught_up_seq": sealed.SealedSeq, "target_caught_up_checksum": sealed.SealedChecksum}, &taken); err != nil {
		t.Fatalf("force_takeover U2: %v", err)
	}
	if taken.Owner != "node-a" || taken.OwnershipEpoch != unit.OwnershipEpoch+1 {
		t.Fatalf("takeover unit: %+v", taken)
	}
	if e := routeForTest(t, srv, "U2"); e.State == unitroute.RouteActive || e.Ready {
		t.Fatalf("old/empty owner route active after takeover: %+v", e)
	}
	acquireForTest(t, srv, "U2", "node-a", 300_000)
	if e := routeForTest(t, srv, "U2"); e.State != unitroute.RouteActive || !e.Ready || e.OwnerNode != "node-a" || e.OwnershipEpoch != taken.OwnershipEpoch {
		t.Fatalf("U2 route after takeover: %+v", e)
	}
	// Restart/reopen the authority: route_entry must rebuild from the live W1 lease.
	if err := srv.Close(); err != nil {
		t.Fatal(err)
	}
	closed = true
	srv2, err := OpenAuthority(opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv2.Close() }()
	if e := routeForTest(t, srv2, "U1"); e.State != unitroute.RouteActive || !e.Ready {
		t.Fatalf("U1 route after restart: %+v", e)
	}
	if e := routeForTest(t, srv2, "U2"); e.State != unitroute.RouteActive || e.OwnerNode != "node-a" {
		t.Fatalf("U2 route after restart: %+v", e)
	}
}

var t225OpSeq uint64

// TestAuthorityConcurrentRenewAndRoute is the T226-F2 regression: concurrent
// acquire/renew lease mutations and route_entry/prepareRoute lookups must not
// invalidate a freshly renewed lease or strand route_entry in lease_missing.
func TestAuthorityConcurrentRenewAndRoute(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "authority")
	srv, err := OpenAuthority(AuthorityOptions{Dir: dir, Seed: []byte("w8-lab-seed-v1"), WorldID: "w8-lab", LeaseTTL: 5 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Close() }()
	p1, _ := unitauthority.FixedPlans(time.Now().UTC())
	createLabUnit(t, srv, "U1", "node-a", p1)
	acquireForTest(t, srv, "U1", "node-a", 300_000)
	var view struct {
		LeaseID string `json:"lease_id"`
		Owner   string `json:"owner"`
	}
	if err := callAuthorityHandle(t, srv, "get_lease", map[string]any{"unit_id": "U1"}, &view); err != nil {
		t.Fatal(err)
	}
	if view.LeaseID == "" || view.Owner != "node-a" {
		t.Fatalf("lease view: %+v", view)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 120)
	for i := 0; i < 30; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			var e unitroute.RouteEntry
			if err := callAuthorityHandle(t, srv, "route_entry", map[string]any{"unit_id": "U1"}, &e); err != nil {
				errs <- err
				return
			}
			if e.State != unitroute.RouteActive || !e.Ready {
				errs <- fmt.Errorf("route not active: %+v", e)
			}
		}()
		go func() {
			defer wg.Done()
			var renewed unitauthority.Lease
			if err := callAuthorityHandle(t, srv, "renew_lease", map[string]any{"lease_id": view.LeaseID, "node": view.Owner, "ttl_ms": 300_000}, &renewed); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if e := routeForTest(t, srv, "U1"); e.State != unitroute.RouteActive || !e.Ready {
		t.Fatalf("route after concurrent renewals: %+v", e)
	}
}
