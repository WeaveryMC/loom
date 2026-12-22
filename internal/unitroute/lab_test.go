package unitroute

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

type testClock struct{ t time.Time }

func (c *testClock) Now() time.Time          { return c.t }
func (c *testClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

var errTestDown = errors.New("test authority down")

type toggleAuthority struct {
	*unitauthority.Store
	down bool
}

func (a *toggleAuthority) GetUnit(id string) (unitauthority.Unit, error) {
	if a.down {
		return unitauthority.Unit{}, errTestDown
	}
	return a.Store.GetUnit(id)
}
func (a *toggleAuthority) ListUnits() ([]unitauthority.Unit, error) {
	if a.down {
		return nil, errTestDown
	}
	return a.Store.ListUnits()
}
func (a *toggleAuthority) GetKeySet() (unitauthority.AuthorityKeySet, error) {
	if a.down {
		return unitauthority.AuthorityKeySet{}, errTestDown
	}
	return a.Store.GetKeySet()
}
func (a *toggleAuthority) GetEvents(after uint64) ([]unitauthority.AuthorityEvent, error) {
	if a.down {
		return nil, errTestDown
	}
	return a.Store.GetEvents(after)
}
func (a *toggleAuthority) GetAuthorityHead() (uint64, error) {
	if a.down {
		return 0, errTestDown
	}
	return a.Store.GetAuthorityHead()
}
func (a *toggleAuthority) ValidateLease(leaseID, node string) (unitauthority.Lease, error) {
	if a.down {
		return unitauthority.Lease{}, errTestDown
	}
	return a.Store.ValidateLease(leaseID, node)
}
func (a *toggleAuthority) AcquireUnitLease(caller, opID, unitID, node string, ttl time.Duration) (unitauthority.Lease, error) {
	if a.down {
		return unitauthority.Lease{}, errTestDown
	}
	return a.Store.AcquireUnitLease(caller, opID, unitID, node, ttl)
}
func (a *toggleAuthority) RenewUnitLease(caller, opID, leaseID, node string, ttl time.Duration) (unitauthority.Lease, error) {
	if a.down {
		return unitauthority.Lease{}, errTestDown
	}
	return a.Store.RenewUnitLease(caller, opID, leaseID, node, ttl)
}
func (a *toggleAuthority) ReleaseUnitLease(caller, opID, leaseID, node string) (unitauthority.Lease, error) {
	if a.down {
		return unitauthority.Lease{}, errTestDown
	}
	return a.Store.ReleaseUnitLease(caller, opID, leaseID, node)
}
func (a *toggleAuthority) RevokeUnitLease(caller, opID, leaseID string) (unitauthority.Lease, error) {
	if a.down {
		return unitauthority.Lease{}, errTestDown
	}
	return a.Store.RevokeUnitLease(caller, opID, leaseID)
}
func (a *toggleAuthority) AuthorizeUnitWrite(unitID, node string, epoch uint64, leaseID string) error {
	if a.down {
		return errTestDown
	}
	return a.Store.AuthorizeUnitWrite(unitID, node, epoch, leaseID)
}
func (a *toggleAuthority) CreateUnit(caller, opID string, p unitauthority.UnitPlan) (unitauthority.Unit, error) {
	if a.down {
		return unitauthority.Unit{}, errTestDown
	}
	return a.Store.CreateUnit(caller, opID, p)
}
func (a *toggleAuthority) WatchOwnership(ctx context.Context, after uint64, poll time.Duration) (<-chan unitauthority.AuthorityEvent, error) {
	if a.down {
		return nil, errTestDown
	}
	return a.Store.WatchOwnership(ctx, after, poll)
}

type rootPin struct {
	RootKeyID    string `json:"root_key_id"`
	PublicKeyHex string `json:"public_key_hex"`
}

type lab struct {
	t         *testing.T
	clock     *testClock
	dir       string
	store     *unitauthority.Store
	toggled   *toggleAuthority
	auth      Authority
	pin       rootPin
	readiness *ReadinessRegistry
	health    *NodeHealthRegistry
	leases    *LeaseCache
	routes    *RouteCache
	scheduler *Scheduler
	cfg       Config
}

func newLab(t *testing.T) *lab {
	t.Helper()
	c := &testClock{t: time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)}
	dir := t.TempDir()
	store, err := unitauthority.Open(dir, []byte("w2-test-seed"), unitauthority.Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	store.SetClock(c.Now)
	if err := store.Recover(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "authority-root-public.json"))
	if err != nil {
		t.Fatal(err)
	}
	var pin rootPin
	if err := json.Unmarshal(raw, &pin); err != nil {
		t.Fatal(err)
	}
	toggle := &toggleAuthority{Store: store}
	cfg := Config{Now: c.Now, RouteTTL: 5 * time.Second, CacheTTL: 5 * time.Second, ReadinessTTL: 2 * time.Second,
		PinnedRootID: pin.RootKeyID, PinnedRootPublicHex: pin.PublicKeyHex, PollInterval: 10 * time.Millisecond}
	readiness := NewReadinessRegistry(c.Now, cfg.ReadinessTTL)
	health := NewNodeHealthRegistry(c.Now, cfg.ReadinessTTL)
	leases := NewLeaseCache(toggle, pin.RootKeyID, pin.PublicKeyHex, c.Now, cfg.CacheTTL)
	routes := NewRouteCache(toggle, leases, readiness, health, cfg)
	sched := NewScheduler(toggle, health, []NodeSpec{{ID: "node-a", Capacity: 2}, {ID: "node-b", Capacity: 2}}, c.Now)
	l := &lab{t: t, clock: c, dir: dir, store: store, toggled: toggle, auth: toggle, pin: pin,
		readiness: readiness, health: health, leases: leases, routes: routes, scheduler: sched, cfg: cfg}
	t.Cleanup(func() { routes.StopWatch(); _ = store.Close() })
	return l
}

func (l *lab) planU1() unitauthority.UnitPlan {
	u1, _ := unitauthority.FixedPlans(l.clock.Now())
	return u1
}
func (l *lab) planU2() unitauthority.UnitPlan {
	_, u2 := unitauthority.FixedPlans(l.clock.Now())
	return u2
}

func (l *lab) planAt(unitID string, core unitauthority.Region, owner string) unitauthority.UnitPlan {
	base := l.planU1()
	base.UnitID = unitID
	base.Owner = owner
	base.CoreRegions = []unitauthority.Region{core}
	base.HaloRegions = nil
	for x := core.X - 1; x <= core.X+1; x++ {
		for z := core.Z - 1; z <= core.Z+1; z++ {
			base.HaloRegions = append(base.HaloRegions, unitauthority.Region{X: x, Z: z})
		}
	}
	base.Players = nil
	base.Entities = nil
	base.HBaseline.Source = "authority-snapshot:" + unitID + ":1"
	base.HBaseline.SnapshotRef = "snapshot://" + unitID + "/halo/v1"
	return base
}

func (l *lab) createUnit(plan unitauthority.UnitPlan, op string) unitauthority.Unit {
	l.t.Helper()
	u, err := l.store.CreateUnit("authority", op, plan)
	if err != nil {
		l.t.Fatal(err)
	}
	return u
}

func (l *lab) bootstrap(unit, owner string) {
	l.t.Helper()
	if _, err := l.store.BootstrapUnit("authority", "boot-"+unit, unit, owner); err != nil {
		l.t.Fatal(err)
	}
}

func (l *lab) setupU1() {
	l.t.Helper()
	p := l.planU1()
	p.Owner = "node-a"
	l.createUnit(p, "create-U1")
	l.bootstrap("U1", "node-a")
	for _, player := range []string{unitauthority.Player1, unitauthority.Player2} {
		if _, err := l.store.AcquirePlayer("node-a", "acq-"+player, "U1", "node-a", player); err != nil {
			l.t.Fatal(err)
		}
	}
	if _, err := l.store.BindEntity("node-a", "bind-E1", "U1", "node-a", "E1"); err != nil {
		l.t.Fatal(err)
	}
	l.health.Set("node-a", true)
	_ = l.readiness.Set("U1", "node-a", 1, Readiness{TickReady: true, DataReady: true, SubscriptionReady: true, GlobalWorldDataReady: true})
}

func (l *lab) setupU2() {
	l.t.Helper()
	p := l.planU2()
	p.Owner = "node-b"
	l.createUnit(p, "create-U2")
	l.bootstrap("U2", "node-b")
	if _, err := l.store.AcquirePlayer("node-b", "acq-P3", "U2", "node-b", unitauthority.Player3); err != nil {
		l.t.Fatal(err)
	}
	l.health.Set("node-b", true)
	_ = l.readiness.Set("U2", "node-b", 1, Readiness{TickReady: true, DataReady: true, SubscriptionReady: true, GlobalWorldDataReady: true})
}

func (l *lab) acquireLeases() (unitauthority.Lease, unitauthority.Lease) {
	l.t.Helper()
	l1, err := l.leases.ForwardAcquire("node-a", "lease-u1", "U1", "node-a", 30*time.Second)
	if err != nil {
		l.t.Fatal(err)
	}
	l2, err := l.leases.ForwardAcquire("node-b", "lease-u2", "U2", "node-b", 30*time.Second)
	if err != nil {
		l.t.Fatal(err)
	}
	return l1, l2
}

func (l *lab) setupActive() (unitauthority.Lease, unitauthority.Lease) {
	l.t.Helper()
	l.setupU1()
	l.setupU2()
	if err := l.routes.Recover(context.Background()); err != nil {
		l.t.Fatal(err)
	}
	l1, l2 := l.acquireLeases()
	if err := l.routes.Refresh(); err != nil {
		l.t.Fatal(err)
	}
	return l1, l2
}

func (l *lab) activeEntry(unitID string) RouteEntry {
	l.t.Helper()
	e, err := l.routes.LookupUnit(unitID, nil)
	if err != nil {
		l.t.Fatalf("lookup %s: %v (entry %+v)", unitID, err, e)
	}
	if e.State != RouteActive || !e.Ready {
		l.t.Fatalf("route %s not active: %+v", unitID, e)
	}
	return e
}

func (l *lab) setAllReady(unit, owner string, epoch uint64, ready bool) {
	l.t.Helper()
	_ = l.readiness.Set(unit, owner, epoch, Readiness{TickReady: ready, DataReady: ready, SubscriptionReady: ready, GlobalWorldDataReady: ready})
}
