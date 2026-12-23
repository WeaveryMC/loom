package w6entry

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

type fakeReadinessSources struct {
	unitID, node, owner            string
	epoch, auth                    uint64
	now                            func() time.Time
	observed                       time.Time
	ttl                            time.Duration
	tick, data, sub, lease, health bool
}

func (f *fakeReadinessSources) sample() ReadinessSample {
	observed := f.now()
	if !f.observed.IsZero() {
		observed = f.observed
	}
	return ReadinessSample{UnitID: f.unitID, NodeID: f.node, OwnerNode: f.owner, OwnershipEpoch: f.epoch, AuthorityVersion: f.auth, Source: "test-source", ObservedAt: observed, TTL: f.ttl}
}
func (f *fakeReadinessSources) UnitTickReady(string) (ReadinessSample, error) {
	s := f.sample()
	s.Ready = f.tick
	return s, nil
}
func (f *fakeReadinessSources) UnitDataReady(string) (ReadinessSample, error) {
	s := f.sample()
	s.Ready = f.data
	return s, nil
}
func (f *fakeReadinessSources) UnitSubscriptionReady(string) (ReadinessSample, error) {
	s := f.sample()
	s.Ready = f.sub
	return s, nil
}
func (f *fakeReadinessSources) ValidateUnitLease(string, string) (ReadinessSample, error) {
	s := f.sample()
	s.Ready = f.lease
	return s, nil
}
func (f *fakeReadinessSources) NodeHealth(string) (ReadinessSample, error) {
	s := f.sample()
	s.Ready = f.health
	return s, nil
}

func TestW6ReadinessManagerUsesProvidersAndFailsClosed(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	unit := unitauthority.Unit{UnitID: "U1", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive}
	reg := unitroute.NewReadinessRegistry(clock.Now, 2*time.Second)
	healthReg := unitroute.NewNodeHealthRegistry(clock.Now, 2*time.Second)
	src := &fakeReadinessSources{unitID: "U1", node: "node-a", owner: "node-a", epoch: 1, auth: 10, now: clock.Now, ttl: time.Second, tick: true, data: true, sub: true, lease: true, health: true}
	g, err := NewLabGlobalData(PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}, clock.Now())
	g.Now = clock.Now
	if err != nil {
		t.Fatal(err)
	}
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()})
	m := &ReadinessManager{Units: &fakeUnits{Units: []unitauthority.Unit{unit}}, Tick: src, Data: src, Subscription: src, Global: g, Health: src, Lease: src, Registry: reg, HealthRegistry: healthReg, Now: clock.Now}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, ok := reg.Get("U1", "node-a", 1)
	if !ok || !r.AllReady() || !healthReg.Healthy("node-a") {
		t.Fatalf("all-ready refresh: %+v ok=%v health=%v", r, ok, healthReg.Healthy("node-a"))
	}
	src.sub = false
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, _ = reg.Get("U1", "node-a", 1)
	if r.SubscriptionReady || !r.TickReady {
		t.Fatalf("subscription false not isolated: %+v", r)
	}
	src.sub = true
	src.observed = clock.Now().Add(-3 * time.Second)
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, ok = reg.Get("U1", "node-a", 1)
	if ok && r.AllReady() {
		t.Fatalf("stale sources accepted: %+v", r)
	}
	src.observed = time.Time{}
	src.epoch = 2
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, ok = reg.Get("U1", "node-a", 1)
	if ok && r.AllReady() {
		t.Fatalf("stale epoch sources accepted: %+v", r)
	}
	src.epoch = 1
	src.lease = false
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if healthReg.Healthy("node-a") {
		t.Fatal("lease failure must make node unavailable")
	}
	src.lease = true
	src.health = false
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if healthReg.Healthy("node-a") {
		t.Fatal("node health failure accepted")
	}
	src.health = true
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli(), Pending: 1})
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, _ = reg.Get("U1", "node-a", 1)
	if r.GlobalWorldDataReady {
		t.Fatalf("global pending accepted: %+v", r)
	}
	for name, mutate := range map[string]func(*GlobalWorldDataStatus){
		"lease_expired":        func(s *GlobalWorldDataStatus) { s.LeaseExpiresAtMs = 1 },
		"last_success_old":     func(s *GlobalWorldDataStatus) { s.LastSuccessMs = 1 },
		"last_success_missing": func(s *GlobalWorldDataStatus) { s.LastSuccessMs = 0 },
	} {
		s := GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()}
		mutate(&s)
		g.SetStatus(s)
		if err := m.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		r, _ = reg.Get("U1", "node-a", 1)
		if r.GlobalWorldDataReady {
			t.Fatalf("%s global accepted: %+v", name, r)
		}
	}
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()})
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, ok = reg.Get("U1", "node-a", 1)
	if !ok || !r.AllReady() || !healthReg.Healthy("node-a") {
		t.Fatalf("recovery refresh: %+v ok=%v", r, ok)
	}
}

type multiUnitReadinessSources struct {
	units  map[string]unitauthority.Unit
	lease  map[string]bool
	health map[string]bool
	now    func() time.Time
}

func (f *multiUnitReadinessSources) sample(unitID string, ready bool) ReadinessSample {
	u := f.units[unitID]
	return ReadinessSample{UnitID: u.UnitID, NodeID: u.Owner, World: u.World, OwnerNode: u.Owner, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion, Source: "multi-source", ObservedAt: f.now(), TTL: time.Second, Ready: ready}
}
func (f *multiUnitReadinessSources) UnitTickReady(unitID string) (ReadinessSample, error) {
	return f.sample(unitID, true), nil
}
func (f *multiUnitReadinessSources) UnitDataReady(unitID string) (ReadinessSample, error) {
	return f.sample(unitID, true), nil
}
func (f *multiUnitReadinessSources) UnitSubscriptionReady(unitID string) (ReadinessSample, error) {
	return f.sample(unitID, true), nil
}
func (f *multiUnitReadinessSources) ValidateUnitLease(unitID, node string) (ReadinessSample, error) {
	return f.sample(unitID, f.lease[unitID]), nil
}
func (f *multiUnitReadinessSources) NodeHealth(node string) (ReadinessSample, error) {
	return ReadinessSample{NodeID: node, Source: "multi-health", ObservedAt: f.now(), TTL: time.Second, Ready: f.health[node]}, nil
}

func TestW6ReadinessManagerSameOwnerMultiUnitAggregation(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	u1 := unitauthority.Unit{UnitID: "U1", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive}
	u2 := unitauthority.Unit{UnitID: "U2", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 11, State: unitauthority.StateActive}
	g, err := NewLabGlobalData(PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}, clock.Now())
	g.Now = clock.Now
	if err != nil {
		t.Fatal(err)
	}
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli(), Pending: 0, Redirty: 0, Unconfirmed: 0})
	for _, order := range [][]string{{"U1", "U2"}, {"U2", "U1"}} {
		units := []unitauthority.Unit{}
		for _, id := range order {
			if id == "U1" {
				units = append(units, u1)
			} else {
				units = append(units, u2)
			}
		}
		reg := unitroute.NewReadinessRegistry(clock.Now, 2*time.Second)
		healthReg := unitroute.NewNodeHealthRegistry(clock.Now, 2*time.Second)
		src := &multiUnitReadinessSources{units: map[string]unitauthority.Unit{"U1": u1, "U2": u2}, lease: map[string]bool{"U1": false, "U2": true}, health: map[string]bool{"node-a": true}, now: clock.Now}
		m := &ReadinessManager{Units: &fakeUnits{Units: units}, Tick: src, Data: src, Subscription: src, Global: g, Health: src, Lease: src, Registry: reg, HealthRegistry: healthReg, Now: clock.Now}
		if err := m.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		if healthReg.Healthy("node-a") {
			t.Fatalf("order %v: node healthy while U1 lease invalid", order)
		}
		if r, ok := reg.Get("U1", "node-a", 1); !ok || r.AllReady() {
			t.Fatalf("order %v: U1 lease-invalid readiness: %+v ok=%v", order, r, ok)
		}
		if _, ok := reg.Get("U2", "node-a", 1); !ok {
			t.Fatalf("order %v: U2 missing", order)
		}
		// U2's own readiness is valid, but shared node health must keep routing unavailable.
		if healthReg.Healthy("node-a") {
			t.Fatalf("order %v: health should be false", order)
		}
		src.lease["U1"] = true
		if err := m.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		if !healthReg.Healthy("node-a") {
			t.Fatalf("order %v: health did not recover", order)
		}
		for _, id := range []string{"U1", "U2"} {
			if r, ok := reg.Get(id, "node-a", 1); !ok || !r.AllReady() {
				t.Fatalf("order %v: %s not ready after recovery: %+v ok=%v", order, id, r, ok)
			}
		}
		src.lease["U2"] = false
		if err := m.Refresh(context.Background()); err != nil {
			t.Fatal(err)
		}
		if healthReg.Healthy("node-a") {
			t.Fatalf("order %v: mixed U2 failure not reflected in node health", order)
		}
	}
}

func TestW6ReadinessManagerClearsRemovedUnitsAndOwnersAndReAdds(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	u1 := unitauthority.Unit{UnitID: "U1", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive}
	u2 := unitauthority.Unit{UnitID: "U2", World: "world", Owner: "node-b", OwnershipEpoch: 1, AuthorityVersion: 11, State: unitauthority.StateActive}
	reg := unitroute.NewReadinessRegistry(clock.Now, 2*time.Second)
	healthReg := unitroute.NewNodeHealthRegistry(clock.Now, 2*time.Second)
	src := &multiUnitReadinessSources{units: map[string]unitauthority.Unit{"U1": u1, "U2": u2}, lease: map[string]bool{"U1": true, "U2": true}, health: map[string]bool{"node-a": true, "node-b": true}, now: clock.Now}
	g, err := NewLabGlobalData(PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	g.Now = clock.Now
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()})
	units := &fakeUnits{Units: []unitauthority.Unit{u1, u2}}
	m := &ReadinessManager{Units: units, Tick: src, Data: src, Subscription: src, Global: g, Health: src, Lease: src, Registry: reg, HealthRegistry: healthReg, Now: clock.Now}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !healthReg.Healthy("node-a") || !healthReg.Healthy("node-b") {
		t.Fatal("initial owners not healthy")
	}
	// Remove U2/node-b: stale unit registry and node health must be cleared.
	units.Units = []unitauthority.Unit{u1}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := reg.Get("U2", "node-b", 1); ok {
		t.Fatal("removed U2 readiness not cleared")
	}
	if healthReg.Healthy("node-b") {
		t.Fatal("removed node-b health not cleared")
	}
	if r, ok := reg.Get("U1", "node-a", 1); !ok || !r.AllReady() || !healthReg.Healthy("node-a") {
		t.Fatalf("U1 affected by U2 removal: %+v ok=%v", r, ok)
	}
	// Re-add U2: it must become ready again (no stale seen-state suppression).
	units.Units = []unitauthority.Unit{u1, u2}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r, ok := reg.Get("U2", "node-b", 1); !ok || !r.AllReady() || !healthReg.Healthy("node-b") {
		t.Fatalf("re-added U2 not ready: %+v ok=%v", r, ok)
	}
	// Remove all: every remembered unit/owner entry is cleared.
	units.Units = nil
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"U1", "U2"} {
		if _, ok := reg.Get(id, "node-a", 1); ok {
			if _, ok2 := reg.Get(id, "node-b", 1); ok2 || id == "U1" {
				t.Fatalf("removed %s still registered", id)
			}
		}
	}
	if healthReg.Healthy("node-a") || healthReg.Healthy("node-b") {
		t.Fatal("owner health not cleared after all units removed")
	}
}

func TestW6ReadinessManagerConcurrentRefresh(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	unit := unitauthority.Unit{UnitID: "U1", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive}
	reg := unitroute.NewReadinessRegistry(clock.Now, 2*time.Second)
	healthReg := unitroute.NewNodeHealthRegistry(clock.Now, 2*time.Second)
	src := &fakeReadinessSources{unitID: "U1", node: "node-a", owner: "node-a", epoch: 1, auth: 10, now: clock.Now, ttl: time.Second, tick: true, data: true, sub: true, lease: true, health: true}
	g, err := NewLabGlobalData(PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}, clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	g.Now = clock.Now
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()})
	m := &ReadinessManager{Units: &fakeUnits{Units: []unitauthority.Unit{unit}}, Tick: src, Data: src, Subscription: src, Global: g, Health: src, Lease: src, Registry: reg, HealthRegistry: healthReg, Now: clock.Now}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := m.Refresh(context.Background()); err != nil {
				t.Errorf("concurrent refresh: %v", err)
			}
		}()
	}
	wg.Wait()
	if r, ok := reg.Get("U1", "node-a", 1); !ok || !r.AllReady() || !healthReg.Healthy("node-a") {
		t.Fatalf("concurrent final state: %+v ok=%v health=%v", r, ok, healthReg.Healthy("node-a"))
	}
}

func TestW6ReadinessManagerRejectsMissingIdentityAndBadFreshness(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	unit := unitauthority.Unit{UnitID: "U1", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive}
	g, err := NewLabGlobalData(PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}, clock.Now())
	g.Now = clock.Now
	if err != nil {
		t.Fatal(err)
	}
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: clock.Now().Add(time.Hour).UnixMilli(), LastSuccessMs: clock.Now().UnixMilli()})
	cases := []struct {
		name   string
		mutate func(*fakeReadinessSources, *ReadinessManager)
	}{
		{"empty_unit", func(s *fakeReadinessSources, m *ReadinessManager) { s.unitID = "" }},
		{"empty_owner", func(s *fakeReadinessSources, m *ReadinessManager) { s.owner = "" }},
		{"zero_epoch", func(s *fakeReadinessSources, m *ReadinessManager) { s.epoch = 0 }},
		{"zero_authority", func(s *fakeReadinessSources, m *ReadinessManager) { s.auth = 0 }},
		{"long_ttl", func(s *fakeReadinessSources, m *ReadinessManager) { s.ttl = time.Hour }},
		{"manager_ttl_cap", func(s *fakeReadinessSources, m *ReadinessManager) { s.ttl = time.Second; m.TTL = time.Millisecond }},
		{"future", func(s *fakeReadinessSources, m *ReadinessManager) { s.observed = clock.Now().Add(3 * time.Second) }},
		{"expired", func(s *fakeReadinessSources, m *ReadinessManager) { s.observed = clock.Now().Add(-2 * time.Second) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reg := unitroute.NewReadinessRegistry(clock.Now, 2*time.Second)
			healthReg := unitroute.NewNodeHealthRegistry(clock.Now, 2*time.Second)
			src := &fakeReadinessSources{unitID: "U1", node: "node-a", owner: "node-a", epoch: 1, auth: 10, now: clock.Now, ttl: time.Second, tick: true, data: true, sub: true, lease: true, health: true}
			m := &ReadinessManager{Units: &fakeUnits{Units: []unitauthority.Unit{unit}}, Tick: src, Data: src, Subscription: src, Global: g, Health: src, Lease: src, Registry: reg, HealthRegistry: healthReg, Now: clock.Now}
			tc.mutate(src, m)
			if err := m.Refresh(context.Background()); err != nil {
				t.Fatal(err)
			}
			if r, ok := reg.Get("U1", "node-a", 1); !ok || r.AllReady() {
				t.Fatalf("malformed sample accepted: %+v ok=%v", r, ok)
			}
			if healthReg.Healthy("node-a") {
				t.Fatal("malformed sample made node healthy")
			}
		})
	}
}

func TestW6ReadinessManagerMissingSourcesFailClosed(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	unit := unitauthority.Unit{UnitID: "U1", World: "world", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive}
	reg := unitroute.NewReadinessRegistry(clock.Now, 2*time.Second)
	healthReg := unitroute.NewNodeHealthRegistry(clock.Now, 2*time.Second)
	m := &ReadinessManager{Units: &fakeUnits{Units: []unitauthority.Unit{unit}}, Registry: reg, HealthRegistry: healthReg, Now: clock.Now}
	if err := m.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	r, ok := reg.Get("U1", "node-a", 1)
	if !ok || r.AllReady() || healthReg.Healthy("node-a") {
		t.Fatalf("missing sources must fail closed: %+v ok=%v health=%v", r, ok, healthReg.Healthy("node-a"))
	}
}
