package pluginhost

import (
	"errors"
	"testing"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

type fakeRouteReader struct {
	regions map[string]unitroute.RouteEntry
	players map[string]unitroute.RouteEntry
	units   map[string]unitroute.RouteEntry
}

func (f *fakeRouteReader) LookupUnit(unitID string, _ *unitroute.RouteExpectation) (unitroute.RouteEntry, error) {
	e, ok := f.units[unitID]
	if !ok {
		return unitroute.RouteEntry{}, unitroute.ErrNoRoute
	}
	return e, nil
}
func (f *fakeRouteReader) LookupRegion(world string, x, z int) (unitroute.RouteEntry, error) {
	e, ok := f.regions[regionKey(world, unitauthority.Region{X: x, Z: z})]
	if !ok {
		return unitroute.RouteEntry{}, unitroute.ErrNoRoute
	}
	return e, nil
}
func (f *fakeRouteReader) LookupPlayer(player string) (unitroute.RouteEntry, error) {
	e, ok := f.players[player]
	if !ok {
		return unitroute.RouteEntry{}, unitroute.ErrNoRoute
	}
	return e, nil
}

type fakeUnitLister struct{ units []unitauthority.Unit }

func (f fakeUnitLister) ListUnits() ([]unitauthority.Unit, error) { return f.units, nil }

func TestW7RouteOwnershipAdapter(t *testing.T) {
	world := unitauthority.FixtureWorld
	region := unitauthority.Region{X: 100, Z: 100}
	active := unitroute.RouteEntry{World: world, UnitID: "U1", OwnerNode: "node-a", OwnershipEpoch: 2, AuthorityVersion: 20, RouteVersion: 7, State: unitroute.RouteActive, Ready: true}
	reader := &fakeRouteReader{
		regions: map[string]unitroute.RouteEntry{regionKey(world, region): active},
		players: map[string]unitroute.RouteEntry{"P1": active},
		units:   map[string]unitroute.RouteEntry{"U1": active},
	}
	units := fakeUnitLister{units: []unitauthority.Unit{{UnitID: "U1", Entities: []string{"E1"}}}}
	o := NewRouteOwnership(reader, units)
	got, err := o.ResolveRegion(world, region)
	if err != nil || got.NodeID != "node-a" || got.UnitID != "U1" || got.OwnershipEpoch != 2 || got.AuthorityVersion != 20 || got.RouteVersion != 7 {
		t.Fatalf("region owner: %+v %v", got, err)
	}
	if got, err := o.ResolvePlayer("P1"); err != nil || got.PlayerID != "P1" || got.NodeID != "node-a" {
		t.Fatalf("player owner: %+v %v", got, err)
	}
	if got, err := o.ResolveEntity("E1"); err != nil || got.EntityID != "E1" || got.UnitID != "U1" {
		t.Fatalf("entity owner: %+v %v", got, err)
	}
	if _, err := o.ResolveEntity("missing"); !errors.Is(err, ErrNoOwner) {
		t.Fatalf("missing entity: %v", err)
	}

	// Inactive route is not an ownership answer.
	inactive := active
	inactive.State = unitroute.RouteUnavailable
	inactive.Ready = false
	reader.regions[regionKey(world, region)] = inactive
	if _, err := o.ResolveRegion(world, region); !errors.Is(err, ErrNotActive) {
		t.Fatalf("inactive region: %v", err)
	}
	reader.units["U1"] = inactive
	if _, err := o.ResolveEntity("E1"); !errors.Is(err, ErrNotActive) {
		t.Fatalf("inactive entity route: %v", err)
	}

	// An entity claiming two units is ambiguous and fails closed.
	reader.units["U1"] = active
	reader.units["U2"] = active
	ambiguous := fakeUnitLister{units: []unitauthority.Unit{{UnitID: "U1", Entities: []string{"E1"}}, {UnitID: "U2", Entities: []string{"E1"}}}}
	if _, err := NewRouteOwnership(reader, ambiguous).ResolveEntity("E1"); !errors.Is(err, ErrAmbiguousOwner) {
		t.Fatalf("ambiguous entity: %v", err)
	}
}
