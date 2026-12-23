package pluginhost

import (
	"fmt"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

// RouteReader is the subset of W2 RouteCache used for ownership resolution.
type RouteReader interface {
	LookupUnit(unitID string, expect *unitroute.RouteExpectation) (unitroute.RouteEntry, error)
	LookupRegion(world string, x, z int) (unitroute.RouteEntry, error)
	LookupPlayer(player string) (unitroute.RouteEntry, error)
}

// UnitLister resolves entity -> unit using the W1 public unit list. W7 never
// reads authority private state and never writes ownership.
type UnitLister interface {
	ListUnits() ([]unitauthority.Unit, error)
}

// RouteOwnership adapts W2's active route projection and W1 units to the
// plugin host's read-only ownership source. Active route/lease/readiness is
// required; W7 does not guess an owner when a route is unavailable.
type RouteOwnership struct {
	routes RouteReader
	units  UnitLister
}

func NewRouteOwnership(routes RouteReader, units UnitLister) *RouteOwnership {
	return &RouteOwnership{routes: routes, units: units}
}

var _ OwnershipSource = (*RouteOwnership)(nil)
var _ RouteReader = (*unitroute.RouteCache)(nil)
var _ UnitLister = (*unitauthority.Store)(nil)

func ownerFromEntry(e unitroute.RouteEntry, region unitauthority.Region, playerID, entityID string) (Owner, error) {
	if e.State != unitroute.RouteActive || !e.Ready {
		return Owner{}, ErrNotActive
	}
	if e.OwnerNode == "" || e.UnitID == "" {
		return Owner{}, ErrNoOwner
	}
	return Owner{
		NodeID: e.OwnerNode, UnitID: e.UnitID, World: e.World, Region: region, PlayerID: playerID, EntityID: entityID,
		OwnershipEpoch: e.OwnershipEpoch, AuthorityVersion: e.AuthorityVersion, RouteVersion: e.RouteVersion,
	}, nil
}

func (o *RouteOwnership) ResolveRegion(world string, region unitauthority.Region) (Owner, error) {
	if o == nil || o.routes == nil {
		return Owner{}, ErrNoOwner
	}
	e, err := o.routes.LookupRegion(world, region.X, region.Z)
	if err != nil {
		return Owner{}, err
	}
	if e.World != world {
		return Owner{}, ErrNoOwner
	}
	return ownerFromEntry(e, region, "", "")
}

func (o *RouteOwnership) ResolvePlayer(playerID string) (Owner, error) {
	if o == nil || o.routes == nil {
		return Owner{}, ErrNoOwner
	}
	e, err := o.routes.LookupPlayer(playerID)
	if err != nil {
		return Owner{}, err
	}
	return ownerFromEntry(e, unitauthority.Region{}, playerID, "")
}

func (o *RouteOwnership) ResolveEntity(entityID string) (Owner, error) {
	if o == nil || o.units == nil || o.routes == nil {
		return Owner{}, ErrNoOwner
	}
	us, err := o.units.ListUnits()
	if err != nil {
		return Owner{}, err
	}
	unitID := ""
	for _, u := range us {
		for _, id := range u.Entities {
			if id == entityID {
				if unitID != "" && unitID != u.UnitID {
					return Owner{}, ErrAmbiguousOwner
				}
				unitID = u.UnitID
			}
		}
	}
	if unitID == "" {
		return Owner{}, ErrNoOwner
	}
	e, err := o.routes.LookupUnit(unitID, nil)
	if err != nil {
		return Owner{}, err
	}
	return ownerFromEntry(e, unitauthority.Region{}, "", entityID)
}

func resolveOwner(source OwnershipSource, target Target) (Owner, error) {
	if source == nil {
		return Owner{}, ErrNoOwner
	}
	switch target.Kind {
	case TargetRegion:
		if target.World == "" {
			return Owner{}, fmt.Errorf("%w: region target missing world", ErrInvalidTarget)
		}
		return source.ResolveRegion(target.World, target.Region)
	case TargetPlayer:
		if target.PlayerID == "" {
			return Owner{}, fmt.Errorf("%w: player target missing id", ErrInvalidTarget)
		}
		return source.ResolvePlayer(target.PlayerID)
	case TargetEntity:
		if target.EntityID == "" {
			return Owner{}, fmt.Errorf("%w: entity target missing id", ErrInvalidTarget)
		}
		return source.ResolveEntity(target.EntityID)
	default:
		return Owner{}, fmt.Errorf("%w: unknown target kind %q", ErrInvalidTarget, target.Kind)
	}
}

func checkOwnerExpectation(owner Owner, exp *OwnerExpectation) error {
	if exp == nil {
		return nil
	}
	if (exp.NodeID != "" && exp.NodeID != owner.NodeID) || (exp.UnitID != "" && exp.UnitID != owner.UnitID) {
		return ErrStaleOwner
	}
	if (exp.OwnershipEpoch != 0 && exp.OwnershipEpoch != owner.OwnershipEpoch) ||
		(exp.AuthorityVersion != 0 && exp.AuthorityVersion != owner.AuthorityVersion) {
		return ErrStaleEpoch
	}
	return nil
}
