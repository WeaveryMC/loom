package ingress

import (
	"errors"
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

var (
	// ErrInvalidPlacementView means the placement projection is malformed.
	ErrInvalidPlacementView = errors.New("invalid placement view")
	// ErrPlacementViewStale means the placement projection exceeded its
	// observed_at/stale_ms freshness bound.
	ErrPlacementViewStale = errors.New("placement view is stale")
)

// ValidatePlacementView checks the schema, freshness and structural invariants
// of a read-only placement projection. It returns the placement lookup map used
// by the route engine. It does not perform any write or authority operation.
func ValidatePlacementView(view PlacementView, now time.Time) (map[region.ID]Placement, error) {
	if view.SchemaVersion != PlacementViewSchemaVersion {
		return nil, fmt.Errorf("%w: unsupported schema_version %d", ErrInvalidPlacementView, view.SchemaVersion)
	}
	if view.Revision == "" {
		return nil, fmt.Errorf("%w: revision is required", ErrInvalidPlacementView)
	}
	if view.ObservedAtMillis <= 0 {
		return nil, fmt.Errorf("%w: observed_at_ms is required", ErrInvalidPlacementView)
	}
	if view.StaleMillis < MinStaleMillis || view.StaleMillis > MaxStaleMillis {
		return nil, fmt.Errorf("%w: stale_ms must be %d..%d", ErrInvalidPlacementView, MinStaleMillis, MaxStaleMillis)
	}
	observedAt := time.UnixMilli(view.ObservedAtMillis)
	if now.Add(5 * time.Second).Before(observedAt) {
		return nil, fmt.Errorf("%w: observed_at_ms is in the future", ErrInvalidPlacementView)
	}
	age := now.Sub(observedAt)
	if age < 0 {
		age = 0
	}
	if age > time.Duration(view.StaleMillis)*time.Millisecond {
		return nil, fmt.Errorf("%w: age=%dms stale_ms=%d", ErrPlacementViewStale, age.Milliseconds(), view.StaleMillis)
	}
	seenUnits := make(map[string]struct{}, len(view.Units))
	for index, unit := range view.Units {
		if err := unit.validate(); err != nil {
			return nil, fmt.Errorf("%w: units[%d]: %v", ErrInvalidPlacementView, index, err)
		}
		key := fmt.Sprintf("%s/%d/%d", unit.World, unit.MainX, unit.MainZ)
		if _, exists := seenUnits[key]; exists {
			return nil, fmt.Errorf("%w: duplicate unit main footprint %s", ErrInvalidPlacementView, key)
		}
		seenUnits[key] = struct{}{}
	}
	placements := make(map[region.ID]Placement, len(view.Placements))
	for index, record := range view.Placements {
		id := region.ID{World: record.World, X: record.X, Z: record.Z}
		if err := id.Validate(); err != nil {
			return nil, fmt.Errorf("%w: placements[%d]: %v", ErrInvalidPlacementView, index, err)
		}
		if !IsNodeID(record.OwnerNodeID) {
			return nil, fmt.Errorf("%w: placements[%d]: invalid owner %q", ErrInvalidPlacementView, index, record.OwnerNodeID)
		}
		if record.Generation == 0 {
			return nil, fmt.Errorf("%w: placements[%d]: generation must be positive", ErrInvalidPlacementView, index)
		}
		switch record.State {
		case "active", "planned", "draining":
		default:
			return nil, fmt.Errorf("%w: placements[%d]: invalid state %q", ErrInvalidPlacementView, index, record.State)
		}
		if _, exists := placements[id]; exists {
			return nil, fmt.Errorf("%w: duplicate placement %s", ErrInvalidPlacementView, id.String())
		}
		placements[id] = Placement{OwnerNodeID: record.OwnerNodeID, Generation: record.Generation, State: record.State}
	}
	return placements, nil
}

// footprintRegions returns the 3x3 Regions around center in deterministic
// dx/dz order.
func footprintRegions(center region.ID) []region.ID {
	regions := make([]region.ID, 0, 9)
	for dx := -1; dx <= 1; dx++ {
		for dz := -1; dz <= 1; dz++ {
			regions = append(regions, region.ID{World: center.World, X: center.X + dx, Z: center.Z + dz})
		}
	}
	return regions
}
