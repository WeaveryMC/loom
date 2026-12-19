package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

type staticPlacementSource map[region.ID]Placement

func (source staticPlacementSource) Placements(context.Context) (map[region.ID]Placement, error) {
	result := make(map[region.ID]Placement, len(source))
	for id, placement := range source {
		result[id] = placement
	}
	return result, nil
}

func TestAcquireEnforcesPlacementOwner(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	service.SetPlacementSource(staticPlacementSource{
		id: {Owner: "node-a", Generation: 1, State: PlacementActive},
	})
	if _, err := service.Acquire(ctx, "node-b", id, time.Minute); !errors.Is(err, ErrRegionNotAssigned) {
		t.Fatalf("expected unassigned node rejection, got %v", err)
	}
	lease, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Owner != "node-a" || lease.Epoch != 1 {
		t.Fatalf("unexpected lease: %+v", lease)
	}
}

func TestAcquireRequiresPlacementWhenPolicyEnabled(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	service.SetPlacementSource(staticPlacementSource{})
	if _, err := service.Acquire(ctx, "node-a", testRegionID(), time.Minute); !errors.Is(err, ErrRegionNotAssigned) {
		t.Fatalf("expected missing placement rejection, got %v", err)
	}
}

func TestAcquireRejectsDrainingPlacementAndAllowsPlanned(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	service.SetPlacementSource(staticPlacementSource{
		id: {Owner: "node-a", Generation: 2, State: PlacementDraining},
	})
	if _, err := service.Acquire(ctx, "node-a", id, time.Minute); !errors.Is(err, ErrRegionNotAssigned) {
		t.Fatalf("expected draining placement rejection, got %v", err)
	}
	service.SetPlacementSource(staticPlacementSource{
		id: {Owner: "node-a", Generation: 3, State: PlacementPlanned},
	})
	if _, err := service.Acquire(ctx, "node-a", id, time.Minute); err != nil {
		t.Fatalf("planned placement should be acquirable: %v", err)
	}
}

func TestPlacementSourceErrorPropagates(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	service.SetPlacementSource(errorPlacementSource{})
	if _, err := service.Acquire(ctx, "node-a", testRegionID(), time.Minute); !errors.Is(err, errPlacementSource) {
		t.Fatalf("expected placement source error, got %v", err)
	}
}

var errPlacementSource = errors.New("placement source unavailable")

type errorPlacementSource struct{}

func (errorPlacementSource) Placements(context.Context) (map[region.ID]Placement, error) {
	return nil, errPlacementSource
}
