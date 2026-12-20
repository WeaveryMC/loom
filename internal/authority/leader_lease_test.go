package authority

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

func TestLeaderLeaseRequiresPlacementAndLiveLease(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	if _, err := service.LeaderLease(ctx, "node-a", id); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("missing lease error = %v, want ErrNotOwner", err)
	}
	service.SetPlacementSource(staticPlacementSource{id: {Owner: "node-a", Generation: 1, State: PlacementActive}})
	lease, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	got, err := service.LeaderLease(ctx, "node-a", id)
	if err != nil || got != lease {
		t.Fatalf("LeaderLease = %+v, %v; want %+v", got, err, lease)
	}
	if _, err := service.LeaderLease(ctx, "node-b", id); !errors.Is(err, ErrRegionNotAssigned) {
		t.Fatalf("non-placement caller error = %v, want ErrRegionNotAssigned", err)
	}
	service.SetPlacementSource(staticPlacementSource{id: {Owner: "node-b", Generation: 2, State: PlacementActive}})
	if _, err := service.ForceHandoff(ctx, "node-b", id, time.Minute); err != nil {
		t.Fatalf("ForceHandoff: %v", err)
	}
	if _, err := service.LeaderLease(ctx, "node-a", id); !errors.Is(err, ErrRegionNotAssigned) {
		t.Fatalf("fenced owner error = %v, want ErrRegionNotAssigned", err)
	}
	newLease, err := service.LeaderLease(ctx, "node-b", id)
	if err != nil || newLease.Owner != "node-b" || newLease.Epoch != 2 {
		t.Fatalf("new owner LeaderLease = %+v, %v", newLease, err)
	}
	now = now.Add(2 * time.Minute)
	if _, err := service.LeaderLease(ctx, "node-b", id); !errors.Is(err, region.ErrLeaseExpired) {
		t.Fatalf("expired lease error = %v, want ErrLeaseExpired", err)
	}
}

func TestLeaderLeaseWithoutPlacementUsesTheLeaseOnly(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	lease, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := service.LeaderLease(ctx, "node-a", id); err != nil || got != lease {
		t.Fatalf("LeaderLease = %+v, %v; want %+v", got, err, lease)
	}
	if _, err := service.LeaderLease(ctx, "node-b", id); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("other caller error = %v, want ErrNotOwner", err)
	}
	if _, err := service.LeaderLease(ctx, "node-a", region.ID{World: "bad world!", X: 1}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("invalid Region error = %v, want ErrInvalidRequest", err)
	}
}
