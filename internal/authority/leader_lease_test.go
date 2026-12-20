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

func TestWithLeaderLeaseVerifiesLeaseAndHoldsOrderBoundary(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	service.SetPlacementSource(staticPlacementSource{id: {Owner: "node-a", Generation: 1, State: PlacementActive}})
	lease, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	if err := service.WithLeaderLease(ctx, "node-b", id, func(Lease) error { called = true; return nil }); !errors.Is(err, ErrRegionNotAssigned) || called {
		t.Fatalf("non-placement caller error = %v, called=%v; want ErrRegionNotAssigned", err, called)
	}
	if err := service.WithLeaderLease(ctx, "node-a", id, func(verified Lease) error {
		if verified != lease {
			t.Fatalf("WithLeaderLease lease = %+v, want %+v", verified, lease)
		}
		called = true
		return errors.New("callback failure")
	}); err == nil || !called || err.Error() != "callback failure" {
		t.Fatalf("callback error = %v, called=%v", err, called)
	}
	if err := service.WithLeaderLease(ctx, "node-a", id, func(Lease) error { return nil }); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	boundaryDone := make(chan error, 1)
	go func() {
		boundaryDone <- service.WithLeaderLease(ctx, "node-a", id, func(Lease) error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	now = now.Add(time.Second)
	service.SetPlacementSource(staticPlacementSource{id: {Owner: "node-b", Generation: 2, State: PlacementActive}})
	handoffDone := make(chan error, 1)
	go func() {
		_, err := service.ForceHandoff(ctx, "node-b", id, time.Minute)
		handoffDone <- err
	}()
	select {
	case err := <-handoffDone:
		t.Fatalf("ForceHandoff interleaved with WithLeaderLease: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-boundaryDone; err != nil {
		t.Fatalf("WithLeaderLease callback: %v", err)
	}
	if err := <-handoffDone; err != nil {
		t.Fatalf("ForceHandoff after boundary release: %v", err)
	}
	if err := service.WithLeaderLease(ctx, "node-a", id, func(Lease) error { return nil }); !errors.Is(err, ErrRegionNotAssigned) {
		t.Fatalf("old placement owner error = %v, want ErrRegionNotAssigned", err)
	}
	newLease := Lease{}
	if err := service.WithLeaderLease(ctx, "node-b", id, func(verified Lease) error { newLease = verified; return nil }); err != nil {
		t.Fatalf("new owner WithLeaderLease: %v", err)
	}
	if newLease.Owner != "node-b" || newLease.Epoch != 2 {
		t.Fatalf("new owner lease = %+v", newLease)
	}
	now = now.Add(2 * time.Minute)
	called = false
	err = service.WithLeaderLease(ctx, "node-b", id, func(Lease) error { called = true; return nil })
	if !errors.Is(err, region.ErrLeaseExpired) || called {
		t.Fatalf("expired WithLeaderLease error = %v, called=%v; want ErrLeaseExpired", err, called)
	}
}
