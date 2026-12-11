package authority

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
	"github.com/WeaveryMC/loom/internal/region"
)

func testRegionID() region.ID {
	return region.ID{World: "minecraft:overworld", X: 2, Z: -3}
}

func openTestAuthority(t *testing.T, directory string, now *time.Time) (*Store, *Service) {
	t.Helper()
	store, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	service, err := NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	service.now = func() time.Time { return *now }
	return store, service
}

func TestSimultaneousAcquireExcludesAllButOne(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	nodes := []string{"node-a", "node-b", "node-c", "node-d", "node-e", "node-f", "node-g", "node-h"}
	type attempt struct {
		node  string
		lease Lease
		err   error
	}
	start := make(chan struct{})
	results := make(chan attempt, len(nodes))
	var wait sync.WaitGroup
	for _, node := range nodes {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			lease, err := service.Acquire(ctx, node, id, time.Minute)
			results <- attempt{node: node, lease: lease, err: err}
		}()
	}
	close(start)
	wait.Wait()
	close(results)
	owner := ""
	for result := range results {
		if result.err == nil {
			if owner != "" {
				t.Fatalf("both %s and %s acquired the Region", owner, result.node)
			}
			owner = result.node
			if result.lease.Epoch != 1 || result.lease.Owner != result.node || result.lease.State != region.Leader {
				t.Fatalf("unexpected winning lease: %+v", result.lease)
			}
			continue
		}
		if !errors.Is(result.err, region.ErrNotOwner) {
			t.Fatalf("unexpected acquire error for %s: %v", result.node, result.err)
		}
	}
	if owner == "" {
		t.Fatal("no worker acquired the Region")
	}
	lease, err := service.Acquire(ctx, owner, id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if lease.Epoch != 1 || !lease.ExpiresAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("fixed-clock retry changed the lease: %+v", lease)
	}
}

func TestAcquireAndRenewDoNotShortenLease(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	expiry := initial.ExpiresAt
	if initial.Epoch != 1 || !expiry.Equal(now.Add(time.Minute)) {
		t.Fatalf("unexpected initial lease: %+v", initial)
	}
	now = now.Add(10 * time.Second)
	short, err := service.Acquire(ctx, "node-a", id, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if short.Epoch != initial.Epoch || !short.ExpiresAt.Equal(expiry) {
		t.Fatalf("shorter Acquire changed the grant: %+v", short)
	}
	long, err := service.Acquire(ctx, "node-a", id, MaxLease)
	if err != nil {
		t.Fatal(err)
	}
	if long.Epoch != initial.Epoch || !long.ExpiresAt.Equal(expiry) {
		t.Fatalf("longer Acquire extended the grant: %+v", long)
	}
	renewed, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !renewed.ExpiresAt.Equal(expiry) {
		t.Fatalf("shorter Renew shortened the grant: %+v", renewed)
	}
	extended, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !extended.ExpiresAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("longer Renew did not extend the grant: %+v", extended)
	}
	now = extended.ExpiresAt
	if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Minute); !errors.Is(err, region.ErrLeaseExpired) {
		t.Fatalf("expected expired renewal rejection: %v", err)
	}
	takeover, err := service.Acquire(ctx, "node-b", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if takeover.Epoch != initial.Epoch+1 || takeover.Owner != "node-b" || takeover.State != region.Leader {
		t.Fatalf("unexpected expired takeover: %+v", takeover)
	}
}

func TestReleaseKeepsExpiryBarrier(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	expiry := initial.ExpiresAt
	now = now.Add(30 * time.Second)
	released, err := service.Release(ctx, "node-a", id, initial.Epoch)
	if err != nil {
		t.Fatal(err)
	}
	if released.State != region.Follower || released.Epoch != initial.Epoch || !released.ExpiresAt.Equal(expiry) {
		t.Fatalf("release changed the barrier: %+v", released)
	}
	if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Minute); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("released leader must not renew: %v", err)
	}
	if _, err := service.Release(ctx, "node-a", id, initial.Epoch); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("released leader must not release twice: %v", err)
	}
	if _, err := service.Acquire(ctx, "node-b", id, time.Minute); !errors.Is(err, ErrLeaseDraining) {
		t.Fatalf("expected draining barrier for another node: %v", err)
	}
	if _, err := service.Acquire(ctx, "node-a", id, time.Minute); !errors.Is(err, ErrLeaseDraining) {
		t.Fatalf("expected draining barrier for the released node: %v", err)
	}
	now = expiry.Add(-time.Nanosecond)
	if _, err := service.Acquire(ctx, "node-b", id, time.Minute); !errors.Is(err, ErrLeaseDraining) {
		t.Fatalf("barrier ended before expiry: %v", err)
	}
	now = expiry
	takeover, err := service.Acquire(ctx, "node-b", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if takeover.Epoch != initial.Epoch+1 || takeover.Owner != "node-b" || !takeover.ExpiresAt.Equal(expiry.Add(time.Minute)) {
		t.Fatalf("unexpected takeover at expiry: %+v", takeover)
	}
}

func TestHandoffWaitsForDrainAndFencesOldSource(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(10 * time.Second)
	prepared, err := service.Prepare(ctx, "node-a", id, initial.Epoch, "node-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if prepared.Epoch != initial.Epoch+1 || prepared.Source != "node-a" || prepared.Target != "node-b" ||
		prepared.Activated || !prepared.DrainUntil.Equal(initial.ExpiresAt) {
		t.Fatalf("unexpected plan: %+v", prepared)
	}
	replayed, err := service.Prepare(ctx, "node-a", id, initial.Epoch, "node-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if replayed.Epoch != prepared.Epoch || replayed.Source != prepared.Source || replayed.Target != prepared.Target ||
		replayed.Activated != prepared.Activated || !replayed.DrainUntil.Equal(prepared.DrainUntil) {
		t.Fatalf("Prepare replay changed the plan: %+v", replayed)
	}
	if _, err := service.Prepare(ctx, "node-a", id, initial.Epoch, "node-c", time.Minute); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("expected stale source epoch rejection: %v", err)
	}
	if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Minute); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("expected stale source renewal rejection: %v", err)
	}
	if _, err := service.Renew(ctx, "node-a", id, prepared.Epoch, time.Minute); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("expected migrating source renewal rejection: %v", err)
	}
	if _, err := service.Acquire(ctx, "node-a", id, time.Minute); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected migrating source acquisition rejection: %v", err)
	}
	if _, err := service.Acquire(ctx, "node-b", id, time.Minute); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected migrating target acquisition rejection: %v", err)
	}
	if _, err := service.Activate(ctx, "node-b", prepared); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected unjoined activation rejection: %v", err)
	}
	if _, err := service.Join(ctx, "node-a", prepared); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("expected source join rejection: %v", err)
	}
	if _, err := service.Join(ctx, "node-c", prepared); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("expected unrelated join rejection: %v", err)
	}
	joined, err := service.Join(ctx, "node-b", prepared)
	if err != nil {
		t.Fatal(err)
	}
	if joined.Epoch != prepared.Epoch || joined.Activated || !joined.DrainUntil.Equal(prepared.DrainUntil) {
		t.Fatalf("unexpected join plan: %+v", joined)
	}
	if _, err := service.Complete(ctx, "node-a", joined); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected complete before activation rejection: %v", err)
	}
	if _, err := service.Complete(ctx, "node-b", joined); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("expected target complete rejection: %v", err)
	}
	now = prepared.DrainUntil.Add(-time.Nanosecond)
	if _, err := service.Activate(ctx, "node-b", joined); !errors.Is(err, ErrLeaseDraining) {
		t.Fatalf("activation was allowed before the drain boundary: %v", err)
	}
	now = prepared.DrainUntil
	activated, err := service.Activate(ctx, "node-b", joined)
	if err != nil {
		t.Fatal(err)
	}
	if !activated.Activated || activated.Epoch != prepared.Epoch || !activated.DrainUntil.Equal(prepared.DrainUntil) {
		t.Fatalf("unexpected activation plan: %+v", activated)
	}
	if _, err := service.Join(ctx, "node-b", activated); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected activated join rejection: %v", err)
	}
	if _, err := service.Abort(ctx, "node-a", activated); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected activated source abort rejection: %v", err)
	}
	if _, err := service.Abort(ctx, "node-b", activated); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected activated target abort rejection: %v", err)
	}
	if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Minute); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("old source epoch must stay fenced: %v", err)
	}
	if _, err := service.Renew(ctx, "node-a", id, prepared.Epoch, time.Minute); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("old source owner must stay fenced: %v", err)
	}
	if _, err := service.Acquire(ctx, "node-a", id, time.Minute); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("old source must not acquire the active lease: %v", err)
	}
	renewed, err := service.Renew(ctx, "node-b", id, prepared.Epoch, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if renewed.Owner != "node-b" || renewed.State != region.Leader ||
		!renewed.ExpiresAt.Equal(prepared.DrainUntil.Add(30*time.Second)) {
		t.Fatalf("unexpected activated lease: %+v", renewed)
	}
	if _, err := service.Complete(ctx, "node-b", activated); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("expected target complete rejection: %v", err)
	}
	if _, err := service.Complete(ctx, "node-c", activated); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("expected unrelated complete rejection: %v", err)
	}
	completed, err := service.Complete(ctx, "node-a", activated)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Epoch != prepared.Epoch || completed.Owner != "node-b" ||
		completed.State != region.Leader || !completed.ExpiresAt.Equal(renewed.ExpiresAt) {
		t.Fatalf("unexpected completed lease: %+v", completed)
	}
	if _, err := service.Complete(ctx, "node-a", activated); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected completed replay rejection: %v", err)
	}
	if _, err := service.Acquire(ctx, "node-a", id, time.Minute); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("completed source must remain fenced: %v", err)
	}
	retry, err := service.Acquire(ctx, "node-b", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if retry.Epoch != completed.Epoch || retry.Owner != completed.Owner || !retry.ExpiresAt.Equal(completed.ExpiresAt) {
		t.Fatalf("acquire retry changed the completed lease: %+v", retry)
	}
}

func TestAbortConsumesEpochAndRejectsReplay(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	abortedPlan, err := service.Prepare(ctx, "node-a", id, initial.Epoch, "node-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	now = now.Add(30 * time.Second)
	if _, err := service.Abort(ctx, "node-c", abortedPlan); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("expected unrelated abort rejection: %v", err)
	}
	aborted, err := service.Abort(ctx, "node-b", abortedPlan)
	if err != nil {
		t.Fatal(err)
	}
	if aborted.Epoch != abortedPlan.Epoch || aborted.Owner != "node-a" || aborted.State != region.Leader ||
		!aborted.ExpiresAt.Equal(initial.ExpiresAt) {
		t.Fatalf("abort did not restore the original leader barrier: %+v", aborted)
	}
	if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Second); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("abort must consume the prepared epoch: %v", err)
	}
	if _, err := service.Renew(ctx, "node-a", id, abortedPlan.Epoch, time.Second); err != nil {
		t.Fatalf("abort must keep the reserved epoch usable: %v", err)
	}
	if _, err := service.Acquire(ctx, "node-b", id, time.Minute); !errors.Is(err, region.ErrNotOwner) {
		t.Fatalf("aborted lease must still exclude another node: %v", err)
	}
	if _, err := service.Abort(ctx, "node-a", abortedPlan); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected abort replay rejection: %v", err)
	}
	if _, err := service.Join(ctx, "node-b", abortedPlan); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected join replay rejection: %v", err)
	}
	if _, err := service.Activate(ctx, "node-b", abortedPlan); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected activate replay rejection: %v", err)
	}
	if _, err := service.Complete(ctx, "node-a", abortedPlan); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected complete replay rejection: %v", err)
	}
	if _, err := service.Prepare(ctx, "node-a", id, initial.Epoch, "node-b", time.Minute); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("expected stale Prepare replay rejection: %v", err)
	}
	second, err := service.Prepare(ctx, "node-a", id, abortedPlan.Epoch, "node-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if second.Epoch != abortedPlan.Epoch+1 || !second.DrainUntil.Equal(initial.ExpiresAt) {
		t.Fatalf("abort reused an epoch: %+v", second)
	}
	if _, err := service.Abort(ctx, "node-b", abortedPlan); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("old abort must not act on a later handoff: %v", err)
	}
	if _, err := service.Join(ctx, "node-b", second); err != nil {
		t.Fatal(err)
	}
	now = second.DrainUntil
	activated, err := service.Activate(ctx, "node-b", second)
	if err != nil {
		t.Fatal(err)
	}
	if !activated.Activated || activated.Epoch != second.Epoch {
		t.Fatalf("unexpected activation: %+v", activated)
	}
	if _, err := service.Abort(ctx, "node-a", second); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected activated source abort rejection: %v", err)
	}
	if _, err := service.Abort(ctx, "node-b", second); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("expected activated target abort rejection: %v", err)
	}
	replayed, err := service.Activate(ctx, "node-b", second)
	if err != nil {
		t.Fatal(err)
	}
	if !replayed.Activated || replayed.Epoch != second.Epoch {
		t.Fatalf("unexpected activation replay: %+v", replayed)
	}
}

func TestAuthorityStateSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	store, service := openTestAuthority(t, directory, &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := service.Prepare(ctx, "node-a", id, initial.Epoch, "node-b", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, service = openTestAuthority(t, directory, &now)
	if _, err := service.Acquire(ctx, "node-b", id, time.Minute); !errors.Is(err, ErrMigrationRequired) {
		t.Fatalf("prepared handoff did not survive restart: %v", err)
	}
	if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Minute); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("prepared handoff epoch did not survive restart: %v", err)
	}
	joined, err := service.Join(ctx, "node-b", prepared)
	if err != nil {
		t.Fatal(err)
	}
	if joined.Activated || joined.Epoch != prepared.Epoch {
		t.Fatalf("unexpected join after restart: %+v", joined)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, service = openTestAuthority(t, directory, &now)
	now = prepared.DrainUntil.Add(-time.Nanosecond)
	if _, err := service.Activate(ctx, "node-b", joined); !errors.Is(err, ErrLeaseDraining) {
		t.Fatalf("joined handoff did not survive restart: %v", err)
	}
	now = prepared.DrainUntil
	activated, err := service.Activate(ctx, "node-b", joined)
	if err != nil {
		t.Fatal(err)
	}
	if !activated.Activated || activated.Epoch != prepared.Epoch {
		t.Fatalf("unexpected activation after restart: %+v", activated)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, service = openTestAuthority(t, directory, &now)
	renewed, err := service.Renew(ctx, "node-b", id, prepared.Epoch, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if renewed.Owner != "node-b" || renewed.State != region.Leader ||
		!renewed.ExpiresAt.Equal(prepared.DrainUntil.Add(time.Minute)) {
		t.Fatalf("activated lease did not survive restart: %+v", renewed)
	}
	if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Minute); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("activated epoch did not fence the old source after restart: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, service = openTestAuthority(t, directory, &now)
	completed, err := service.Complete(ctx, "node-a", activated)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Epoch != prepared.Epoch || completed.Owner != "node-b" ||
		!completed.ExpiresAt.Equal(renewed.ExpiresAt) {
		t.Fatalf("unexpected completion after restart: %+v", completed)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	_, service = openTestAuthority(t, directory, &now)
	retry, err := service.Acquire(ctx, "node-b", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if retry.Epoch != completed.Epoch || retry.Owner != completed.Owner || !retry.ExpiresAt.Equal(completed.ExpiresAt) {
		t.Fatalf("completed lease did not survive restart: %+v", retry)
	}
}

func TestCorruptAuthorityRecordIsRejected(t *testing.T) {
	ctx := context.Background()
	id := testRegionID()
	cases := []struct {
		name    string
		corrupt func(t *testing.T, path string, now time.Time)
	}{
		{
			name: "invalid JSON",
			corrupt: func(t *testing.T, path string, _ time.Time) {
				t.Helper()
				if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "checksum mismatch",
			corrupt: func(t *testing.T, path string, _ time.Time) {
				t.Helper()
				var state record
				if err := persist.ReadJSON(path, &state); err != nil {
					t.Fatal(err)
				}
				state.Owner = "node-b"
				if err := persist.WriteJSON(path, state); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "invalid pending handoff",
			corrupt: func(t *testing.T, path string, now time.Time) {
				t.Helper()
				state := record{
					FormatVersion: formatVersion,
					Region:        id,
					Lease:         Lease{Epoch: 2, Owner: "node-a", State: region.Migrating, ExpiresAt: now.Add(time.Minute)},
				}
				checksum, err := state.digest()
				if err != nil {
					t.Fatal(err)
				}
				state.Checksum = checksum
				if err := persist.WriteJSON(path, state); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
			directory := t.TempDir()
			store, service := openTestAuthority(t, directory, &now)
			if _, err := service.Acquire(ctx, "node-a", id, time.Minute); err != nil {
				t.Fatal(err)
			}
			path := store.path(id)
			if err := store.Close(); err != nil {
				t.Fatal(err)
			}
			testCase.corrupt(t, path, now)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			_, service = openTestAuthority(t, directory, &now)
			_, err = service.Acquire(ctx, "node-b", id, time.Minute)
			if err == nil || errors.Is(err, ErrMigrationRequired) || errors.Is(err, region.ErrNotOwner) {
				t.Fatalf("corrupt authority record produced a domain result: %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("corrupt authority record was overwritten")
			}
		})
	}
}

func TestDuplicatePrimaryStoreLockIsRejected(t *testing.T) {
	directory := t.TempDir()
	first, err := NewStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	duplicate, err := NewStore(directory)
	if err == nil {
		_ = duplicate.Close()
		t.Fatal("expected duplicate primary lock rejection")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewStore(directory)
	if err != nil {
		t.Fatalf("expected lock to be released on close: %v", err)
	}
	defer reopened.Close()
}

// testFootprint mirrors the JVM tick footprint: every Region a center Region
// tick may mutate. The centers 100/100 and 104/100 leave an unowned column at
// X=102 between their disjoint 3x3 sets.
func testFootprint(centerX, centerZ int) []region.ID {
	ids := make([]region.ID, 0, 9)
	for x := centerX - 1; x <= centerX+1; x++ {
		for z := centerZ - 1; z <= centerZ+1; z++ {
			ids = append(ids, region.ID{World: "minecraft:overworld", X: x, Z: z})
		}
	}
	return ids
}

func acquireTestFootprint(t *testing.T, ctx context.Context, service *Service, nodeID string, ids []region.ID, duration time.Duration) map[region.ID]Lease {
	t.Helper()
	leases := make(map[region.ID]Lease, len(ids))
	for _, id := range ids {
		lease, err := service.Acquire(ctx, nodeID, id, duration)
		if err != nil {
			t.Fatalf("acquire %s for %s: %v", id, nodeID, err)
		}
		leases[id] = lease
	}
	return leases
}

func countTestAuthorityRecords(t *testing.T, root string) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && entry.Name() == "authority.json" {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return count
}

func checkTestEpochFenced(t *testing.T, ctx context.Context, service *Service, id region.ID, nodeID string, epoch uint64) {
	t.Helper()
	if _, err := service.Renew(ctx, nodeID, id, epoch, time.Second); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("%s renewed fenced epoch %d of %s: got %v, want %v", nodeID, epoch, id, err, region.ErrStaleEpoch)
	}
	if _, err := service.AuthorizeWrite(ctx, nodeID, id, epoch); !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("%s wrote with fenced epoch %d of %s: got %v, want %v", nodeID, epoch, id, err, region.ErrStaleEpoch)
	}
}

func TestDisjointFootprintsHaveExclusiveIndependentRecords(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	store, service := openTestAuthority(t, t.TempDir(), &now)
	left := testFootprint(100, 100)
	right := testFootprint(104, 100)
	const leftOwner, rightOwner = "node-a", "node-b"
	leftDuration, rightDuration := time.Minute, 2*time.Minute

	all := make([]region.ID, 0, len(left)+len(right))
	distinct := make(map[region.ID]struct{}, len(left)+len(right))
	for _, ids := range [][]region.ID{left, right} {
		for _, id := range ids {
			if _, exists := distinct[id]; exists {
				t.Fatalf("fixture footprints overlap at %s", id)
			}
			distinct[id] = struct{}{}
			all = append(all, id)
		}
	}
	if len(distinct) != 18 {
		t.Fatalf("expected 18 independent Regions, got %d", len(distinct))
	}

	leftLeases := acquireTestFootprint(t, ctx, service, leftOwner, left, leftDuration)
	rightLeases := acquireTestFootprint(t, ctx, service, rightOwner, right, rightDuration)
	for _, side := range []struct {
		ids      []region.ID
		leases   map[region.ID]Lease
		owner    string
		duration time.Duration
	}{
		{ids: left, leases: leftLeases, owner: leftOwner, duration: leftDuration},
		{ids: right, leases: rightLeases, owner: rightOwner, duration: rightDuration},
	} {
		for _, id := range side.ids {
			lease := side.leases[id]
			if lease.Epoch != 1 || lease.Owner != side.owner || lease.State != region.Leader ||
				!lease.ExpiresAt.Equal(now.Add(side.duration)) {
				t.Fatalf("unexpected lease for %s: %+v", id, lease)
			}
		}
	}

	paths := make(map[string]region.ID, len(all))
	for _, id := range all {
		path := store.path(id)
		if previous, exists := paths[path]; exists {
			t.Fatalf("Regions %s and %s share authority path %s", previous, id, path)
		}
		paths[path] = id
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("missing authority record for %s: %v", id, err)
		}
	}
	if count := countTestAuthorityRecords(t, store.root); count != 18 {
		t.Fatalf("expected 18 authority records, got %d", count)
	}

	// A live lease stays exclusive even when the competing acquisition comes
	// from an adjacent footprint.
	for _, id := range left {
		if _, err := service.Acquire(ctx, rightOwner, id, time.Minute); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("%s acquired overlapping Region %s: got %v, want %v", rightOwner, id, err, region.ErrNotOwner)
		}
	}
	for _, id := range right {
		if _, err := service.Acquire(ctx, leftOwner, id, time.Minute); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("%s acquired overlapping Region %s: got %v, want %v", leftOwner, id, err, region.ErrNotOwner)
		}
	}
	// A third footprint centered at 102/100 overlaps both owners at X=101 and
	// X=103. Its held Regions must reject the newcomer without disturbing the
	// existing records; X=102 remains an independent, free record.
	for _, id := range testFootprint(102, 100) {
		if _, held := distinct[id]; !held {
			continue
		}
		if _, err := service.Acquire(ctx, "node-c", id, time.Minute); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("node-c acquired held Region %s: got %v, want %v", id, err, region.ErrNotOwner)
		}
	}
	for _, side := range []struct {
		ids      []region.ID
		owner    string
		duration time.Duration
	}{
		{ids: left, owner: leftOwner, duration: leftDuration},
		{ids: right, owner: rightOwner, duration: rightDuration},
	} {
		for _, id := range side.ids {
			state, err := store.load(id)
			if err != nil {
				t.Fatal(err)
			}
			if state.Epoch != 1 || state.Owner != side.owner || state.State != region.Leader ||
				!state.ExpiresAt.Equal(now.Add(side.duration)) || state.Handoff != nil {
				t.Fatalf("rejected overlapping acquisitions changed %s: %+v", id, state)
			}
		}
	}
}

func TestRepeatedHandoffAlternatesOwnersWithMonotonicEpochs(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()

	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if initial.Epoch != 1 || initial.Owner != "node-a" || initial.State != region.Leader {
		t.Fatalf("unexpected initial lease: %+v", initial)
	}
	lease := initial
	legs := []struct {
		source   string
		target   string
		duration time.Duration
	}{
		{source: "node-a", target: "node-b", duration: 90 * time.Second},
		{source: "node-b", target: "node-a", duration: 2 * time.Minute},
		{source: "node-a", target: "node-b", duration: time.Minute},
	}
	for index, leg := range legs {
		// The fake clock advances through the same persisted drain boundary a
		// wall-clock authority would enforce, without a slow test.
		now = now.Add(10 * time.Second)
		oldEpoch := lease.Epoch
		oldExpiry := lease.ExpiresAt
		wantEpoch := oldEpoch + 1

		prepared, err := service.Prepare(ctx, leg.source, id, oldEpoch, leg.target, leg.duration)
		if err != nil {
			t.Fatalf("leg %d prepare %s -> %s: %v", index, leg.source, leg.target, err)
		}
		if prepared.Epoch != wantEpoch || prepared.Source != leg.source || prepared.Target != leg.target ||
			prepared.Activated || !prepared.DrainUntil.Equal(oldExpiry) {
			t.Fatalf("leg %d unexpected prepared plan: %+v", index, prepared)
		}

		// Prepare advances the persisted epoch immediately, so both the old
		// source epoch and the unactivated target epoch are fenced.
		checkTestEpochFenced(t, ctx, service, id, leg.source, oldEpoch)
		if _, err := service.Renew(ctx, leg.source, id, wantEpoch, time.Minute); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d source renewed a migrating lease: %v", index, err)
		}
		if _, err := service.AuthorizeWrite(ctx, leg.source, id, wantEpoch); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d source wrote a migrating lease: %v", index, err)
		}
		if _, err := service.Renew(ctx, leg.target, id, wantEpoch, time.Minute); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d target renewed before activation: %v", index, err)
		}
		if _, err := service.AuthorizeWrite(ctx, leg.target, id, wantEpoch); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d target wrote before activation: %v", index, err)
		}
		if _, err := service.Acquire(ctx, leg.source, id, time.Minute); !errors.Is(err, ErrMigrationRequired) {
			t.Fatalf("leg %d source reacquired a migrating Region: %v", index, err)
		}
		if _, err := service.Acquire(ctx, leg.target, id, time.Minute); !errors.Is(err, ErrMigrationRequired) {
			t.Fatalf("leg %d target acquired a migrating Region: %v", index, err)
		}

		if _, err := service.Join(ctx, leg.source, prepared); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d source joined its own handoff: %v", index, err)
		}
		joined, err := service.Join(ctx, leg.target, prepared)
		if err != nil {
			t.Fatalf("leg %d join %s: %v", index, leg.target, err)
		}
		if joined.Epoch != wantEpoch || joined.Source != leg.source || joined.Target != leg.target ||
			joined.Activated || !joined.DrainUntil.Equal(oldExpiry) {
			t.Fatalf("leg %d unexpected joined plan: %+v", index, joined)
		}

		now = prepared.DrainUntil.Add(-time.Nanosecond)
		if _, err := service.Activate(ctx, leg.target, joined); !errors.Is(err, ErrLeaseDraining) {
			t.Fatalf("leg %d activated before drain: %v", index, err)
		}
		now = prepared.DrainUntil
		activated, err := service.Activate(ctx, leg.target, joined)
		if err != nil {
			t.Fatalf("leg %d activate %s: %v", index, leg.target, err)
		}
		if !activated.Activated || activated.Epoch != wantEpoch || activated.Source != leg.source ||
			activated.Target != leg.target || !activated.DrainUntil.Equal(oldExpiry) {
			t.Fatalf("leg %d unexpected activated plan: %+v", index, activated)
		}

		// Activation fences every older epoch for both workers while granting
		// the target epoch to the new owner only after the drain deadline.
		checkTestEpochFenced(t, ctx, service, id, leg.source, oldEpoch)
		checkTestEpochFenced(t, ctx, service, id, leg.target, oldEpoch)
		if _, err := service.Renew(ctx, leg.source, id, wantEpoch, time.Second); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d old source renewed the target epoch: %v", index, err)
		}
		if _, err := service.AuthorizeWrite(ctx, leg.source, id, wantEpoch); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d old source wrote the target epoch: %v", index, err)
		}
		authorized, err := service.AuthorizeWrite(ctx, leg.target, id, wantEpoch)
		if err != nil {
			t.Fatalf("leg %d target wrote the activated epoch: %v", index, err)
		}
		if authorized.Epoch != wantEpoch || authorized.Owner != leg.target || authorized.State != region.Leader {
			t.Fatalf("leg %d unexpected authorized lease: %+v", index, authorized)
		}
		renewed, err := service.Renew(ctx, leg.target, id, wantEpoch, time.Second)
		if err != nil {
			t.Fatalf("leg %d target renewed the activated epoch: %v", index, err)
		}
		if renewed.Epoch != wantEpoch || renewed.Owner != leg.target || renewed.State != region.Leader {
			t.Fatalf("leg %d unexpected target lease: %+v", index, renewed)
		}
		if _, err := service.Acquire(ctx, leg.source, id, time.Minute); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d old source acquired the active lease: %v", index, err)
		}
		retry, err := service.Acquire(ctx, leg.target, id, time.Minute)
		if err != nil {
			t.Fatalf("leg %d target acquire retry: %v", index, err)
		}
		if retry.Epoch != wantEpoch || retry.Owner != leg.target || !retry.ExpiresAt.Equal(renewed.ExpiresAt) {
			t.Fatalf("leg %d acquire retry changed the lease: %+v", index, retry)
		}

		if _, err := service.Complete(ctx, leg.target, activated); !errors.Is(err, region.ErrNotOwner) {
			t.Fatalf("leg %d target completed its own handoff: %v", index, err)
		}
		completed, err := service.Complete(ctx, leg.source, activated)
		if err != nil {
			t.Fatalf("leg %d complete by %s: %v", index, leg.source, err)
		}
		if completed.Epoch != wantEpoch || completed.Owner != leg.target ||
			completed.State != region.Leader || !completed.ExpiresAt.Equal(renewed.ExpiresAt) {
			t.Fatalf("leg %d unexpected completed lease: %+v", index, completed)
		}
		if _, err := service.Complete(ctx, leg.source, activated); !errors.Is(err, ErrMigrationRequired) {
			t.Fatalf("leg %d completion replay was accepted: %v", index, err)
		}
		// Completion keeps the old epoch fenced and the new owner writable.
		checkTestEpochFenced(t, ctx, service, id, leg.source, oldEpoch)
		afterComplete, err := service.AuthorizeWrite(ctx, leg.target, id, wantEpoch)
		if err != nil {
			t.Fatalf("leg %d target lost the completed epoch: %v", index, err)
		}
		if afterComplete.Owner != leg.target || afterComplete.Epoch != wantEpoch {
			t.Fatalf("leg %d completed authorization changed owner: %+v", index, afterComplete)
		}

		if completed.Epoch != lease.Epoch+1 || !completed.ExpiresAt.After(lease.ExpiresAt) {
			t.Fatalf("leg %d epoch or lease lifetime ran backwards: before=%+v after=%+v", index, lease, completed)
		}
		lease = completed
	}
	if lease.Epoch != 4 || lease.Owner != "node-b" || lease.State != region.Leader {
		t.Fatalf("repeated handoff ended in an unexpected lease: %+v", lease)
	}
}
