package authority

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

type leaseResult struct {
	lease Lease
	err   error
}

func waitForLeaseResult(t *testing.T, results <-chan leaseResult) leaseResult {
	t.Helper()
	select {
	case result := <-results:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for lease operation")
		return leaseResult{}
	}
}

func requireLeaseBlocked(t *testing.T, results <-chan leaseResult) {
	t.Helper()
	select {
	case result := <-results:
		t.Fatalf("lease operation completed before its order boundary opened: %+v", result)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestWarmAuthorizeWriteDoesNotReadAuthorityFile(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	store, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	lease, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(store.path(id)); err != nil {
		t.Fatal(err)
	}
	authorized, err := service.AuthorizeWrite(ctx, "node-a", id, lease.Epoch)
	if err != nil {
		t.Fatalf("warm authorization tried to reload authority JSON: %v", err)
	}
	if authorized.Epoch != lease.Epoch || !authorized.ExpiresAt.Equal(lease.ExpiresAt) {
		t.Fatalf("unexpected warm snapshot: %+v", authorized)
	}
	if err := service.WithWritableLease(ctx, "node-a", id, lease.Epoch, func(authorize func() error) error {
		return authorize()
	}); err != nil {
		t.Fatalf("bbolt authorization callback tried to reload authority JSON: %v", err)
	}
}

func TestRenewDoesNotWaitForAdmittedCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCommit := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCommit()
	commit := make(chan error, 1)
	go func() {
		commit <- service.WithWritableLease(ctx, "node-a", id, initial.Epoch, func(authorize func() error) error {
			if err := authorize(); err != nil {
				return err
			}
			close(entered)
			<-release
			return nil
		})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not enter its durable section")
	}

	renewed := make(chan leaseResult, 1)
	go func() {
		lease, err := service.Renew(ctx, "node-a", id, initial.Epoch, 2*time.Minute)
		renewed <- leaseResult{lease: lease, err: err}
	}()
	result := waitForLeaseResult(t, renewed)
	if result.err != nil {
		t.Fatalf("renewal waited for the admitted commit: %v", result.err)
	}
	if !result.lease.ExpiresAt.Equal(now.Add(2 * time.Minute)) {
		t.Fatalf("unexpected renewal while commit was blocked: %+v", result.lease)
	}

	releaseCommit()
	select {
	case err := <-commit:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not finish")
	}
}

func TestAcquireWaitsForAdmittedCommit(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCommit := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCommit()
	commit := make(chan error, 1)
	go func() {
		commit <- service.WithWritableLease(ctx, "node-a", id, initial.Epoch, func(authorize func() error) error {
			if err := authorize(); err != nil {
				return err
			}
			close(entered)
			<-release
			return nil
		})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not enter its durable section")
	}

	// Once the commit has been admitted, its durable section may finish at the
	// old expiry, but the next owner cannot be granted before that finish.
	now = initial.ExpiresAt
	started := make(chan struct{})
	acquired := make(chan leaseResult, 1)
	go func() {
		close(started)
		lease, err := service.Acquire(ctx, "node-b", id, time.Minute)
		acquired <- leaseResult{lease: lease, err: err}
	}()
	<-started
	requireLeaseBlocked(t, acquired)

	releaseCommit()
	select {
	case err := <-commit:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not finish")
	}
	result := waitForLeaseResult(t, acquired)
	if result.err != nil {
		t.Fatal(result.err)
	}
	if result.lease.Epoch != initial.Epoch+1 || result.lease.Owner != "node-b" {
		t.Fatalf("unexpected lease after ordered commit: %+v", result.lease)
	}
}

func TestRenewPublishesBeforeFailedPersistenceAndRetriesDirty(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	store, service := openTestAuthority(t, directory, &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	persisted := store.write
	injected := errors.New("injected authority persistence failure")
	var fail atomic.Bool
	fail.Store(true)
	store.write = func(path string, state record) error {
		if fail.CompareAndSwap(true, false) {
			return injected
		}
		return persisted(path, state)
	}
	renewed, err := service.Renew(ctx, "node-a", id, initial.Epoch, 2*time.Minute)
	if !errors.Is(err, injected) {
		t.Fatalf("expected persistence failure, got lease=%+v err=%v", renewed, err)
	}
	wantExpiry := now.Add(2 * time.Minute)
	if !renewed.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("failed renewal did not return its published extension: %+v", renewed)
	}
	authorized, err := service.AuthorizeWrite(ctx, "node-a", id, initial.Epoch)
	if err != nil {
		t.Fatalf("published extension was not visible: %v", err)
	}
	if !authorized.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("snapshot lost the dirty extension: %+v", authorized)
	}
	onDisk, err := store.load(id)
	if err != nil {
		t.Fatal(err)
	}
	if !onDisk.ExpiresAt.Equal(initial.ExpiresAt) {
		t.Fatalf("failed persistence unexpectedly changed disk: %+v", onDisk.Lease)
	}

	// A shorter retry cannot shorten the live snapshot. Since it has no new
	// checksum, this also proves that the dirty flag alone forces persistence.
	retried, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Second)
	if err != nil {
		t.Fatalf("dirty renewal retry failed: %v", err)
	}
	if !retried.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("dirty retry shortened the lease: %+v", retried)
	}
	onDisk, err = store.load(id)
	if err != nil {
		t.Fatal(err)
	}
	if !onDisk.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("dirty retry did not persist the published expiry: %+v", onDisk.Lease)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	_, service = openTestAuthority(t, directory, &now)
	restarted, err := service.Acquire(ctx, "node-a", id, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !restarted.ExpiresAt.Equal(wantExpiry) || restarted.Epoch != initial.Epoch {
		t.Fatalf("dirty retry did not survive restart: %+v", restarted)
	}
}

func TestTransitionCannotBeOverwrittenByLateRenew(t *testing.T) {
	for _, transition := range []string{"prepare", "release"} {
		t.Run(transition, func(t *testing.T) {
			ctx := context.Background()
			now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
			store, service := openTestAuthority(t, t.TempDir(), &now)
			id := testRegionID()
			initial, err := service.Acquire(ctx, "node-a", id, time.Minute)
			if err != nil {
				t.Fatal(err)
			}

			persisted := store.write
			entered := make(chan struct{})
			release := make(chan struct{})
			var releaseOnce sync.Once
			releaseRenewal := func() { releaseOnce.Do(func() { close(release) }) }
			defer releaseRenewal()
			var block atomic.Bool
			block.Store(true)
			store.write = func(path string, state record) error {
				if block.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
				return persisted(path, state)
			}
			renewal := make(chan leaseResult, 1)
			go func() {
				lease, err := service.Renew(ctx, "node-a", id, initial.Epoch, 2*time.Minute)
				renewal <- leaseResult{lease: lease, err: err}
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("renewal did not reach persistence")
			}
			wantExpiry := now.Add(2 * time.Minute)
			authorized, err := service.AuthorizeWrite(ctx, "node-a", id, initial.Epoch)
			if err != nil || !authorized.ExpiresAt.Equal(wantExpiry) {
				t.Fatalf("renewal was not published before persistence: lease=%+v err=%v", authorized, err)
			}

			started := make(chan struct{})
			transitionResult := make(chan leaseResult, 1)
			go func() {
				close(started)
				if transition == "prepare" {
					_, err := service.Prepare(ctx, "node-a", id, initial.Epoch, "node-b", time.Minute)
					transitionResult <- leaseResult{err: err}
					return
				}
				lease, err := service.Release(ctx, "node-a", id, initial.Epoch)
				transitionResult <- leaseResult{lease: lease, err: err}
			}()
			<-started
			requireLeaseBlocked(t, transitionResult)
			releaseRenewal()
			if result := waitForLeaseResult(t, renewal); result.err != nil {
				t.Fatal(result.err)
			}
			if result := waitForLeaseResult(t, transitionResult); result.err != nil {
				t.Fatal(result.err)
			}

			current, err := store.snapshot(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			onDisk, err := store.load(id)
			if err != nil {
				t.Fatal(err)
			}
			if current.Checksum != onDisk.Checksum || !current.ExpiresAt.Equal(wantExpiry) {
				t.Fatalf("late renewal diverged from durable transition: memory=%+v disk=%+v", current, onDisk)
			}
			switch transition {
			case "prepare":
				if current.Epoch != initial.Epoch+1 || current.State != region.Migrating || current.Handoff == nil ||
					!current.Handoff.DrainUntil.Equal(wantExpiry) {
					t.Fatalf("late renewal overwrote Prepare: %+v", current)
				}
				if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, MaxLease); !errors.Is(err, region.ErrStaleEpoch) {
					t.Fatalf("late renewal revived the source epoch: %v", err)
				}
			case "release":
				if current.Epoch != initial.Epoch || current.State != region.Follower || current.Handoff != nil {
					t.Fatalf("late renewal overwrote Release: %+v", current)
				}
				if _, err := service.Renew(ctx, "node-a", id, initial.Epoch, MaxLease); !errors.Is(err, region.ErrNotOwner) {
					t.Fatalf("late renewal revived the released leader: %v", err)
				}
			}
			after, err := store.load(id)
			if err != nil {
				t.Fatal(err)
			}
			if after.Checksum != onDisk.Checksum {
				t.Fatalf("rejected late renewal changed durable state: before=%+v after=%+v", onDisk, after)
			}
		})
	}
}

func TestConcurrentRenewKeepsMaximumExpiryAcrossRestart(t *testing.T) {
	ctx := context.Background()
	directory := t.TempDir()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	store, service := openTestAuthority(t, directory, &now)
	id := testRegionID()
	initial, err := service.Acquire(ctx, "node-a", id, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	durations := []time.Duration{time.Second, 15 * time.Second, MaxLease, 30 * time.Second, time.Minute, 2 * time.Minute}
	start := make(chan struct{})
	results := make(chan leaseResult, len(durations))
	var wait sync.WaitGroup
	for _, duration := range durations {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			lease, err := service.Renew(ctx, "node-a", id, initial.Epoch, duration)
			results <- leaseResult{lease: lease, err: err}
		}()
	}
	close(start)
	wait.Wait()
	close(results)
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if result.lease.ExpiresAt.Before(initial.ExpiresAt) {
			t.Fatalf("concurrent renewal shortened the grant: %+v", result.lease)
		}
	}
	wantExpiry := now.Add(MaxLease)
	current, err := service.AuthorizeWrite(ctx, "node-a", id, initial.Epoch)
	if err != nil {
		t.Fatal(err)
	}
	if !current.ExpiresAt.Equal(wantExpiry) {
		t.Fatalf("maximum concurrent extension was lost: got %s want %s", current.ExpiresAt, wantExpiry)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	_, service = openTestAuthority(t, directory, &now)
	restarted, err := service.Renew(ctx, "node-a", id, initial.Epoch, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !restarted.ExpiresAt.Equal(wantExpiry) || restarted.Epoch != initial.Epoch {
		t.Fatalf("restart or shorter renewal lost the maximum expiry: %+v", restarted)
	}
}
