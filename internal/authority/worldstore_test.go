package authority

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

func TestWritableLeaseRequiresLiveLeaseAtTransactionEntry(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	lease, err := service.Acquire(ctx, "node-a", id, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	err = service.WithWritableLease(ctx, "node-a", id, lease.Epoch, func(authorize func() error) error {
		// Model waiting for the database's writer transaction until exactly the expiry.
		now = lease.ExpiresAt
		return authorize()
	})
	if !errors.Is(err, region.ErrLeaseExpired) {
		t.Fatalf("transaction admitted an expired lease: %v", err)
	}
}

func TestWritableLeaseSerializesHandoffWithDurableWork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	now := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	_, service := openTestAuthority(t, t.TempDir(), &now)
	id := testRegionID()
	lease, err := service.Acquire(ctx, "node-a", id, time.Minute)
	if err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	leave := make(chan struct{})
	commitResult := make(chan error, 1)
	go func() {
		commitResult <- service.WithWritableLease(ctx, "node-a", id, lease.Epoch, func(authorize func() error) error {
			if err := authorize(); err != nil {
				return err
			}
			close(entered)
			select {
			case <-leave:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case err := <-commitResult:
		t.Fatalf("write never entered the boundary: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	started := make(chan struct{})
	handoffResult := make(chan error, 1)
	go func() {
		close(started)
		_, err := service.Prepare(ctx, "node-a", id, lease.Epoch, "node-b", time.Minute)
		handoffResult <- err
	}()
	<-started
	select {
	case err := <-handoffResult:
		close(leave)
		t.Fatalf("handoff overtook an admitted transaction: %v", err)
	case <-time.After(50 * time.Millisecond):
		close(leave)
	}
	select {
	case err := <-commitResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case err := <-handoffResult:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	invoked := false
	err = service.WithWritableLease(ctx, "node-a", id, lease.Epoch, func(func() error) error {
		invoked = true
		return nil
	})
	if invoked || !errors.Is(err, region.ErrStaleEpoch) {
		t.Fatalf("retired epoch used durable storage: invoked=%t, err=%v", invoked, err)
	}
}

func TestWorldStorePairingPersistsAndRejectsReplacement(t *testing.T) {
	root := t.TempDir()
	leaseDir := filepath.Join(root, "leases")
	journalDir := filepath.Join(root, "journal")
	now := time.Now()
	store, _ := openTestAuthority(t, leaseDir, &now)
	if err := store.PrepareWorldStoreDirectory(journalDir); err != nil {
		t.Fatal(err)
	}
	if err := store.BindWorldStore(journalDir, [16]byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, _ = openTestAuthority(t, leaseDir, &now)
	if err := store.BindWorldStore(journalDir, [16]byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := store.BindWorldStore(journalDir, [16]byte{2}); err == nil {
		t.Fatal("accepted a replacement journal instance")
	}
	if err := store.BindWorldStore("", [16]byte{}); err == nil {
		t.Fatal("accepted lease-only restart of a bound authority")
	}
	foreign, _ := openTestAuthority(t, filepath.Join(root, "other-leases"), &now)
	if err := foreign.BindWorldStore(journalDir, [16]byte{1}); err == nil {
		t.Fatal("accepted a journal paired with a different authority")
	}
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(leaseDir, alias); err != nil {
		t.Fatal(err)
	}
	if err := store.PrepareWorldStoreDirectory(alias); err == nil {
		t.Fatal("accepted a symlink alias of the authority directory")
	}
}
