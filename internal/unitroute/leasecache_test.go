package unitroute

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func TestW2G2LeaseCacheNoMintTTLAndEviction(t *testing.T) {
	l := newLab(t)
	l.setupActive()
	l1, err := l.leases.Get("U1")
	if err != nil {
		t.Fatal(err)
	}
	replay, err := l.leases.ForwardAcquire("node-a", "lease-u1", "U1", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if replay.LeaseID != l1.LeaseID || replay.Token != l1.Token || !replay.ExpiresAt.Equal(l1.ExpiresAt) {
		t.Fatalf("same request_id replay changed token/expiry: %+v vs %+v", replay, l1)
	}
	l.leases.mu.Lock()
	expiry := l.leases.entries["U1"].cacheExpiresAt
	l.leases.mu.Unlock()
	if expiry.After(l1.ExpiresAt) {
		t.Fatalf("cache TTL extended past token expiry: %v > %v", expiry, l1.ExpiresAt)
	}

	// Cache TTL is short (5s); the authority token is still valid at 30s, and
	// ForwardValidate re-caches the same authority token without extending it.
	l.clock.Advance(5 * time.Second)
	if _, err := l.leases.Get("U1"); !errors.Is(err, ErrLeaseMissing) {
		t.Fatalf("cache TTL did not expire: %v", err)
	}
	again, err := l.leases.ForwardValidate(l1.LeaseID, "node-a")
	if err != nil {
		t.Fatal(err)
	}
	if again.LeaseID != l1.LeaseID || !again.ExpiresAt.Equal(l1.ExpiresAt) || again.Token != l1.Token {
		t.Fatalf("validate changed authority token: %+v vs %+v", again, l1)
	}
	// Health/readiness stubs also have short TTLs; refresh them before checking the route.
	l.health.Set("node-a", true)
	l.health.Set("node-b", true)
	l.setAllReady("U1", "node-a", 1, true)
	l.setAllReady("U2", "node-b", 1, true)
	u2, err := l.store.GetUnit("U2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.leases.ForwardValidate(u2.LeaseID, "node-b"); err != nil {
		t.Fatal(err)
	}
	if err := l.routes.Refresh(); err != nil {
		t.Fatal(err)
	}
	l.activeEntry("U1")

	// Forged/extended/old-version leases are rejected; there is no mint API.
	for _, mutate := range []func(*unitauthority.Lease){
		func(x *unitauthority.Lease) { x.ExpiresAt = x.ExpiresAt.Add(time.Hour) },
		func(x *unitauthority.Lease) { x.Token = "not-a-token" },
		func(x *unitauthority.Lease) { x.Epoch++ },
		func(x *unitauthority.Lease) { x.AuthorityVersion++ },
	} {
		bad := again
		mutate(&bad)
		if err := l.leases.Put(bad); err == nil {
			t.Fatalf("forged lease accepted: %+v", bad)
		}
	}
	if err := l.leases.Put(again); err != nil {
		t.Fatalf("valid re-cache rejected: %v", err)
	}

	// Signed keyset and pinned root are required; tampering fails closed.
	ks, err := l.store.GetKeySet()
	if err != nil {
		t.Fatal(err)
	}
	tampered := ks
	tampered.SignatureHex = strings.Repeat("00", 64)
	if _, err := NewPublicLeaseVerifier(tampered, l.pin.RootKeyID, l.pin.PublicKeyHex); !errors.Is(err, ErrKeysetInvalid) {
		t.Fatalf("tampered keyset accepted: %v", err)
	}
	if _, err := NewPublicLeaseVerifier(ks, "wrong-root", l.pin.PublicKeyHex); !errors.Is(err, ErrKeysetInvalid) {
		t.Fatalf("wrong pin accepted: %v", err)
	}

	// Authority unavailability: no new lease is minted/cached.
	before := l.leases.Len()
	l.toggled.down = true
	if _, err := l.leases.ForwardAcquire("node-a", "down-acq", "U1", "node-a", 30*time.Second); err == nil {
		t.Fatal("acquire succeeded while authority down")
	}
	if l.leases.Len() != before {
		t.Fatalf("cache size changed while authority down: %d -> %d", before, l.leases.Len())
	}
	l.toggled.down = false

	// Renew changes authority version/token; old cache entry is replaced and cannot be replayed.
	renewed, err := l.leases.ForwardRenew("node-a", "ren-u1", again.LeaseID, "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if renewed.AuthorityVersion <= again.AuthorityVersion || renewed.Token == again.Token {
		t.Fatalf("renew did not advance version/token: %+v", renewed)
	}
	if err := l.leases.Put(again); err == nil {
		t.Fatal("old lease version re-cached after renew")
	}

	// Revocation event immediately evicts the token and takes the route down.
	l2, err := l.leases.Get("U2")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.leases.ForwardRevoke("authority", "rev-u2", l2.LeaseID); err != nil {
		t.Fatal(err)
	}
	if _, err := l.leases.Get("U2"); !errors.Is(err, ErrLeaseMissing) {
		t.Fatalf("revoked token still cached: %v", err)
	}
	events, err := l.store.GetEvents(0)
	if err != nil {
		t.Fatal(err)
	}
	var rev *unitauthority.AuthorityEvent
	for i := range events {
		if events[i].Kind == "lease" && events[i].LeaseID == l2.LeaseID && events[i].State == "REVOKED" {
			rev = &events[i]
		}
	}
	if rev == nil {
		t.Fatal("missing lease REVOKED event")
	}
	if err := l.routes.ApplyEvent(*rev); err != nil {
		t.Fatal(err)
	}
	if e, _ := l.routes.Entry("U2"); e.State != RouteUnavailable || e.Ready || e.Reason == "" {
		t.Fatalf("revoked route still active: %+v", e)
	}
	if _, err := l.routes.LookupUnit("U2", nil); !errors.Is(err, ErrRouteUnavailable) {
		t.Fatalf("revoked route served: %v", err)
	}
}
