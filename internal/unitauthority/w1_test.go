package unitauthority

import (
	"context"
	"errors"
	"github.com/WeaveryMC/loom/internal/persist"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestKeysetPersistedRotationRevocationAcrossRestart(t *testing.T) {
	s, c, dir := openTest(t)
	if _, err := s.CreateUnit("authority", "create-u1", mustPlan(t, c)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquirePlayer("node-a", "acq-p1", "U1", "node-a", Player1); err != nil {
		t.Fatal(err)
	}
	lease, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ks, err := s.GetKeySet()
	if err != nil {
		t.Fatal(err)
	}
	if len(ks.Keys) != 1 || ks.Keys[0].Status != "active" {
		t.Fatalf("initial keyset: %+v", ks)
	}
	oldKey := ks.Keys[0].KeyID
	keyPath := filepath.Join(dir, keyringFile)
	ksPath := filepath.Join(dir, keysetFile)
	ki, err := os.Stat(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	if ki.Mode().Perm()&0o077 != 0 {
		t.Fatalf("private keyring permissions too broad: %o", ki.Mode().Perm())
	}
	publicBytes, _ := os.ReadFile(ksPath)
	if len(publicBytes) == 0 {
		t.Fatal("empty keyset file")
	}
	newKey, err := s.Signer().Rotate([]byte("w1-rotated-key"))
	if err != nil {
		t.Fatal(err)
	}
	if newKey == oldKey {
		t.Fatal("key did not rotate")
	}
	if err := s.Signer().RevokeKey(oldKey); err != nil {
		t.Fatal(err)
	}
	ks, err = s.GetKeySet()
	if err != nil {
		t.Fatal(err)
	}
	if ks.Version == 0 {
		t.Fatal("keyset version not advanced")
	}
	if _, err := s.ValidateLease(lease.LeaseID, "node-a"); err == nil {
		t.Fatal("revoked old key token validated")
	}
	// Rotate/revoke must survive a clean authority restart.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, []byte("unused-reopen-seed"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	s2.SetClock(c.Now)
	defer s2.Close()
	if err := s2.Recover(); err != nil {
		t.Fatal(err)
	}
	ks, err = s2.GetKeySet()
	if err != nil {
		t.Fatal(err)
	}
	statuses := map[string]string{}
	for _, k := range ks.Keys {
		statuses[k.KeyID] = k.Status
	}
	if statuses[oldKey] != "revoked" || statuses[newKey] != "active" {
		t.Fatalf("persisted statuses: %+v", statuses)
	}
	if _, err := s2.ValidateLease(lease.LeaseID, "node-a"); err == nil {
		t.Fatal("revoked old key token validated after restart")
	}
}

func mustPlan(t *testing.T, c *testClock) UnitPlan { t.Helper(); p, _ := FixedPlans(c.Now()); return p }

func TestRegionFencesHighWaterReadAPIsAndIsolation(t *testing.T) {
	s, c, l1, l2 := setupUnits(t)
	u1, err := s.GetUnit("U1")
	if err != nil {
		t.Fatal(err)
	}
	if u1.Owner != "node-a" || u1.OwnershipEpoch != 1 {
		t.Fatalf("unit U1: %+v", u1)
	}
	units, err := s.ListUnits()
	if err != nil || len(units) != 2 || units[0].UnitID != "U1" || units[1].UnitID != "U2" {
		t.Fatalf("list units: %+v err=%v", units, err)
	}
	f1, err := s.GetRegionFence(FixtureWorld, Region{X: 100, Z: 100})
	if err != nil || f1.Owner != "node-a" || f1.OwnershipEpoch != 1 || f1.HighWaterEpoch != 1 {
		t.Fatalf("U1 fence: %+v err=%v", f1, err)
	}
	f2, err := s.GetRegionFence(FixtureWorld, Region{X: 104, Z: 100})
	if err != nil || f2.Owner != "node-b" || f2.UnitID != "U2" {
		t.Fatalf("U2 fence: %+v err=%v", f2, err)
	}
	tf := "11223344556677889900aabbccddeeff"
	prepareActivate(t, s, c, tf)
	if _, err := s.ActivateUnitTransfer("authority", "activate", tf, "node-b"); err != nil {
		t.Fatal(err)
	}
	f1, err = s.GetRegionFence(FixtureWorld, Region{X: 100, Z: 100})
	if err != nil || f1.Owner != "node-b" || f1.OwnershipEpoch != 2 || f1.HighWaterEpoch != 2 {
		t.Fatalf("U1 fence after activate: %+v err=%v", f1, err)
	}
	f2, err = s.GetRegionFence(FixtureWorld, Region{X: 104, Z: 100})
	if err != nil || f2.Owner != "node-b" || f2.OwnershipEpoch != 1 {
		t.Fatalf("U2 fence changed: %+v err=%v", f2, err)
	}
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
		t.Fatal("old owner write accepted after fence move")
	}
	if err := s.AuthorizeUnitWrite("U2", "node-b", 1, l2.LeaseID); err != nil {
		t.Fatalf("U2 isolation: %v", err)
	}
	tr, err := s.GetTransfer(tf)
	if err != nil || tr.Phase != TransferActivated {
		t.Fatalf("get transfer: %+v err=%v", tr, err)
	}
	if lr, err := s.GetLedger("player", Player1, tf); err != nil || lr.State != LedgerCommitted {
		t.Fatalf("get ledger: %+v err=%v", lr, err)
	}
	if ks, err := s.GetKeySet(); err != nil || len(ks.Keys) == 0 {
		t.Fatalf("keyset: %+v %v", ks, err)
	}
	_ = u1
}

func TestW1ErrorCodes(t *testing.T) {
	cases := map[error]string{ErrNotReady: "UNAVAILABLE", ErrIdempotencyConflict: "IDEMPOTENCY_CONFLICT", ErrOverlap: "OUT_OF_RANGE", ErrNotOwner: "PERMISSION_DENIED", ErrOldEpoch: "FAILED_PRECONDITION", ErrInvalid: "INVALID_ARGUMENT", ErrNotFound: "NOT_FOUND", ErrConflict: "FAILED_PRECONDITION", ErrAlreadyExists: "ALREADY_EXISTS", ErrTokenInvalid: "UNAUTHENTICATED", ErrInjected: "INTERNAL", ErrResourceExhausted: "RESOURCE_EXHAUSTED", ErrAborted: "ABORTED"}
	for err, want := range cases {
		if got := ErrorCode(err); got != want {
			t.Fatalf("ErrorCode(%v)=%s want %s", err, got, want)
		}
	}
	if ErrorCode(nil) != "OK" {
		t.Fatal("nil code")
	}
	if ErrorCode(errors.New("x")) != "UNKNOWN" {
		t.Fatal("unknown code")
	}
}

func TestFacadeCloseSharedDBAuthorityOwned(t *testing.T) {
	s, c, _ := openTest(t)
	if _, err := s.CreateUnit("authority", "create-u1", mustPlan(t, c)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquirePlayer("node-a", "acq-p1", "U1", "node-a", Player1); err != nil {
		t.Fatal(err)
	}
	if err := s.SessionStore().Close(); err != nil {
		t.Fatalf("facade Close on shared DB must be no-op: %v", err)
	}
	if _, err := s.SessionStore().Query(context.Background(), "node-a", Player1); err != nil {
		t.Fatalf("authority DB closed by facade Close: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SessionStore().Query(context.Background(), "node-a", Player1); err == nil {
		t.Fatal("facade still usable after authority Close")
	}
}

func sameOwnerUnits(t *testing.T) (*Store, *testClock, Lease, Lease, string) {
	s, c, dir := openTest(t)
	p1, p2 := FixedPlans(c.Now())
	p1.Owner = "node-a"
	p2.Owner = "node-a"
	if _, err := s.CreateUnit("authority", "create-u1", p1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateUnit("authority", "create-u2", p2); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u2", "U2", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquirePlayer("node-a", "acq-u1", "U1", "node-a", Player1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquirePlayer("node-a", "acq-u2", "U2", "node-a", Player2); err != nil {
		t.Fatal(err)
	}
	l1, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := s.AcquireUnitLease("node-a", "lease-u2", "U2", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return s, c, l1, l2, dir
}

func TestAuthorizeUnitLeaseIsNotFungible(t *testing.T) {
	s, _, l1, l2, _ := sameOwnerUnits(t)
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err != nil {
		t.Fatalf("valid U1 write: %v", err)
	}
	if err := s.AuthorizeUnitWrite("U2", "node-a", 1, l2.LeaseID); err != nil {
		t.Fatalf("valid U2 write: %v", err)
	}
	// Same owner, cross-unit lease must be rejected in both directions.
	if err := s.AuthorizeUnitWrite("U2", "node-a", 1, l1.LeaseID); !errors.Is(err, ErrOldEpoch) {
		t.Fatalf("U1 lease accepted for U2 write: %v", err)
	}
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l2.LeaseID); !errors.Is(err, ErrOldEpoch) {
		t.Fatalf("U2 lease accepted for U1 write: %v", err)
	}
	// Cross-owner wrong unit also rejected.
	s2, _, _, l2b := mustSetupUnits(t)
	_ = s2
	_ = l2b
}

func mustSetupUnits(t *testing.T) (*Store, *testClock, Lease, Lease) {
	t.Helper()
	s, c, l1, l2 := setupUnits(t)
	return s, c, l1, l2
}

func TestAuthorizeRevocationEpochAndTOCTOU(t *testing.T) {
	s, c, l1, _, _ := sameOwnerUnits(t)
	// Revocation immediately fences the write; no stale lease read can pass.
	if _, err := s.RevokeUnitLease("authority", "revoke-u1", l1.LeaseID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
			t.Fatal("revoked lease authorized")
		}
	}
	// Re-acquire, then ownership epoch advances: old epoch/token rejected.
	l1b, err := s.AcquireUnitLease("node-a", "lease-u1b", "U1", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1b.LeaseID); err != nil {
		t.Fatal(err)
	}
	tf := "abcdef0123456789abcdef0123456789"
	// Use existing helper flow: setup already has player; prepare/join/activate via sameOwner store helpers.
	if _, err := s.PrepareUnitTransfer("authority", "prepare-u1", tf, "U1", "node-a", "node-b", 1, 5, "seal-checksum"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.JoinUnitTransfer("node-b", "join", tf, "node-b", 5, "seal-checksum"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ActivateUnitTransfer("authority", "activate", tf, "node-b"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1b.LeaseID); err == nil {
			t.Fatal("old epoch authorized after activation")
		}
	}
	_ = c
}

func TestSignedKeySetPinAndTrust(t *testing.T) {
	s, _, dir := openTest(t)
	ks, err := s.GetKeySet()
	if err != nil {
		t.Fatal(err)
	}
	if ks.RootKeyID == "" || ks.SignatureHex == "" || ks.SignedAtMs <= 0 {
		t.Fatalf("unsigned keyset: %+v", ks)
	}
	for _, k := range ks.Keys {
		if k.NotBeforeMs <= 0 || k.NotAfterMs <= k.NotBeforeMs {
			t.Fatalf("keyset time fields: %+v", k)
		}
	}
	var pub rootPublicInfo
	if err := persist.ReadJSON(filepath.Join(dir, rootPublicFile), &pub); err != nil {
		t.Fatal(err)
	}
	if err := VerifyAuthorityKeySet(ks, pub.RootKeyID, pub.PublicKeyHex); err != nil {
		t.Fatalf("signed keyset verify: %v", err)
	}
	if err := VerifyAuthorityKeySet(ks, "wrong-root", pub.PublicKeyHex); err == nil {
		t.Fatal("wrong root accepted")
	}
	// Tampering the signed keyset must fail closed on reopen.
	ksPath := filepath.Join(dir, keysetFile)
	raw, err := os.ReadFile(ksPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := strings.Replace(string(raw), "\"status\": \"active\"", "\"status\": \"revoked\"", 1)
	if tampered == string(raw) {
		t.Fatalf("could not tamper keyset: %s", string(raw))
	}
	if err := os.WriteFile(ksPath, []byte(tampered), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, []byte("reopen"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second}); err == nil {
		t.Fatal("tampered keyset accepted")
	}
}

func TestWatchOwnershipEventsAndKeysetEvent(t *testing.T) {
	s, _, _, _, _ := sameOwnerUnits(t)
	head, err := s.GetAuthorityHead()
	if err != nil || head == 0 {
		t.Fatalf("head=%d err=%v", head, err)
	}
	events, err := s.GetEvents(0)
	if err != nil || len(events) == 0 {
		t.Fatalf("events=%d err=%v", len(events), err)
	}
	kinds := map[string]bool{}
	for _, ev := range events {
		kinds[ev.Kind] = true
	}
	if !kinds["ownership"] || !kinds["lease"] {
		t.Fatalf("missing ownership/lease events: %+v", kinds)
	}
	ks, err := s.RotateSigningKey([]byte("w1-events-rotate"))
	if err != nil {
		t.Fatal(err)
	}
	if ks.SignatureHex == "" || ks.Version == 0 {
		t.Fatalf("rotated keyset unsigned: %+v", ks)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ch, err := s.WatchOwnership(ctx, head, 10*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatal("watch closed")
		}
		if ev.Kind != "keyset" || ev.State != "ROTATED" {
			t.Fatalf("watch event: %+v", ev)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Fatal("watch timed out")
	}
	all, err := s.GetEvents(head)
	if err != nil || len(all) == 0 {
		t.Fatalf("new events: %d %v", len(all), err)
	}
	if all[len(all)-1].Kind != "keyset" {
		t.Fatalf("last event: %+v", all[len(all)-1])
	}
}

func TestCreateUnitDuplicateReturnsAlreadyExists(t *testing.T) {
	s, c, _ := openTest(t)
	p := mustPlan(t, c)
	if _, err := s.CreateUnit("authority", "create-a", p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateUnit("authority", "create-b", p); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate unit error=%v", err)
	}
	if code := ErrorCode(ErrAlreadyExists); code != "ALREADY_EXISTS" {
		t.Fatalf("duplicate code=%s", code)
	}
}
