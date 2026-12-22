package unitauthority

import (
	"context"
	"errors"
	"os"
	"path/filepath"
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
	ks := s.GetKeyset()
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
	ks = s.GetKeyset()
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
	ks = s2.GetKeyset()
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
	if ks := s.GetKeyset(); len(ks.Keys) == 0 {
		t.Fatal("empty keyset")
	}
	_ = u1
}

func TestW1ErrorCodes(t *testing.T) {
	cases := map[error]string{ErrNotReady: "UNAVAILABLE", ErrIdempotencyConflict: "IDEMPOTENCY_CONFLICT", ErrOverlap: "OUT_OF_RANGE", ErrNotOwner: "PERMISSION_DENIED", ErrOldEpoch: "FAILED_PRECONDITION", ErrInvalid: "INVALID_ARGUMENT", ErrNotFound: "NOT_FOUND"}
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
