package unitauthority

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

type testClock struct{ t time.Time }

func (c *testClock) Now() time.Time          { return c.t }
func (c *testClock) Advance(d time.Duration) { c.t = c.t.Add(d) }

func openTest(t *testing.T) (*Store, *testClock, string) {
	t.Helper()
	dir := t.TempDir()
	c := &testClock{t: time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)}
	s, err := Open(dir, []byte("w05-test-seed"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	s.SetClock(c.Now)
	if err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s, c, dir
}

func setupUnits(t *testing.T) (*Store, *testClock, Lease, Lease) {
	t.Helper()
	s, c, _ := openTest(t)
	u1p, u2p := FixedPlans(c.Now())
	if _, err := s.CreateUnit("authority", "create-u1", u1p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateUnit("authority", "create-u2", u2p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u2", "U2", "node-b"); err != nil {
		t.Fatal(err)
	}
	for i, p := range []string{Player1, Player2} {
		if _, err := s.AcquirePlayer("node-a", "acq-"+p, "U1", "node-a", p); err != nil {
			t.Fatalf("acquire %s: %v", p, err)
		}
		_ = i
	}
	if _, err := s.AcquirePlayer("node-b", "acq-P3", "U2", "node-b", Player3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BindEntity("node-a", "bind-E1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	l1, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := s.AcquireUnitLease("node-b", "lease-u2", "U2", "node-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return s, c, l1, l2
}

func sessionOf(t *testing.T, s *Store, player string) session.Record {
	t.Helper()
	var rec session.Record
	if err := s.db.View(func(tx *bolt.Tx) error {
		var ok bool
		var err error
		rec, ok, err = s.session.GetTx(tx, player)
		if err != nil {
			return err
		}
		if !ok {
			return ErrNotFound
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return rec
}

func ledgerOf(t *testing.T, s *Store, kind, uuid, op string) LedgerRecord {
	t.Helper()
	var lr LedgerRecord
	if err := s.db.View(func(tx *bolt.Tx) error { var err error; lr, err = getLedger(tx, ledgerKey(kind, uuid, op)); return err }); err != nil {
		t.Fatal(err)
	}
	return lr
}

func entityOf(t *testing.T, s *Store, unit, entity string) EntityFence {
	t.Helper()
	var ef EntityFence
	if err := s.db.View(func(tx *bolt.Tx) error { var err error; ef, err = getEntity(tx, unit, entity); return err }); err != nil {
		t.Fatal(err)
	}
	return ef
}

func prepareActivate(t *testing.T, s *Store, c *testClock, tf string) {
	t.Helper()
	if _, err := s.PrepareUnitTransfer("node-a", "prep", tf, "U1", "node-a", "node-b", 1, 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.JoinUnitTransfer("node-b", "join", tf, "node-b", 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
}

func TestSameTransactionActivateAndSessionFence(t *testing.T) {
	s, c, l1, l2 := setupUnits(t)
	tf := "0123456789abcdef0123456789abcdef"
	if _, err := s.PrepareUnitTransfer("node-a", "prep", tf, "U1", "node-a", "node-b", 1, 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.JoinUnitTransfer("node-b", "join", tf, "node-b", 10, strings.Repeat("a", 64)); err != nil {
		t.Fatal(err)
	}
	u, err := s.ActivateUnitTransfer("authority", "activate", tf, "node-b")
	if err != nil {
		t.Fatal(err)
	}
	if u.Owner != "node-b" || u.OwnershipEpoch != 2 || u.HighWaterEpoch != 2 || u.State != StateActive {
		t.Fatalf("unit after activate: %+v", u)
	}
	if replay, err := s.ActivateUnitTransfer("authority", "activate", tf, "node-b"); err != nil || replay.OwnershipEpoch != 2 || replay.Owner != "node-b" {
		t.Fatalf("activate replay changed epoch/state: %+v err=%v", replay, err)
	}
	for _, p := range []string{Player1, Player2} {
		rec := sessionOf(t, s, p)
		if rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 2 || rec.State != session.Active {
			t.Fatalf("session %s after activate: %+v", p, rec)
		}
		if lr := ledgerOf(t, s, "player", p, tf); lr.State != LedgerCommitted || lr.TargetOwner != "node-b" {
			t.Fatalf("player ledger %s: %+v", p, lr)
		}
	}
	if rec := sessionOf(t, s, Player3); rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 1 || rec.State != session.Active {
		t.Fatalf("U2 session changed: %+v", rec)
	}
	if ef := entityOf(t, s, "U1", "E1"); ef.Owner != "node-b" || ef.Epoch != 2 || ef.State != "ACTIVE" {
		t.Fatalf("entity fence: %+v", ef)
	}
	if lr := ledgerOf(t, s, "entity", "E1", tf); lr.State != LedgerCommitted {
		t.Fatalf("entity ledger: %+v", lr)
	}
	if u2, err := s.getUnitForTest("U2"); err != nil || u2.Owner != "node-b" || u2.OwnershipEpoch != 1 || u2.State != StateActive {
		t.Fatalf("U2 changed: %+v err=%v", u2, err)
	}
	// Old source lease/session/entity/route fence is effective immediately.
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
		t.Fatal("old source write was authorized")
	}
	if err := s.AuthorizeUnitWrite("U1", "node-b", 2, l1.LeaseID); err == nil {
		t.Fatal("old lease accepted for target epoch")
	}
	if err := s.db.Update(func(tx *bolt.Tx) error { _, err := s.session.AcquireTx(tx, "node-a", Player1); return err }); err == nil {
		t.Fatal("old source session acquire accepted")
	}
	newLease, err := s.AcquireUnitLease("node-b", "lease-u1-new", "U1", "node-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AuthorizeUnitWrite("U1", "node-b", 2, newLease.LeaseID); err != nil {
		t.Fatalf("new target write: %v", err)
	}
	if err := s.AuthorizeUnitWrite("U2", "node-b", 1, l2.LeaseID); err != nil {
		t.Fatalf("U2 write after U1 activate: %v", err)
	}
	if _, err := s.CompleteUnitTransfer("authority", "complete", tf); err != nil {
		t.Fatal(err)
	}
	if lr := ledgerOf(t, s, "player", Player1, tf); lr.State != LedgerAcked {
		t.Fatalf("ledger after complete: %+v", lr)
	}
	_ = c
}

func (s *Store) getUnitForTest(id string) (Unit, error) {
	var u Unit
	err := s.db.View(func(tx *bolt.Tx) error { var err error; u, err = getUnit(tx, id); return err })
	return u, err
}

func TestSameTransactionRollbackOnActivateFailure(t *testing.T) {
	s, c, _, _ := setupUnits(t)
	tf := "fedcba9876543210fedcba9876543210"
	prepareActivate(t, s, c, tf)
	s.SetFaultAfterSession(true)
	if _, err := s.ActivateUnitTransfer("authority", "activate-fail", tf, "node-b"); !errors.Is(err, ErrInjected) {
		t.Fatalf("expected injected rollback error, got %v", err)
	}
	s.SetFaultAfterSession(false)
	u, err := s.getUnitForTest("U1")
	if err != nil {
		t.Fatal(err)
	}
	if u.Owner != "node-a" || u.OwnershipEpoch != 1 || u.State != StateDraining || u.TransferID != tf {
		t.Fatalf("unit committed partially after rollback: %+v", u)
	}
	if rec := sessionOf(t, s, Player1); rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 1 || rec.State != session.Sealing {
		t.Fatalf("session partially committed: %+v", rec)
	}
	if lr := ledgerOf(t, s, "player", Player1, tf); lr.State != LedgerPrepared {
		t.Fatalf("ledger partially committed: %+v", lr)
	}
	if ef := entityOf(t, s, "U1", "E1"); ef.Owner != "node-a" || ef.State != "PREPARED" {
		t.Fatalf("entity partially committed: %+v", ef)
	}
	// Retry without fault in a fresh transaction succeeds.
	if _, err := s.ActivateUnitTransfer("authority", "activate-retry", tf, "node-b"); err != nil {
		t.Fatalf("retry after rollback: %v", err)
	}
}

func TestLeaseLifecycleRotationIdempotencyAndOldEpoch(t *testing.T) {
	s, c, l1, _ := setupUnits(t)
	// Idempotent CreateUnit replay and conflicting request.
	u1p, _ := FixedPlans(c.Now())
	again, err := s.CreateUnit("authority", "create-u1", u1p)
	if err != nil || again.UnitID != "U1" {
		t.Fatalf("create replay: %+v %v", again, err)
	}
	bad := u1p
	bad.HBaseline.Checksum = strings.Repeat("f", 64)
	if _, err := s.CreateUnit("authority", "create-u1", bad); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected idempotency conflict, got %v", err)
	}
	// Acquire replay returns the same unique lease; different acquire while live is rejected.
	lease := l1
	lease2, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second)
	if err != nil || lease2.LeaseID != lease.LeaseID || lease2.Token != lease.Token {
		t.Fatalf("lease replay mismatch: %+v vs %+v err=%v", lease, lease2, err)
	}
	if _, err := s.AcquireUnitLease("node-a", "new-lease-while-live", "U1", "node-a", 30*time.Second); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected lease held, got %v", err)
	}
	r1, err := s.RenewUnitLease("node-a", "renew-replay", lease.LeaseID, "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s.RenewUnitLease("node-a", "renew-replay", lease.LeaseID, "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if r2.LeaseID != r1.LeaseID || r2.ExpiresAt != r1.ExpiresAt || r2.Token != r1.Token {
		t.Fatalf("renew replay mismatch: %+v vs %+v", r1, r2)
	}
	// Key rotation: old lease token remains verifiable until expiry; new leases use the new key.
	oldKey := s.Signer().CurrentKeyID()
	if _, err := s.Signer().Rotate([]byte("rotated-seed")); err != nil {
		t.Fatal(err)
	}
	if s.Signer().CurrentKeyID() == oldKey {
		t.Fatal("key did not rotate")
	}
	if _, err := s.ValidateLease(lease.LeaseID, "node-a"); err != nil {
		t.Fatalf("old token after rotation before expiry: %v", err)
	}
	// Revocation is immediate.
	if _, err := s.RevokeUnitLease("authority", "revoke", lease.LeaseID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ValidateLease(lease.LeaseID, "node-a"); err == nil {
		t.Fatal("revoked lease validated")
	}
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, lease.LeaseID); err == nil {
		t.Fatal("revoked lease authorized write")
	}
	// Expiry with injected clock.
	lease3, err := s.AcquireUnitLease("node-a", "lease-expiry", "U1", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	c.Advance(31 * time.Second)
	if _, err := s.ValidateLease(lease3.LeaseID, "node-a"); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expected lease expired, got %v", err)
	}
	if _, err := s.RenewUnitLease("node-a", "renew-expired", lease3.LeaseID, "node-a", 30*time.Second); err == nil {
		t.Fatal("renewed expired lease")
	}
}

func TestLeaseRevokedAndOldEpochAfterActivate(t *testing.T) {
	s, c, l1, _ := setupUnits(t)
	tf := "00112233445566778899aabbccddeeff"
	prepareActivate(t, s, c, tf)
	if _, err := s.ActivateUnitTransfer("authority", "activate", tf, "node-b"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RenewUnitLease("node-a", "renew-old", l1.LeaseID, "node-a", 30*time.Second); err == nil {
		t.Fatal("renewed old lease after epoch change")
	}
	if _, err := s.ValidateLease(l1.LeaseID, "node-a"); err == nil {
		t.Fatal("old lease validated after Activate")
	}
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
		t.Fatal("old epoch write accepted")
	}
}

func TestGracefulAbortAndForceTakeoverFailClosed(t *testing.T) {
	s, c, l1, l2 := setupUnits(t)
	tf := "aaaabbbbccccddddeeeeffff00001111"
	prepareActivate(t, s, c, tf)
	u, err := s.AbortUnitTransfer("authority", "abort", tf)
	if err != nil {
		t.Fatal(err)
	}
	if u.Owner != "node-a" || u.OwnershipEpoch != 1 || u.State != StateActive || u.TransferID != "" {
		t.Fatalf("abort unit: %+v", u)
	}
	for _, p := range []string{Player1, Player2} {
		rec := sessionOf(t, s, p)
		if rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 2 || rec.State != session.Active {
			t.Fatalf("abort session %s: %+v", p, rec)
		}
	}
	if lr := ledgerOf(t, s, "player", Player1, tf); lr.State != LedgerAborted {
		t.Fatalf("abort ledger: %+v", lr)
	}
	if _, err := s.ActivateUnitTransfer("authority", "activate-after-abort", tf, "node-b"); err == nil {
		t.Fatal("activated an aborted transfer")
	}
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err != nil {
		t.Fatalf("source write after abort: %v", err)
	}
	if err := s.AuthorizeUnitWrite("U2", "node-b", 1, l2.LeaseID); err != nil {
		t.Fatalf("U2 write after U1 abort: %v", err)
	}
	// Force takeover: requires expired old lease + required boundary; failure leaves state intact.
	checksum := strings.Repeat("b", 64)
	if _, err := s.SealUnitBoundary("authority", "seal-u1", "U1", 1, 10, checksum); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ForceTakeover("authority", "force-too-early", "U1", "node-b", 1, 10, checksum, 10, checksum); !errors.Is(err, ErrLeaseHeld) {
		t.Fatalf("expected lease still held, got %v", err)
	}
	c.Advance(36 * time.Second) // past 30s TTL + 5s margin
	if _, err := s.ForceTakeover("authority", "force-short-boundary", "U1", "node-b", 1, 10, checksum, 9, checksum); !errors.Is(err, ErrRequiredBoundary) {
		t.Fatalf("expected required boundary failure, got %v", err)
	}
	u, err = s.ForceTakeover("authority", "force", "U1", "node-b", 1, 10, checksum, 10, checksum)
	if err != nil {
		t.Fatal(err)
	}
	if u.Owner != "node-b" || u.OwnershipEpoch != 2 || u.State != StateActive {
		t.Fatalf("force unit: %+v", u)
	}
	if replay, err := s.ForceTakeover("authority", "force", "U1", "node-b", 1, 10, checksum, 10, checksum); err != nil || replay.OwnershipEpoch != 2 {
		t.Fatalf("force replay changed epoch: %+v err=%v", replay, err)
	}
	for _, p := range []string{Player1, Player2} {
		rec := sessionOf(t, s, p)
		if rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 3 || rec.State != session.Active {
			t.Fatalf("force session %s: %+v", p, rec)
		}
	}
	if ef := entityOf(t, s, "U1", "E1"); ef.Owner != "node-b" || ef.Epoch != 2 {
		t.Fatalf("force entity: %+v", ef)
	}
	if err := s.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
		t.Fatal("old owner write accepted after force")
	}
	u2Lease, err := s.AcquireUnitLease("node-b", "lease-u2-refresh", "U2", "node-b", 30*time.Second)
	if err != nil {
		t.Fatalf("acquire U2 lease after expiry: %v", err)
	}
	if err := s.AuthorizeUnitWrite("U2", "node-b", 1, u2Lease.LeaseID); err != nil {
		t.Fatalf("U2 write affected by U1 force: %v", err)
	}
}

func TestForceTakeoverRejectsUnresolvedTransfer(t *testing.T) {
	s, c, l1, _ := setupUnits(t)
	tf := "abcdef0123456789abcdef0123456789"
	// Prepare creates PREPARED ledger/session fences; a force takeover must fail closed.
	if _, err := s.PrepareUnitTransfer("node-a", "prep-unresolved", tf, "U1", "node-a", "node-b", 1, 10, strings.Repeat("d", 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ForceTakeover("authority", "force-unresolved", "U1", "node-b", 1, 10, strings.Repeat("d", 64), 10, strings.Repeat("d", 64)); !errors.Is(err, ErrUnresolvedHandoff) {
		t.Fatalf("expected unresolved handoff failure, got %v", err)
	}
	u, _ := s.getUnitForTest("U1")
	if u.Owner != "node-a" || u.OwnershipEpoch != 1 || u.State != StateDraining {
		t.Fatalf("unit changed on rejected force: %+v", u)
	}
	_ = c
	_ = l1
}

func TestAuthorityCrashRestartRecoveryGate(t *testing.T) {
	s, c, dir := openTest(t)
	u1p, u2p := FixedPlans(c.Now())
	if _, err := s.CreateUnit("authority", "create-u1", u1p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateUnit("authority", "create-u2", u2p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u2", "U2", "node-b"); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{Player1, Player2} {
		if _, err := s.AcquirePlayer("node-a", "acq-"+p, "U1", "node-a", p); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AcquirePlayer("node-b", "acq-P3", "U2", "node-b", Player3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BindEntity("node-a", "bind-E1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	l1, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireUnitLease("node-b", "lease-u2", "U2", "node-b", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	tf := "1234567890abcdef1234567890abcdef"
	checksum := strings.Repeat("c", 64)
	if _, err := s.PrepareUnitTransfer("node-a", "prep", tf, "U1", "node-a", "node-b", 1, 10, checksum); err != nil {
		t.Fatal(err)
	}
	if _, err := s.JoinUnitTransfer("node-b", "join", tf, "node-b", 10, checksum); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ActivateUnitTransfer("authority", "activate", tf, "node-b"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteUnitTransfer("authority", "complete", tf); err != nil {
		t.Fatal(err)
	}
	newLease, err := s.AcquireUnitLease("node-b", "lease-u1-target", "U1", "node-b", 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, []byte("w05-test-seed"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	s2.SetClock(c.Now)
	defer s2.Close()
	if s2.Ready() {
		t.Fatal("recovered store reported ready before Recover")
	}
	if _, err := s2.AcquireUnitLease("node-a", "must-fail-not-ready", "U1", "node-a", 30*time.Second); !errors.Is(err, ErrNotReady) {
		t.Fatalf("lease before recover: %v", err)
	}
	if err := s2.Recover(); err != nil {
		t.Fatal(err)
	}
	u, err := s2.getUnitForTest("U1")
	if err != nil {
		t.Fatal(err)
	}
	if u.Owner != "node-b" || u.OwnershipEpoch != 2 || u.State != StateActive {
		t.Fatalf("unit after restart: %+v", u)
	}
	if rec := sessionOf(t, s2, Player1); rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 2 || rec.State != session.Active {
		t.Fatalf("session after restart: %+v", rec)
	}
	if err := s2.AuthorizeUnitWrite("U1", "node-b", 2, newLease.LeaseID); err != nil {
		t.Fatalf("target lease after restart: %v", err)
	}
	if err := s2.AuthorizeUnitWrite("U1", "node-a", 1, l1.LeaseID); err == nil {
		t.Fatal("old owner lease revived after restart")
	}
	if rec := sessionOf(t, s2, Player1); rec.OwnerNodeID == "node-a" {
		t.Fatal("old session revived after restart")
	}
	// Replaying the completed transfer with the same idempotency key must not advance epoch again.
	if _, err := s2.CompleteUnitTransfer("authority", "complete", tf); err != nil {
		t.Fatalf("complete replay after restart: %v", err)
	}
	u2, _ := s2.getUnitForTest("U1")
	if u2.OwnershipEpoch != 2 {
		t.Fatalf("replay advanced epoch: %+v", u2)
	}
}

func TestOverlapSameOwnerRejected(t *testing.T) {
	s, c, _ := openTest(t)
	u1p, u2p := FixedPlans(c.Now())
	if _, err := s.CreateUnit("authority", "create-u1", u1p); err != nil {
		t.Fatal(err)
	}
	// U3 overlaps U1's halo; even if the same owner, placement must reject.
	u3 := u2p
	u3.UnitID = "U3"
	u3.Owner = "node-a"
	u3.CoreRegions = []Region{{X: 101, Z: 100}}
	u3.HaloRegions = fixtureHalo(101, 100)
	u3.Players = nil
	u3.Entities = nil
	if _, err := s.CreateUnit("authority", "create-u3", u3); !errors.Is(err, ErrOverlap) {
		t.Fatalf("expected overlap rejection, got %v", err)
	}
	_ = context.Background()
}

func TestBootstrapGeneratesHManifestAndFacadeQuery(t *testing.T) {
	s, c, _ := openTest(t)
	u1p, _ := FixedPlans(c.Now())
	if _, err := s.CreateUnit("authority", "create-u1", u1p); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquirePlayer("node-a", "acq-p1", "U1", "node-a", Player1); err != nil {
		t.Fatal(err)
	}
	u, err := s.getUnitForTest("U1")
	if err != nil {
		t.Fatal(err)
	}
	if u.HManifest == nil {
		t.Fatal("bootstrap did not generate H manifest")
	}
	if err := u.HManifest.Verify(); err != nil {
		t.Fatalf("generated H manifest: %v", err)
	}
	if len(u.HManifest.Entries) != 8 {
		t.Fatalf("H manifest entries=%d", len(u.HManifest.Entries))
	}
	if err := ValidateHManifestRead(*u.HManifest, u, c.Now(), Region{X: 99, Z: 99}); err != nil {
		t.Fatalf("valid H manifest read: %v", err)
	}
	rec, err := s.SessionStore().Query(context.Background(), "node-a", Player1)
	if err != nil || rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 1 || rec.State != session.Active {
		t.Fatalf("facade Query: %+v %v", rec, err)
	}
	_ = c
}

func TestTokenNearExpiryMarginRejected(t *testing.T) {
	s, c, l1, _ := setupUnits(t)
	c.Advance(26 * time.Second) // TTL 30s, margin 5s: 26s is within the stop margin
	if _, err := s.ValidateLease(l1.LeaseID, "node-a"); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("near-expiry lease must fail closed, got %v", err)
	}
}
