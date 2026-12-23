package unitauthority

import (
	"bytes"
	"context"
	"errors"
	bolt "go.etcd.io/bbolt"
	"strings"
	"testing"
	"time"
)

func TestW5FullPayloadTwoBy16MiBUnitTransferRollbackRestart(t *testing.T) {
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
	if _, err := s.AcquirePlayer("node-b", "acq-p3", "U2", "node-b", Player3); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BindEntity("node-a", "bind-e1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireUnitLease("node-b", "lease-u2", "U2", "node-b", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	const size = 16 * 1024 * 1024
	snap1 := bytes.Repeat([]byte{0x51}, size)
	snap2 := bytes.Repeat([]byte{0x52}, size)
	cs1 := checksumOf(snap1)
	cs2 := checksumOf(snap2)
	payloads := []PlayerPayload{{UUID: Player1, Snapshot: snap1, Checksum: cs1, ExpectedSessionEpoch: 1}, {UUID: Player2, Snapshot: snap2, Checksum: cs2, ExpectedSessionEpoch: 1}}
	tf := strings.Repeat("b", 32)
	// Injection after the first sealed player must roll back both snapshots/session fences and unit state.
	s.faultAfterSession = true
	if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-rollback", tf, "U1", "node-a", "node-b", 1, 5, "seal-checksum", payloads); !errors.Is(err, ErrInjected) {
		t.Fatalf("injected prepare err=%v", err)
	}
	s.faultAfterSession = false
	if _, err := s.GetTransfer(tf); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rolled-back transfer exists: %v", err)
	}
	u1, _ := s.GetUnit("U1")
	if u1.State != StateActive || u1.Owner != "node-a" {
		t.Fatalf("unit after rollback: %+v", u1)
	}
	for _, p := range []string{Player1, Player2} {
		if rec := sessionOf(t, s, p); rec.State != "ACTIVE" || rec.SessionEpoch != 1 || rec.OwnerNodeID != "node-a" {
			t.Fatalf("session after rollback %s: %+v", p, rec)
		}
	}
	// Successful single-tx prepare seals both 16MiB payloads and entity/ledger fences.
	if tr, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-ok", tf, "U1", "node-a", "node-b", 1, 5, "seal-checksum", payloads); err != nil || tr.Phase != TransferPrepared {
		t.Fatalf("prepare payloads: %+v %v", tr, err)
	}
	u1, _ = s.GetUnit("U1")
	if u1.State != StateDraining {
		t.Fatalf("unit not draining: %+v", u1)
	}
	for _, p := range []string{Player1, Player2} {
		if rec := sessionOf(t, s, p); rec.State != "SEALED" || rec.SnapshotSize != size {
			t.Fatalf("sealed session %s: %+v", p, rec)
		}
	}
	if ef, err := s.GetEntityFence("U1", "E1"); err != nil || ef.State != "PREPARED" {
		t.Fatalf("entity prepared fence: %+v %v", ef, err)
	}
	// Clean reopen preserves the prepared transfer and both 16MiB snapshots.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, []byte("w05-test-seed"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	s2.SetClock(c.Now)
	if err := s2.Recover(); err != nil {
		t.Fatal(err)
	}
	svc := s2.PlayerSessions()
	ctx := context.Background()
	for i, p := range []string{Player1, Player2} {
		rec, snap, restore, err := svc.PrepareJoinWithIntent(ctx, "node-b", p, tf, 2, []string{cs1, cs2}[i], true)
		if err != nil || !restore || !bytes.Equal(snap, [][]byte{snap1, snap2}[i]) {
			t.Fatalf("prepare join %s: rec=%+v snap=%d restore=%v err=%v", p, rec, len(snap), restore, err)
		}
		if _, err := svc.TargetReady(ctx, "node-b", p, tf, 2, []string{cs1, cs2}[i]); err != nil {
			t.Fatalf("target ready %s: %v", p, err)
		}
		if _, err := svc.Commit(ctx, "node-a", p, tf, 2, []string{cs1, cs2}[i]); err != nil {
			t.Fatalf("commit %s: %v", p, err)
		}
		if _, err := svc.MarkTransferSent(ctx, "node-a", p, tf, 2, []string{cs1, cs2}[i]); err != nil {
			t.Fatalf("mark sent %s: %v", p, err)
		}
	}
	if _, err := s2.JoinUnitTransfer("node-b", "join", tf, "node-b", 5, "seal-checksum"); err != nil {
		t.Fatalf("join unit transfer: %v", err)
	}
	if _, err := s2.ActivateUnitTransfer("authority", "activate", tf, "node-b"); err != nil {
		t.Fatalf("activate: %v", err)
	}
	u1, _ = s2.GetUnit("U1")
	if u1.Owner != "node-b" || u1.OwnershipEpoch != 2 || u1.State != StateActive {
		t.Fatalf("activated unit: %+v", u1)
	}
	for _, p := range []string{Player1, Player2} {
		if rec := sessionOf(t, s2, p); rec.State != "ACTIVE" || rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 2 {
			t.Fatalf("activated session %s: %+v", p, rec)
		}
	}
	if ef, err := s2.GetEntityFence("U1", "E1"); err != nil || ef.Owner != "node-b" || ef.Epoch != 2 || ef.State != "ACTIVE" {
		t.Fatalf("activated entity: %+v %v", ef, err)
	}
	if err := s2.db.View(func(tx *bolt.Tx) error {
		for _, p := range []string{Player1, Player2} {
			if tx.Bucket([]byte("snapshots")).Get([]byte(p)) != nil {
				t.Fatalf("snapshot retained after Activate %s", p)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.CompleteUnitTransfer("authority", "complete", tf); err != nil {
		t.Fatalf("complete: %v", err)
	}
	for _, p := range []string{Player1, Player2} {
		lr, err := s2.GetLedger("player", p, tf)
		if err != nil || lr.State != LedgerAcked {
			t.Fatalf("ledger %s: %+v %v", p, lr, err)
		}
	}
	// Target lease after Activate allows the public facade; old source owner is fenced/not in a unit.
	if _, err := s2.AcquireUnitLease("node-b", "lease-u1b", "U1", "node-b", 30*time.Second); err != nil {
		t.Fatalf("target lease: %v", err)
	}
	if rec, err := svc.Query(ctx, "node-b", Player1); err != nil || rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 2 {
		t.Fatalf("target query: %+v %v", rec, err)
	}
	if _, err := svc.Query(ctx, "node-a", Player1); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("old source query err=%v want not-owner", err)
	}
	if p3 := sessionOf(t, s2, Player3); p3.OwnerNodeID != "node-b" || p3.SessionEpoch != 1 {
		t.Fatalf("U2/P3 affected: %+v", p3)
	}
}
