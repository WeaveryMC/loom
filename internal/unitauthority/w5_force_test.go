package unitauthority

import (
	"bytes"
	"context"
	"errors"
	bolt "go.etcd.io/bbolt"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
)

func prepareForceSessions(t *testing.T, s *Store, state string) (string, string) {
	t.Helper()
	svc := s.PlayerSessions()
	ctx := context.Background()
	tf := strings.Repeat("d", 32)
	snap := bytes.Repeat([]byte{0x61}, 1024*1024)
	cs := checksumOf(snap)
	for _, p := range []string{Player1, Player2} {
		if _, err := svc.Begin(ctx, "node-a", p, 1, "node-b", tf); err != nil {
			t.Fatalf("begin %s: %v", p, err)
		}
		if _, err := svc.Seal(ctx, "node-a", p, tf, 1, snap, cs); err != nil {
			t.Fatalf("seal %s: %v", p, err)
		}
		if state == "TARGET_READY" || state == "COMMITTED" {
			if _, _, _, err := svc.PrepareJoinWithIntent(ctx, "node-b", p, tf, 2, cs, true); err != nil {
				t.Fatalf("prepare join %s: %v", p, err)
			}
			if _, err := svc.TargetReady(ctx, "node-b", p, tf, 2, cs); err != nil {
				t.Fatalf("target ready %s: %v", p, err)
			}
		}
		if state == "COMMITTED" {
			if _, err := svc.Commit(ctx, "node-a", p, tf, 2, cs); err != nil {
				t.Fatalf("commit %s: %v", p, err)
			}
		}
	}
	return tf, cs
}

func TestW5ForceTakeoverSealedTargetReadyCommittedMatrix(t *testing.T) {
	for _, state := range []string{"SEALED", "TARGET_READY", "COMMITTED"} {
		t.Run(state, func(t *testing.T) {
			s, c, _, _ := setupUnits(t)
			tf, cs := prepareForceSessions(t, s, state)
			boundary := strings.Repeat("e", 64)
			if _, err := s.SealUnitBoundary("authority", "seal-boundary", "U1", 1, 10, boundary); err != nil {
				t.Fatalf("seal boundary: %v", err)
			}
			if _, err := s.ForceTakeover("authority", "force-too-early", "U1", "node-b", 1, 10, boundary, 10, boundary); !errors.Is(err, ErrLeaseHeld) {
				t.Fatalf("force before expiry err=%v", err)
			}
			c.Advance(36 * time.Second)
			if _, err := s.ForceTakeover("authority", "force-short", "U1", "node-b", 1, 10, boundary, 9, boundary); !errors.Is(err, ErrRequiredBoundary) {
				t.Fatalf("force short boundary err=%v", err)
			}
			u, err := s.ForceTakeover("authority", "force", "U1", "node-b", 1, 10, boundary, 10, boundary)
			if err != nil {
				t.Fatalf("force from %s: %v", state, err)
			}
			if u.Owner != "node-b" || u.OwnershipEpoch != 2 || u.State != StateActive {
				t.Fatalf("force unit: %+v", u)
			}
			for _, p := range []string{Player1, Player2} {
				rec := sessionOf(t, s, p)
				if rec.State != "ACTIVE" || rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 3 || rec.SnapshotChecksum != cs {
					t.Fatalf("force session %s from %s: %+v", p, state, rec)
				}
			}
			// Snapshot retained through force; target JoinComplete releases it and is idempotent.
			var snapExists bool
			if err := s.db.View(func(tx *bolt.Tx) error {
				snapExists = tx.Bucket([]byte("snapshots")).Get([]byte(Player1)) != nil
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if !snapExists {
				t.Fatalf("snapshot lost after force from %s", state)
			}
			if _, err := s.AcquireUnitLease("node-b", "target-lease", "U1", "node-b", 30*time.Second); err != nil {
				t.Fatalf("target lease: %v", err)
			}
			svc := s.PlayerSessions()
			ctx := context.Background()
			// T137-F1: force incremented session epoch to 3; the old target/session epoch 2 is fenced.
			oldSnap := bytes.Repeat([]byte{0x75}, 64)
			oldCS := checksumOf(oldSnap)
			if _, err := svc.PutPlayerData(ctx, "node-b", Player1, 2, 0, oldSnap, oldCS, region.ID{World: "minecraft:overworld", X: 100, Z: 100}); !errors.Is(err, session.ErrPlayerDataFence) {
				t.Fatalf("old target epoch write err=%v", err)
			}
			for _, p := range []string{Player1, Player2} {
				if _, err := svc.JoinComplete(ctx, "node-b", p, tf, 3, cs); err != nil {
					t.Fatalf("join complete %s: %v", p, err)
				}
				if rec := sessionOf(t, s, p); rec.State != "ACTIVE" || rec.OwnerNodeID != "node-b" {
					t.Fatalf("join complete record %s: %+v", p, rec)
				}
			}
			if err := s.db.View(func(tx *bolt.Tx) error {
				if tx.Bucket([]byte("snapshots")).Get([]byte(Player1)) != nil {
					t.Fatal("snapshot retained after JoinComplete")
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestW5ForceSealingMissingSnapshotAndBoundaryFailClosed(t *testing.T) {
	s, c, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	ctx := context.Background()
	tf := strings.Repeat("f", 32)
	snap := bytes.Repeat([]byte{0x62}, 1024*1024)
	cs := checksumOf(snap)
	for _, p := range []string{Player1, Player2} {
		if _, err := svc.Begin(ctx, "node-a", p, 1, "node-b", tf); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Seal(ctx, "node-a", p, tf, 1, snap, cs); err != nil {
			t.Fatal(err)
		}
	}
	boundary := strings.Repeat("e", 64)
	if _, err := s.SealUnitBoundary("authority", "seal-boundary", "U1", 1, 10, boundary); err != nil {
		t.Fatal(err)
	}
	// Missing snapshot must fail closed before ownership changes.
	if err := s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte("snapshots")).Delete([]byte(Player1)) }); err != nil {
		t.Fatal(err)
	}
	c.Advance(36 * time.Second)
	if _, err := s.ForceTakeover("authority", "force-missing-snap", "U1", "node-b", 1, 10, boundary, 10, boundary); err == nil {
		t.Fatalf("force missing snapshot err=%v", err)
	}
	u, _ := s.GetUnit("U1")
	if u.Owner != "node-a" || u.OwnershipEpoch != 1 {
		t.Fatalf("unit changed on failed force: %+v", u)
	}
	// SEALING has no snapshot/boundary and must fail closed too (fresh store).
	s2, c2, _, _ := setupUnits(t)
	svc2 := s2.PlayerSessions()
	tf2 := strings.Repeat("9", 32)
	for _, p := range []string{Player1, Player2} {
		if _, err := svc2.Begin(ctx, "node-a", p, 1, "node-b", tf2); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s2.SealUnitBoundary("authority", "seal-boundary", "U1", 1, 10, boundary); err != nil {
		t.Fatal(err)
	}
	c2.Advance(36 * time.Second)
	if _, err := s2.ForceTakeover("authority", "force-sealing", "U1", "node-b", 1, 10, boundary, 10, boundary); err == nil {
		t.Fatal("force succeeded on SEALING sessions")
	}
	u2, _ := s2.GetUnit("U1")
	if u2.Owner != "node-a" || u2.OwnershipEpoch != 1 {
		t.Fatalf("unit changed on sealing force: %+v", u2)
	}
	if rec := sessionOf(t, s2, Player1); rec.State != "SEALING" || rec.OwnerNodeID != "node-a" {
		t.Fatalf("sealing session changed: %+v", rec)
	}
}

func TestW5TakeoverFacadeRegionLease(t *testing.T) {
	s, c, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	ctx := context.Background()
	rid := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	// A player-data region placement is required before region-authorized takeover.
	snap3 := bytes.Repeat([]byte{0x63}, 4096)
	cs3 := checksumOf(snap3)
	if _, err := svc.PutPlayerData(ctx, "node-b", Player3, 1, 0, snap3, cs3, rid); err != nil {
		t.Fatalf("put P3 data: %v", err)
	}
	lease := session.RegionLeasePrecondition{Epoch: 1, Owner: "node-a", State: region.Leader, ExpiresAt: c.Now().Add(time.Minute)}
	rec, err := svc.Takeover(ctx, "node-a", Player3, 1, rid, lease)
	if err != nil {
		t.Fatalf("takeover: %v", err)
	}
	if rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 2 || rec.State != "ACTIVE" {
		t.Fatalf("takeover record: %+v", rec)
	}
	if p3 := sessionOf(t, s, Player3); p3.OwnerNodeID != "node-a" || p3.SessionEpoch != 2 {
		t.Fatalf("persisted takeover: %+v", p3)
	}
	u1, _ := s.GetUnit("U1")
	u2, _ := s.GetUnit("U2")
	if !containsMember(u1.Players, Player3) || containsMember(u2.Players, Player3) {
		t.Fatalf("takeover membership not moved: u1=%v u2=%v", u1.Players, u2.Players)
	}
	// Non-leader/expired region lease is rejected and leaves ownership intact.
	expired := lease
	expired.ExpiresAt = time.Now().Add(-time.Second)
	if _, err := svc.Takeover(ctx, "node-a", Player3, 2, rid, expired); !errors.Is(err, session.ErrRegionLease) {
		t.Fatalf("expired lease takeover err=%v", err)
	}
	if p3 := sessionOf(t, s, Player3); p3.OwnerNodeID != "node-a" || p3.SessionEpoch != 2 {
		t.Fatalf("session changed on expired takeover: %+v", p3)
	}
}

func TestT134FacadeCloseNoOpAndClosedError(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Query(context.Background(), "node-a", Player1); !errors.Is(err, session.ErrClosed) {
		t.Fatalf("closed facade query err=%v", err)
	}
	if u, err := s.GetUnit("U1"); err != nil || u.Owner != "node-a" {
		t.Fatalf("authority closed by facade Close: %+v %v", u, err)
	}
	if svc2 := s.PlayerSessions(); svc2 == nil {
		t.Fatal("new facade nil")
	}
}

func TestT134AbortAfterPayloadPrepareAndActivateRequiresTargetPrep(t *testing.T) {
	s, c, dir := openTest(t)
	u1p, u2p := FixedPlans(c.Now())
	for _, p := range []UnitPlan{u1p, u2p} {
		if _, err := s.CreateUnit("authority", "create-"+p.UnitID, p); err != nil {
			t.Fatal(err)
		}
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
	if _, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireUnitLease("node-b", "lease-u2", "U2", "node-b", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	_ = dir
	var snap []byte
	var cs string
	for _, p := range []string{Player1, Player2} {
		snap = bytes.Repeat([]byte{byte(len(p))}, 4096)
		cs = checksumOf(snap)
		if _, err := s.PlayerSessions().Begin(context.Background(), "node-a", p, 1, "node-b", strings.Repeat("a", 32)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.PlayerSessions().Seal(context.Background(), "node-a", p, strings.Repeat("a", 32), 1, snap, cs); err != nil {
			t.Fatal(err)
		}
	}
	payloads := []PlayerPayload{{UUID: Player1, Snapshot: bytes.Repeat([]byte{0x71}, 4096), Checksum: "", ExpectedSessionEpoch: 1}, {UUID: Player2, Snapshot: bytes.Repeat([]byte{0x72}, 4096), Checksum: "", ExpectedSessionEpoch: 1}}
	payloads[0].Checksum = checksumOf(payloads[0].Snapshot)
	payloads[1].Checksum = checksumOf(payloads[1].Snapshot)
	// Abort a fresh payload-prepare success (not the manually sealed sessions above: use a separate store).
	s2, c2, _ := openTest2(t)
	tf := strings.Repeat("b", 32)
	if _, err := s2.PrepareUnitTransferWithPayloads("node-a", "prep", tf, "U1", "node-a", "node-b", 1, 5, "seal", payloads); err != nil {
		t.Fatal(err)
	}
	// Join target but do not PrepareJoin/TargetReady/Commit: Activate must fail closed.
	if _, err := s2.JoinUnitTransfer("node-b", "join", tf, "node-b", 5, "seal"); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.ActivateUnitTransfer("authority", "activate-too-early", tf, "node-b"); !errors.Is(err, ErrTargetNotJoined) {
		t.Fatalf("activate of sealed sessions err=%v", err)
	}
	u, _ := s2.GetUnit("U1")
	if u.State != StateDraining || u.Owner != "node-a" {
		t.Fatalf("unit after rejected activate: %+v", u)
	}
	// Abort now must restore SEALED sessions to source and release both snapshot buckets.
	if _, err := s2.AbortUnitTransfer("authority", "abort-sealed", tf); err != nil {
		t.Fatalf("abort after payload prepare: %v", err)
	}
	u, _ = s2.GetUnit("U1")
	if u.State != StateActive || u.Owner != "node-a" {
		t.Fatalf("unit after abort: %+v", u)
	}
	for _, p := range []string{Player1, Player2} {
		rec := sessionOf(t, s2, p)
		if rec.State != "ACTIVE" || rec.OwnerNodeID != "node-a" {
			t.Fatalf("session after abort %s: %+v", p, rec)
		}
	}
	if err := s2.db.View(func(tx *bolt.Tx) error {
		for _, p := range []string{Player1, Player2} {
			if tx.Bucket([]byte("snapshots")).Get([]byte(p)) != nil {
				t.Fatalf("snapshot retained after abort %s", p)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_ = c2
}

func openTest2(t *testing.T) (*Store, *testClock, string) {
	t.Helper()
	s, c, dir := openTest(t)
	u1p, u2p := FixedPlans(c.Now())
	for _, p := range []UnitPlan{u1p, u2p} {
		if _, err := s.CreateUnit("authority", "create-"+p.UnitID, p); err != nil {
			t.Fatal(err)
		}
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
	if _, err := s.BindEntity("node-a", "bind-e1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquireUnitLease("node-b", "lease-u2", "U2", "node-b", 30*time.Second); err != nil {
		t.Fatal(err)
	}
	return s, c, dir
}

func TestT134SameOwnerCrossUnitHandoff(t *testing.T) {
	s, c, _ := openTest(t)
	u1p, u2p := FixedPlans(c.Now())
	u3p := u1p
	u3p.UnitID = "U3"
	u3p.CoreRegions = []Region{{X: 108, Z: 100}}
	u3p.HaloRegions = fixtureHalo(108, 100)
	u3p.Owner = "node-a"
	u3p.Players = nil
	u3p.Entities = nil
	u3p.HBaseline.Source = "authority-snapshot:U3:1"
	u3p.HBaseline.Checksum = fixtureChecksum("U3")
	u3p.HBaseline.SnapshotRef = "snapshot://U3/halo/v1"
	for _, p := range []UnitPlan{u1p, u2p, u3p} {
		if _, err := s.CreateUnit("authority", "create-"+p.UnitID, p); err != nil {
			t.Fatalf("create %s: %v", p.UnitID, err)
		}
	}
	if _, err := s.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u2", "U2", "node-b"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BootstrapUnit("authority", "boot-u3", "U3", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquirePlayer("node-a", "acq-p1", "U1", "node-a", Player1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AcquirePlayer("node-a", "acq-p2", "U1", "node-a", Player2); err != nil {
		t.Fatal(err)
	}
	req := HandoffRequest{Kind: HandoffKindPlayer, UUID: Player1, SourceUnit: "U1", TargetUnit: "U3", SourceOwner: "node-a", TargetOwner: "node-a", SourceEpoch: 1, TargetEpoch: 1, ExpectedSessionEpoch: 1}
	if _, err := s.PrepareHandoff("node-a", "same-owner-p1", req); err != nil {
		t.Fatalf("same-owner prepare: %v", err)
	}
	if rec := sessionOf(t, s, Player1); rec.State != "ACTIVE" || rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 2 {
		t.Fatalf("same-owner fenced session: %+v", rec)
	}
	// T136-F1: a second different-op prepare for the same same-owner player must fail while the first is PREPARED.
	if _, err := s.PrepareHandoff("node-a", "same-owner-p1-dup", req); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate same-owner prepare err=%v", err)
	}
	if l, err := s.CommitHandoff("node-a", "same-owner-p1", HandoffKindPlayer, Player1, 1); err != nil || l.State != LedgerCommitted {
		t.Fatalf("same-owner commit: %+v %v", l, err)
	}
	u1, _ := s.GetUnit("U1")
	u3, _ := s.GetUnit("U3")
	if containsMember(u1.Players, Player1) || !containsMember(u3.Players, Player1) {
		t.Fatalf("same-owner membership wrong: u1=%v u3=%v", u1.Players, u3.Players)
	}
	if rec := sessionOf(t, s, Player1); rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 2 || rec.State != "ACTIVE" {
		t.Fatalf("same-owner commit session: %+v", rec)
	}
	if _, err := s.AckHandoff("node-a", "same-owner-p1", HandoffKindPlayer, Player1, 2); err != nil {
		t.Fatal(err)
	}
	// Same-owner abort keeps source membership and advances epoch to fence old tokens.
	req.UUID = Player2
	if _, err := s.PrepareHandoff("node-a", "same-owner-p2", req); err != nil {
		t.Fatalf("same-owner abort prepare: %v", err)
	}
	if _, err := s.AbortHandoff("node-a", "same-owner-p2", HandoffKindPlayer, Player2, 1); err != nil {
		t.Fatalf("same-owner abort: %v", err)
	}
	if rec := sessionOf(t, s, Player2); rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 3 || rec.State != "ACTIVE" {
		t.Fatalf("same-owner abort session: %+v", rec)
	}
}

func TestT134DuplicateMembershipFailsClosed(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	// Corrupt membership: P1 belongs to U1 and U2; facade must fail closed, not pick last.
	if err := s.db.Update(func(tx *bolt.Tx) error {
		u2, err := getUnit(tx, "U2")
		if err != nil {
			return err
		}
		u2.Players = addMember(u2.Players, Player1)
		return putUnit(tx, u2)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PlayerSessions().Query(context.Background(), "node-a", Player1); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate membership query err=%v", err)
	}
}

func TestT134FacadeLifecycleOpenRejectedAuthorityClose(t *testing.T) {
	root := t.TempDir()
	svc, err := OpenPlayerSessionService(root, []byte("lifecycle-seed"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := svc.Open("legacy.db"); !errors.Is(err, session.ErrUnitizedBypass) {
		t.Fatalf("facade Open err=%v", err)
	}
	if err := svc.Close(); err != nil {
		t.Fatal(err)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("repeated facade Close: %v", err)
	}
	if _, err := svc.Query(context.Background(), "node-a", Player1); !errors.Is(err, session.ErrClosed) {
		t.Fatalf("closed facade query err=%v", err)
	}
	// Authority Close is the only DB close point; a live facade must then return closed/not-ready, never panic.
	live := svc.authority.PlayerSessions()
	if svc.Authority() == nil {
		t.Fatal("facade Authority handle nil")
	}
	if err := svc.CloseAuthority(); err != nil {
		t.Fatal(err)
	}
	if _, err := live.Query(context.Background(), "node-a", Player1); !errors.Is(err, ErrNotReady) && !errors.Is(err, session.ErrClosed) {
		t.Fatalf("after authority close query err=%v", err)
	}
	if _, err := live.authority.GetUnit("U1"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("after authority close GetUnit err=%v", err)
	}
}

func TestT134ClaimFacadeAndAbsentPlayerData(t *testing.T) {
	s, c, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	ctx := context.Background()
	r := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	// Absent player-data reads fail closed; invalid checksum/size writes are rejected.
	if _, _, err := svc.GetPlayerData(ctx, "node-a", Player1, 1); err == nil {
		t.Fatal("GetPlayerData on absent data succeeded")
	}
	bad := bytes.Repeat([]byte{0x64}, 64)
	if _, err := svc.PutPlayerData(ctx, "node-a", Player1, 1, 0, bad, strings.Repeat("0", 64), r); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("bad checksum err=%v", err)
	}
	big := make([]byte, 16*1024*1024+1)
	if _, err := svc.PutPlayerData(ctx, "node-a", Player1, 1, 0, big, checksumOf(big), r); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("oversize put err=%v", err)
	}
	if _, _, err := svc.GetPreviousPlayerData(ctx, "node-a", Player1, 1); err == nil {
		t.Fatal("GetPrevious on no prior data succeeded")
	}
	// Claim: seed a published player-data record without a session (migration state), then claim through the facade with region lease.
	snap := bytes.Repeat([]byte{0x65}, 2048)
	cs := checksumOf(snap)
	if _, err := svc.PutPlayerData(ctx, "node-b", Player3, 1, 0, snap, cs, r); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte("records")).Delete([]byte(Player3)) }); err != nil {
		t.Fatal(err)
	}
	lease := session.RegionLeasePrecondition{Epoch: 1, Owner: "node-a", State: region.Leader, ExpiresAt: time.Now().Add(time.Minute)}
	rec, err := svc.Claim(ctx, "node-a", Player3, r, lease)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 1 || rec.State != "ACTIVE" {
		t.Fatalf("claim record: %+v", rec)
	}
	if err := s.db.View(func(tx *bolt.Tx) error {
		if tx.Bucket([]byte("records")).Get([]byte(Player3)) == nil {
			t.Fatal("claimed session not persisted")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	u1, _ := s.GetUnit("U1")
	u2, _ := s.GetUnit("U2")
	if !containsMember(u1.Players, Player3) || containsMember(u2.Players, Player3) {
		t.Fatalf("claim membership not moved: u1=%v u2=%v", u1.Players, u2.Players)
	}
	_ = c
}

func TestT136ForceActiveTombstoneClearsSnapshotMetadata(t *testing.T) {
	s, c, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	ctx := context.Background()
	tf := strings.Repeat("5", 32)
	snap := bytes.Repeat([]byte{0x74}, 2048)
	cs := checksumOf(snap)
	for _, p := range []string{Player1, Player2} {
		if _, err := svc.Begin(ctx, "node-a", p, 1, "node-b", tf); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Seal(ctx, "node-a", p, tf, 1, snap, cs); err != nil {
			t.Fatal(err)
		}
		if _, _, _, err := svc.PrepareJoinWithIntent(ctx, "node-b", p, tf, 2, cs, true); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.TargetReady(ctx, "node-b", p, tf, 2, cs); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Commit(ctx, "node-a", p, tf, 2, cs); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.JoinComplete(ctx, "node-b", p, tf, 2, cs); err != nil {
			t.Fatal(err)
		}
	}
	boundary := strings.Repeat("8", 64)
	if _, err := s.SealUnitBoundary("authority", "seal-boundary", "U1", 1, 10, boundary); err != nil {
		t.Fatal(err)
	}
	c.Advance(36 * time.Second)
	u, err := s.ForceTakeover("authority", "force-tombstone", "U1", "node-b", 1, 10, boundary, 10, boundary)
	if err != nil {
		t.Fatalf("force active tombstone: %v", err)
	}
	if u.Owner != "node-b" || u.OwnershipEpoch != 2 {
		t.Fatalf("force tombstone unit: %+v", u)
	}
	for _, p := range []string{Player1, Player2} {
		rec := sessionOf(t, s, p)
		if rec.State != "ACTIVE" || rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 3 || rec.TransferID != "" || rec.SnapshotChecksum != "" {
			t.Fatalf("force tombstone session %s: %+v", p, rec)
		}
	}
}

func TestT137ForceRealUnitTransferStatesFailClosed(t *testing.T) {
	for _, state := range []string{"SEALED", "TARGET_READY", "COMMITTED"} {
		t.Run(state, func(t *testing.T) {
			s, c, _ := openTest2(t)
			tf := strings.Repeat("6", 32)
			p := smallPayloads()
			ctx := context.Background()
			svc := s.PlayerSessions()
			if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep", tf, "U1", "node-a", "node-b", 1, 5, "seal", p); err != nil {
				t.Fatal(err)
			}
			if state == "TARGET_READY" || state == "COMMITTED" {
				for i, pl := range []string{Player1, Player2} {
					if _, _, _, err := svc.PrepareJoinWithIntent(ctx, "node-b", pl, tf, 2, p[i].Checksum, true); err != nil {
						t.Fatalf("prepare join %s: %v", pl, err)
					}
					if _, err := svc.TargetReady(ctx, "node-b", pl, tf, 2, p[i].Checksum); err != nil {
						t.Fatalf("target ready %s: %v", pl, err)
					}
				}
			}
			if state == "COMMITTED" {
				for i, pl := range []string{Player1, Player2} {
					if _, err := svc.Commit(ctx, "node-a", pl, tf, 2, p[i].Checksum); err != nil {
						t.Fatalf("commit %s: %v", pl, err)
					}
				}
			}
			c.Advance(36 * time.Second)
			if _, err := s.ForceTakeover("authority", "force-real-transfer", "U1", "node-b", 1, 5, "seal", 5, "seal"); !errors.Is(err, ErrUnresolvedHandoff) {
				t.Fatalf("real transfer force from %s err=%v", state, err)
			}
			u, _ := s.GetUnit("U1")
			if u.State != StateDraining || u.Owner != "node-a" || u.TransferID != tf {
				t.Fatalf("unit mutated by rejected real-transfer force %s: %+v", state, u)
			}
			for _, pl := range []string{Player1, Player2} {
				rec := sessionOf(t, s, pl)
				want := state
				if want == "SEALED" {
					want = "SEALED"
				}
				if string(rec.State) != want {
					t.Fatalf("session %s mutated by rejected real-transfer force from %s: %+v", pl, state, rec)
				}
			}
			if tr, err := s.GetTransfer(tf); err != nil || tr.Phase != TransferPrepared {
				t.Fatalf("transfer mutated: %+v %v", tr, err)
			}
		})
	}
}

func TestT137AuthorityConcurrentForceCASNoDoubleEpoch(t *testing.T) {
	s, c, _, _ := setupUnits(t)
	boundary := strings.Repeat("9", 64)
	if _, err := s.SealUnitBoundary("authority", "seal", "U1", 1, 10, boundary); err != nil {
		t.Fatal(err)
	}
	c.Advance(36 * time.Second)
	const workers = 6
	results := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			_, err := s.ForceTakeover("authority", "same-op", "U1", "node-b", 1, 10, boundary, 10, boundary)
			results <- err
		}()
	}
	for i := 0; i < workers; i++ {
		if err := <-results; err != nil {
			t.Fatalf("same-op concurrent force: %v", err)
		}
	}
	u, _ := s.GetUnit("U1")
	if u.OwnershipEpoch != 2 || u.Owner != "node-b" {
		t.Fatalf("same-op force unit: %+v", u)
	}
	for _, p := range []string{Player1, Player2} {
		if rec := sessionOf(t, s, p); rec.SessionEpoch != 2 {
			t.Fatalf("same-op force session %s: %+v", p, rec)
		}
	}
	// Different ops racing on a fresh store: exactly one winner, no double epoch.
	s2, c2, _, _ := setupUnits(t)
	if _, err := s2.SealUnitBoundary("authority", "seal", "U1", 1, 10, boundary); err != nil {
		t.Fatal(err)
	}
	c2.Advance(36 * time.Second)
	errs := make(chan error, 2)
	for _, op := range []string{"op-a", "op-b"} {
		op := op
		go func() {
			_, err := s2.ForceTakeover("authority", op, "U1", "node-b", 1, 10, boundary, 10, boundary)
			errs <- err
		}()
	}
	ok := 0
	for i := 0; i < 2; i++ {
		if err := <-errs; err == nil {
			ok++
		}
	}
	if ok != 1 {
		t.Fatalf("different-op force winners=%d want 1", ok)
	}
	u2, _ := s2.GetUnit("U1")
	if u2.OwnershipEpoch != 2 {
		t.Fatalf("different-op force unit epoch: %+v", u2)
	}
	// Concurrent duplicate handoff prepares for the same player: one winner, one conflict.
	s3, _, _, _ := setupUnits(t)
	errH := make(chan error, 2)
	req := handoffPlayerReq()
	for _, op := range []string{"h-a", "h-b"} {
		op := op
		go func() { _, err := s3.PrepareHandoff("node-a", op, req); errH <- err }()
	}
	prepared := 0
	conflicts := 0
	for i := 0; i < 2; i++ {
		err := <-errH
		if err == nil {
			prepared++
		} else if errors.Is(err, ErrConflict) {
			conflicts++
		} else {
			t.Fatalf("handoff race unexpected err=%v", err)
		}
	}
	if prepared != 1 || conflicts != 1 {
		t.Fatalf("handoff race prepared=%d conflicts=%d", prepared, conflicts)
	}
}
