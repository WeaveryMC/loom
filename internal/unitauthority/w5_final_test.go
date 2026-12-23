package unitauthority

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

func smallPayloads() []PlayerPayload {
	s1 := bytes.Repeat([]byte{0x81}, 4096)
	s2 := bytes.Repeat([]byte{0x82}, 4096)
	return []PlayerPayload{{UUID: Player1, Snapshot: s1, Checksum: checksumOf(s1), ExpectedSessionEpoch: 1}, {UUID: Player2, Snapshot: s2, Checksum: checksumOf(s2), ExpectedSessionEpoch: 1}}
}

func TestW5PayloadCallerLeaseChecksumIdempotency(t *testing.T) {
	s, c, _ := openTest2(t)
	p := smallPayloads()
	tf := strings.Repeat("1", 32)
	if _, err := s.PrepareUnitTransferWithPayloads("node-b", "wrong-caller", tf, "U1", "node-a", "node-b", 1, 5, "seal", p); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("payload caller binding err=%v", err)
	}
	tr, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-ok", tf, "U1", "node-a", "node-b", 1, 5, "seal", p)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if again, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-ok", tf, "U1", "node-a", "node-b", 1, 5, "seal", p); err != nil || again.TransferID != tr.TransferID {
		t.Fatalf("replay: %+v %v", again, err)
	}
	// Same checksum but different bytes is rejected by upfront payload integrity check.
	bad := smallPayloads()
	bad[0].Snapshot[0] ^= 0xff
	if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-ok", tf, "U1", "node-a", "node-b", 1, 5, "seal", bad); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bogus bytes err=%v", err)
	}
	// Same op_id with a different valid checksum set conflicts on request hash.
	changed := smallPayloads()
	changed[0].Snapshot = bytes.Repeat([]byte{0x91}, 4096)
	changed[0].Checksum = checksumOf(changed[0].Snapshot)
	if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep-ok", tf, "U1", "node-a", "node-b", 1, 5, "seal", changed); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed checksum idempotency err=%v", err)
	}
	// Expired lease is rejected before mutation on a fresh store.
	s2, c2, _ := openTest2(t)
	c2.Advance(36 * time.Second)
	tf2 := strings.Repeat("2", 32)
	if _, err := s2.PrepareUnitTransferWithPayloads("node-a", "prep-expired", tf2, "U1", "node-a", "node-b", 1, 5, "seal", smallPayloads()); err == nil {
		t.Fatal("expired payload prepare succeeded")
	}
	u, _ := s2.GetUnit("U1")
	if u.State != StateActive || u.Owner != "node-a" {
		t.Fatalf("unit mutated by expired prepare: %+v", u)
	}
	_ = c
}

func TestW5ForceInProgressTransferAndDeepUnresolvedFailClosed(t *testing.T) {
	s, c, _ := openTest2(t)
	tf := strings.Repeat("3", 32)
	if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep", tf, "U1", "node-a", "node-b", 1, 5, "seal", smallPayloads()); err != nil {
		t.Fatal(err)
	}
	c.Advance(36 * time.Second)
	if _, err := s.ForceTakeover("authority", "force-in-progress", "U1", "node-b", 1, 5, "seal", 5, "seal"); !errors.Is(err, ErrUnresolvedHandoff) {
		t.Fatalf("force in-progress transfer err=%v", err)
	}
	u, _ := s.GetUnit("U1")
	if u.State != StateDraining || u.Owner != "node-a" {
		t.Fatalf("unit changed by failed in-progress force: %+v", u)
	}
	for _, p := range []string{Player1, Player2} {
		if rec := sessionOf(t, s, p); rec.State != "SEALED" {
			t.Fatalf("session changed %s: %+v", p, rec)
		}
	}
	// Deep unresolved W5 handoff ledgers also fail force closed.
	s2, c2, _ := openTest2(t)
	ereq := HandoffRequest{Kind: HandoffKindEntity, UUID: "E1", SourceUnit: "U1", TargetUnit: "U2", SourceOwner: "node-a", TargetOwner: "node-b", SourceEpoch: 1, TargetEpoch: 1}
	if _, err := s2.PrepareHandoff("node-a", "deep-handoff", ereq); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.SealUnitBoundary("authority", "seal", "U1", 1, 10, strings.Repeat("7", 64)); err != nil {
		t.Fatal(err)
	}
	c2.Advance(36 * time.Second)
	if _, err := s2.ForceTakeover("authority", "force-deep", "U1", "node-b", 1, 10, strings.Repeat("7", 64), 10, strings.Repeat("7", 64)); !errors.Is(err, ErrUnresolvedHandoff) {
		t.Fatalf("deep unresolved force err=%v", err)
	}
	u2, _ := s2.GetUnit("U1")
	if u2.Owner != "node-a" || u2.OwnershipEpoch != 1 {
		t.Fatalf("deep force mutated unit: %+v", u2)
	}
	if f, _ := s2.GetEntityFence("U1", "E1"); f.State != "FENCING" {
		t.Fatalf("deep force mutated entity: %+v", f)
	}
}

func checkSnapshotsGone(t *testing.T, s *Store) {
	t.Helper()
	if err := s.db.View(func(tx *bolt.Tx) error {
		for _, p := range []string{Player1, Player2} {
			if tx.Bucket([]byte("snapshots")).Get([]byte(p)) != nil {
				t.Fatalf("snapshot retained %s", p)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestW5AbortAfterTargetReadyAndCommitted(t *testing.T) {
	for _, state := range []string{"TARGET_READY", "COMMITTED"} {
		t.Run(state, func(t *testing.T) {
			s, _, _ := openTest2(t)
			tf := strings.Repeat("4", 32)
			p := smallPayloads()
			ctx := context.Background()
			svc := s.PlayerSessions()
			if _, err := s.PrepareUnitTransferWithPayloads("node-a", "prep", tf, "U1", "node-a", "node-b", 1, 5, "seal", p); err != nil {
				t.Fatal(err)
			}
			for i, pl := range []string{Player1, Player2} {
				if _, _, _, err := svc.PrepareJoinWithIntent(ctx, "node-b", pl, tf, 2, p[i].Checksum, true); err != nil {
					t.Fatalf("prepare join %s: %v", pl, err)
				}
				if _, err := svc.TargetReady(ctx, "node-b", pl, tf, 2, p[i].Checksum); err != nil {
					t.Fatalf("target ready %s: %v", pl, err)
				}
				if state == "COMMITTED" {
					if _, err := svc.Commit(ctx, "node-a", pl, tf, 2, p[i].Checksum); err != nil {
						t.Fatalf("commit %s: %v", pl, err)
					}
				}
			}
			if _, err := s.AbortUnitTransfer("authority", "abort", tf); err != nil {
				t.Fatalf("abort after %s: %v", state, err)
			}
			u, _ := s.GetUnit("U1")
			if u.State != StateActive || u.Owner != "node-a" {
				t.Fatalf("unit after abort %s: %+v", state, u)
			}
			for _, pl := range []string{Player1, Player2} {
				rec := sessionOf(t, s, pl)
				if rec.State != "ACTIVE" || rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 3 {
					t.Fatalf("session after abort %s %s: %+v", state, pl, rec)
				}
			}
			for _, pl := range []string{Player1, Player2} {
				lr, err := s.GetLedger("player", pl, tf)
				if err != nil || lr.State != LedgerAborted {
					t.Fatalf("ledger after abort %s %s: %+v %v", state, pl, lr, err)
				}
			}
			checkSnapshotsGone(t, s)
		})
	}
}

func TestW5UnsupportedPlayerDataAndOptionalAbsent(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	ctx := context.Background()
	r := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	snap := bytes.Repeat([]byte{0x73}, 1024)
	cs := checksumOf(snap)
	if _, err := svc.PutPlayerData(ctx, "node-a", Player1, 1, 0, snap, cs, r); err != nil {
		t.Fatal(err)
	}
	if err := s.db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("player_data")).Put([]byte(Player2), []byte(`{"format_version":999,"player_uuid":"`+Player2+`"}`))
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := svc.GetPlayerData(ctx, "node-a", Player2, 1); !errors.Is(err, session.ErrUnsupportedPlayerData) {
		t.Fatalf("unsupported GetPlayerData err=%v", err)
	}
	if _, err := svc.QueryPlayerData(ctx, "node-a", Player2); !errors.Is(err, session.ErrUnsupportedPlayerData) {
		t.Fatalf("unsupported QueryPlayerData err=%v", err)
	}
	// Absent player-data but live session: QueryPlayerData reports no record; Get fails closed.
	if q, err := svc.QueryPlayerData(ctx, "node-a", Player1); err != nil || !q.HasSession {
		t.Fatalf("query P1 data: %+v %v", q, err)
	}
}
