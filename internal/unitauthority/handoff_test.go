package unitauthority

import (
	"errors"
	"github.com/WeaveryMC/loom/internal/session"
	"strings"
	"testing"
	"time"
)

func handoffPlayerReq() HandoffRequest {
	return HandoffRequest{Kind: HandoffKindPlayer, UUID: Player1, SourceUnit: "U1", TargetUnit: "U2", SourceOwner: "node-a", TargetOwner: "node-b", SourceEpoch: 1, TargetEpoch: 1, ExpectedSessionEpoch: 1, Checksum: "handoff-checksum"}
}

func TestHandoffPlayerCommitAckReplayAndRecovery(t *testing.T) {
	s, _, dir := openTest(t)
	u1p, u2p := FixedPlans(time.Now())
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
	req := handoffPlayerReq()
	l, err := s.PrepareHandoff("node-a", "handoff-p1", req)
	if err != nil {
		t.Fatal(err)
	}
	if l.State != LedgerPrepared || l.Version != 1 || l.ExpectedSessionEpoch != 1 {
		t.Fatalf("prepared ledger: %+v", l)
	}
	// Idempotent replay and conflicting same-op-id request.
	if again, err := s.PrepareHandoff("node-a", "handoff-p1", req); err != nil || again.Version != 1 || again.State != LedgerPrepared {
		t.Fatalf("prepare replay: %+v %v", again, err)
	}
	bad := req
	bad.Checksum = "different"
	if _, err := s.PrepareHandoff("node-a", "handoff-p1", bad); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("prepare conflict err=%v", err)
	}
	rec := sessionOf(t, s, Player1)
	if rec.State != "SEALING" || rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 1 || rec.TransferID != "" && rec.TransferID != handoffTransferIDForTest("handoff-p1") {
		t.Fatalf("source-fenced session: %+v", rec)
	}
	if rec.TransferID != handoffTransferIDForTest("handoff-p1") {
		t.Fatalf("handoff transfer id mismatch: %+v", rec)
	}
	// Commit in one authority transaction; source old session moves to target epoch 2.
	c1, err := s.CommitHandoff("node-a", "handoff-p1", HandoffKindPlayer, Player1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if c1.State != LedgerCommitted || c1.Version != 2 {
		t.Fatalf("committed ledger: %+v", c1)
	}
	rec = sessionOf(t, s, Player1)
	if rec.State != "ACTIVE" || rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 2 || rec.TransferID != "" {
		t.Fatalf("committed session: %+v", rec)
	}
	if again, err := s.CommitHandoff("node-a", "handoff-p1", HandoffKindPlayer, Player1, 1); err != nil || again.Version != 2 || again.State != LedgerCommitted {
		t.Fatalf("commit replay: %+v %v", again, err)
	}
	// Unit membership moved; U1/U2 ownership and other players are untouched.
	u1, _ := s.GetUnit("U1")
	u2, _ := s.GetUnit("U2")
	if u1.Owner != "node-a" || u2.Owner != "node-b" {
		t.Fatalf("unit ownership changed: %+v %+v", u1, u2)
	}
	if !containsMember(u2.Players, Player1) || containsMember(u1.Players, Player1) || !containsMember(u1.Players, Player2) || !containsMember(u2.Players, Player3) {
		t.Fatalf("membership wrong: u1=%v u2=%v", u1.Players, u2.Players)
	}
	if p3 := sessionOf(t, s, Player3); p3.OwnerNodeID != "node-b" || p3.SessionEpoch != 1 || p3.State != "ACTIVE" {
		t.Fatalf("P3 affected: %+v", p3)
	}
	// Ack after commit; cannot abort acked handoff; replay ack.
	c2, err := s.AckHandoff("node-b", "handoff-p1", HandoffKindPlayer, Player1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if c2.State != LedgerAcked || c2.Version != 3 {
		t.Fatalf("acked ledger: %+v", c2)
	}
	if again, err := s.AckHandoff("node-b", "handoff-p1", HandoffKindPlayer, Player1, 2); err != nil || again.Version != 3 {
		t.Fatalf("ack replay: %+v %v", again, err)
	}
	if _, err := s.AbortHandoff("node-a", "handoff-p1", HandoffKindPlayer, Player1, 3); !errors.Is(err, ErrConflict) {
		t.Fatalf("abort after ack err=%v", err)
	}
	// Persisted ledger/session/units survive a clean reopen.
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2, err := Open(dir, []byte("w05-test-seed"), Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if err := s2.Recover(); err != nil {
		t.Fatal(err)
	}
	if l2, err := s2.GetHandoff(HandoffKindPlayer, Player1, "handoff-p1"); err != nil || l2.State != LedgerAcked || l2.Version != 3 {
		t.Fatalf("reopened handoff: %+v %v", l2, err)
	}
	if rec := sessionOf(t, s2, Player1); rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 2 || rec.State != "ACTIVE" {
		t.Fatalf("reopened session: %+v", rec)
	}
}

func TestHandoffEntityAndAbortFences(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	ereq := HandoffRequest{Kind: HandoffKindEntity, UUID: "E1", SourceUnit: "U1", TargetUnit: "U2", SourceOwner: "node-a", TargetOwner: "node-b", SourceEpoch: 1, TargetEpoch: 1}
	if _, err := s.PrepareHandoff("node-a", "handoff-e1", ereq); err != nil {
		t.Fatal(err)
	}
	if f, err := s.GetEntityFence("U1", "E1"); err != nil || f.State != "FENCING" || f.Owner != "node-a" {
		t.Fatalf("fencing entity: %+v %v", f, err)
	}
	if _, err := s.CommitHandoff("node-b", "handoff-e1", HandoffKindEntity, "E1", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetEntityFence("U1", "E1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("source entity fence retained: %v", err)
	}
	f, err := s.GetEntityFence("U2", "E1")
	if err != nil || f.Owner != "node-b" || f.State != "ACTIVE" || f.UnitID != "U2" {
		t.Fatalf("target entity fence: %+v %v", f, err)
	}
	u1, _ := s.GetUnit("U1")
	u2, _ := s.GetUnit("U2")
	if containsMember(u1.Entities, "E1") || !containsMember(u2.Entities, "E1") {
		t.Fatalf("entity membership wrong: u1=%v u2=%v", u1.Entities, u2.Entities)
	}
	if _, err := s.AckHandoff("node-b", "handoff-e1", HandoffKindEntity, "E1", 2); err != nil {
		t.Fatal(err)
	}
	// Abort before commit restores source player/entity with epoch+1.
	preq := handoffPlayerReq()
	preq.UUID = Player2
	if _, err := s.PrepareHandoff("node-a", "handoff-p2", preq); err != nil {
		t.Fatal(err)
	}
	if rec := sessionOf(t, s, Player2); rec.State != "SEALING" {
		t.Fatalf("P2 not fenced: %+v", rec)
	}
	a, err := s.AbortHandoff("node-a", "handoff-p2", HandoffKindPlayer, Player2, 1)
	if err != nil || a.State != LedgerAborted || a.Version != 2 {
		t.Fatalf("abort P2: %+v %v", a, err)
	}
	if rec := sessionOf(t, s, Player2); rec.State != "ACTIVE" || rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 2 {
		t.Fatalf("aborted P2 session: %+v", rec)
	}
	if _, err := s.CommitHandoff("node-b", "handoff-p2", HandoffKindPlayer, Player2, 2); !errors.Is(err, ErrConflict) {
		t.Fatalf("commit after abort err=%v", err)
	}
	if again, err := s.AbortHandoff("node-a", "handoff-p2", HandoffKindPlayer, Player2, 1); err != nil || again.Version != 2 || again.State != LedgerAborted {
		t.Fatalf("abort replay: %+v %v", again, err)
	}
}

func TestHandoffFencesCASAndIdempotencyErrors(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	req := handoffPlayerReq()
	bad := req
	bad.SourceOwner = "node-c"
	if _, err := s.PrepareHandoff("node-b", "bad-owner", bad); !errors.Is(err, ErrOldEpoch) {
		t.Fatalf("wrong source owner err=%v", err)
	}
	sameUnit := req
	sameUnit.TargetUnit = "U1"
	if _, err := s.PrepareHandoff("node-a", "bad-same-unit", sameUnit); !errors.Is(err, ErrInvalid) {
		t.Fatalf("same unit err=%v", err)
	}
	if _, err := s.PrepareHandoff("node-a", "bad-kind", HandoffRequest{Kind: "other", UUID: Player1}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("bad kind err=%v", err)
	}
	if _, err := s.PrepareHandoff("node-a", "handoff-p1", req); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CommitHandoff("node-a", "handoff-p1", HandoffKindPlayer, Player1, 99); !errors.Is(err, ErrConflict) {
		t.Fatalf("version CAS commit err=%v", err)
	}
	if _, err := s.AckHandoff("node-b", "handoff-p1", HandoffKindPlayer, Player1, 1); !errors.Is(err, ErrConflict) {
		t.Fatalf("ack before commit err=%v", err)
	}
	// Wrong caller/op-id for commit does not silently reuse another handoff.
	if _, err := s.CommitHandoff("node-b", "wrong-op", HandoffKindPlayer, Player1, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong handoff op err=%v", err)
	}
}

func handoffTransferIDForTest(opID string) string { return session.HandoffTransferID(opID) }

func TestT129HandoffMembershipUnresolvedEntitiesAndCaller(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	// F1: player must belong to source unit; P3 belongs to U2, not U1.
	fake := HandoffRequest{Kind: HandoffKindPlayer, UUID: Player3, SourceUnit: "U1", TargetUnit: "U2", SourceOwner: "node-a", TargetOwner: "node-b", SourceEpoch: 1, TargetEpoch: 1, ExpectedSessionEpoch: 1}
	if _, err := s.PrepareHandoff("node-a", "fake-p3", fake); !errors.Is(err, ErrConflict) {
		t.Fatalf("source membership not enforced: %v", err)
	}
	// F5: caller must bind to source/target owner.
	req := handoffPlayerReq()
	if _, err := s.PrepareHandoff("node-c", "bad-caller", req); !errors.Is(err, ErrNotOwner) {
		t.Fatalf("caller owner binding err=%v", err)
	}
	// Prepare entity, then F2: unit transfer must fail-closed on unresolved W5 ledger.
	ereq := HandoffRequest{Kind: HandoffKindEntity, UUID: "E1", SourceUnit: "U1", TargetUnit: "U2", SourceOwner: "node-a", TargetOwner: "node-b", SourceEpoch: 1, TargetEpoch: 1}
	if _, err := s.PrepareHandoff("node-a", "handoff-e1-t129", ereq); err != nil {
		t.Fatal(err)
	}
	tf := strings.Repeat("c", 32)
	if _, err := s.PrepareUnitTransfer("node-a", "unit-try", tf, "U1", "node-a", "node-b", 1, 5, "seal-checksum"); !errors.Is(err, ErrUnresolvedHandoff) {
		t.Fatalf("unit transfer did not reject unresolved handoff: %v", err)
	}
	// F3: target must not bind the same entity while handoff is unresolved (or while source owns it).
	if _, err := s.BindEntity("node-b", "bind-target-e1", "U2", "node-b", "E1"); !errors.Is(err, ErrUnresolvedHandoff) {
		t.Fatalf("target bind during prepared handoff err=%v", err)
	}
	if _, err := s.AbortHandoff("node-a", "handoff-e1-t129", HandoffKindEntity, "E1", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BindEntity("node-b", "bind-target-e1-after", "U2", "node-b", "E1"); !errors.Is(err, ErrConflict) {
		t.Fatalf("duplicate active entity bind err=%v", err)
	}
	if f, err := s.GetEntityFence("U1", "E1"); err != nil || f.State != "ACTIVE" || f.Owner != "node-a" {
		t.Fatalf("source entity after abort: %+v %v", f, err)
	}
}
