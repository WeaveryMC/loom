package unitauthority

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
)

func checksumOf(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }

func TestW5PlayerSessionServiceFacadePayloadAndTransfer(t *testing.T) {
	s, _, _, _ := setupUnits(t)
	svc := s.PlayerSessions()
	ctx := context.Background()
	rec, err := svc.Query(ctx, "node-a", Player1)
	if err != nil || rec.OwnerNodeID != "node-a" || rec.SessionEpoch != 1 || rec.State != "ACTIVE" {
		t.Fatalf("query: %+v %v", rec, err)
	}
	// Acquire is idempotent for a current active owner through the authority facade.
	acq, err := svc.Acquire(ctx, "node-a", Player1)
	if err != nil || acq.OwnerNodeID != "node-a" || acq.SessionEpoch != 1 {
		t.Fatalf("acquire: %+v %v", acq, err)
	}
	// Player data: put/get/query/previous with 16MiB payload and single-tx facade path.
	snap1 := bytes.Repeat([]byte{0x41}, 16*1024*1024)
	cs1 := checksumOf(snap1)
	pd, err := svc.PutPlayerData(ctx, "node-a", Player1, 1, 0, snap1, cs1, region.ID{World: "minecraft:overworld", X: 100, Z: 100})
	if err != nil || pd.Version != 1 {
		t.Fatalf("put data: %+v %v", pd, err)
	}
	got, snapOut, err := svc.GetPlayerData(ctx, "node-a", Player1, 1)
	if err != nil || got.Version != 1 || !bytes.Equal(snapOut, snap1) {
		t.Fatalf("get data: %+v len=%d err=%v", got, len(snapOut), err)
	}
	qpd, err := svc.QueryPlayerData(ctx, "node-a", Player1)
	if err != nil || !qpd.HasSession || qpd.Session.OwnerNodeID != "node-a" {
		t.Fatalf("query player data: %+v %v", qpd, err)
	}
	snap2 := bytes.Repeat([]byte{0x42}, 1024*1024)
	cs2 := checksumOf(snap2)
	if pd2, err := svc.PutPlayerData(ctx, "node-a", Player1, 1, 1, snap2, cs2, region.ID{World: "minecraft:overworld", X: 100, Z: 100}); err != nil || pd2.Version != 2 {
		t.Fatalf("put data 2: %+v %v", pd2, err)
	}
	prev, prevSnap, err := svc.GetPreviousPlayerData(ctx, "node-a", Player1, 1)
	if err != nil || prev.Version != 1 || !bytes.Equal(prevSnap, snap1) {
		t.Fatalf("previous data: %+v len=%d err=%v", prev, len(prevSnap), err)
	}
	// Transfer flow through the full public API facade (source -> target).
	transferID := strings.Repeat("a", 32)
	if rec, err := svc.Begin(ctx, "node-a", Player1, 1, "node-b", transferID); err != nil || rec.State != "SEALING" {
		t.Fatalf("begin: %+v %v", rec, err)
	}
	if rec, err := svc.Seal(ctx, "node-a", Player1, transferID, 1, snap2, cs2); err != nil || rec.State != "SEALED" {
		t.Fatalf("seal: %+v %v", rec, err)
	}
	joinRec, joinSnap, restore, err := svc.PrepareJoinWithIntent(ctx, "node-b", Player1, transferID, 2, cs2, true)
	if err != nil || !bytes.Equal(joinSnap, snap2) || !restore {
		t.Fatalf("prepare join intent: rec=%+v snap=%d restore=%v err=%v", joinRec, len(joinSnap), restore, err)
	}
	if rec, err := svc.TargetReady(ctx, "node-b", Player1, transferID, 2, cs2); err != nil || rec.State != "TARGET_READY" {
		t.Fatalf("target ready: %+v %v", rec, err)
	}
	if rec, err := svc.Commit(ctx, "node-a", Player1, transferID, 2, cs2); err != nil || rec.State != "COMMITTED" {
		t.Fatalf("commit: %+v %v", rec, err)
	}
	if rec, err := svc.MarkTransferSent(ctx, "node-a", Player1, transferID, 2, cs2); err != nil || !rec.TransferSent {
		t.Fatalf("mark sent: %+v %v", rec, err)
	}
	if rec, err := svc.JoinComplete(ctx, "node-b", Player1, transferID, 2, cs2); err != nil || rec.State != "ACTIVE" || rec.OwnerNodeID != "node-b" || rec.SessionEpoch != 2 {
		t.Fatalf("join complete: %+v %v", rec, err)
	}
	if final := sessionOf(t, s, Player1); final.State != "ACTIVE" || final.OwnerNodeID != "node-b" || final.SessionEpoch != 2 {
		t.Fatalf("final session: %+v", final)
	}
	// Direct writes on the shared/unitized facade are rejected; only the authority facade path is legal.
	if _, err := s.SessionStore().Acquire(ctx, "node-a", Player2); !errors.Is(err, session.ErrUnitizedBypass) {
		t.Fatalf("unitized direct write err=%v want ErrUnitizedBypass", err)
	}
	if _, err := svc.Query(ctx, "node-a", Player2); err != nil {
		t.Fatalf("facade query P2: %v", err)
	}
}
