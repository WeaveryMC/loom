package unitauthority

import (
	"bytes"
	"context"
	"testing"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
)

// TestW5GoFacadeParityWithLegacySession runs the same public API sequence on the
// legacy standalone session store and the unitized authority facade and compares
// observable records. Java/gRPC cargo tests remain in CI; this is the Go
// equivalence harness for the W5 facade surface.
func TestW5GoFacadeParityWithLegacySession(t *testing.T) {
	legacy, err := session.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	auth, _, _, _ := setupUnits(t)
	unitized := auth.PlayerSessions()
	ctx := context.Background()
	tf := "1234567890abcdef1234567890abcdef"
	snap := bytes.Repeat([]byte{0x41}, 4096)
	cs := checksumOf(snap)
	rid := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	// Legacy node-a/player1.
	if _, err := legacy.Acquire(ctx, "node-a", Player1); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.PutPlayerData(ctx, "node-a", Player1, 1, 0, snap, cs, rid); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Begin(ctx, "node-a", Player1, 1, "node-b", tf); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Seal(ctx, "node-a", Player1, tf, 1, snap, cs); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := legacy.PrepareJoinWithIntent(ctx, "node-b", Player1, tf, 2, cs, true); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.TargetReady(ctx, "node-b", Player1, tf, 2, cs); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Commit(ctx, "node-a", Player1, tf, 2, cs); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.MarkTransferSent(ctx, "node-a", Player1, tf, 2, cs); err != nil {
		t.Fatal(err)
	}
	legacyFinal, err := legacy.JoinComplete(ctx, "node-b", Player1, tf, 2, cs)
	if err != nil {
		t.Fatal(err)
	}
	// Unitized same sequence (P1 already acquired in setupUnits).
	if _, err := unitized.PutPlayerData(ctx, "node-a", Player1, 1, 0, snap, cs, rid); err != nil {
		t.Fatal(err)
	}
	if _, err := unitized.Begin(ctx, "node-a", Player1, 1, "node-b", tf); err != nil {
		t.Fatal(err)
	}
	if _, err := unitized.Seal(ctx, "node-a", Player1, tf, 1, snap, cs); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := unitized.PrepareJoinWithIntent(ctx, "node-b", Player1, tf, 2, cs, true); err != nil {
		t.Fatal(err)
	}
	if _, err := unitized.TargetReady(ctx, "node-b", Player1, tf, 2, cs); err != nil {
		t.Fatal(err)
	}
	if _, err := unitized.Commit(ctx, "node-a", Player1, tf, 2, cs); err != nil {
		t.Fatal(err)
	}
	if _, err := unitized.MarkTransferSent(ctx, "node-a", Player1, tf, 2, cs); err != nil {
		t.Fatal(err)
	}
	unitFinal, err := unitized.JoinComplete(ctx, "node-b", Player1, tf, 2, cs)
	if err != nil {
		t.Fatal(err)
	}
	if legacyFinal.State != unitFinal.State || legacyFinal.OwnerNodeID != unitFinal.OwnerNodeID || legacyFinal.SessionEpoch != unitFinal.SessionEpoch || legacyFinal.TransferSent != unitFinal.TransferSent {
		t.Fatalf("legacy/unitized final mismatch: legacy=%+v unitized=%+v", legacyFinal, unitFinal)
	}
	lq, err := legacy.Query(ctx, "node-b", Player1)
	if err != nil {
		t.Fatal(err)
	}
	uq, err := unitized.Query(ctx, "node-a", Player1)
	if err != nil {
		t.Fatal(err)
	}
	if lq.OwnerNodeID != uq.OwnerNodeID || lq.SessionEpoch != uq.SessionEpoch || lq.State != uq.State {
		t.Fatalf("query mismatch: %+v vs %+v", lq, uq)
	}
	lpd, _, err := legacy.GetPlayerData(ctx, "node-b", Player1, 2)
	if err != nil {
		t.Logf("legacy GetPlayerData after ownership transfer: %v", err)
	} else {
		t.Logf("legacy player data owner=%s epoch=%d", lpd.OwnerNodeID, lpd.SessionEpoch)
	}
}
