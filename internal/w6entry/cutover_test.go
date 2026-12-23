package w6entry

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestW6CutoverStrictEpochs(t *testing.T) {
	e, err := ComputeCutoverEpochs(LegacyEpochInput{RegionEpochs: []uint64{3, 7}, HighWaterEpochs: []uint64{9, 2}, PlacementGenerations: []uint64{4}, SessionEpochs: []uint64{2, 12}})
	if err != nil {
		t.Fatal(err)
	}
	if e.OwnershipEpoch != 10 || e.HighWaterEpoch != 10 || e.PlacementGeneration != 5 || e.SessionEpoch != 13 {
		t.Fatalf("strict epochs wrong: %+v", e)
	}
	if !(e.OwnershipEpoch > 7 && e.OwnershipEpoch > 9 && e.SessionEpoch > 12 && e.SessionEpoch > e.OwnershipEpoch && e.PlacementGeneration > 4) {
		t.Fatalf("not strictly greater: %+v", e)
	}
	if _, err := ComputeCutoverEpochs(LegacyEpochInput{RegionEpochs: []uint64{^uint64(0)}}); !errors.Is(err, ErrInvalidCutover) {
		t.Fatalf("overflow: %v", err)
	}
}

func TestW6CutoverRollbackRPOAndNoInPlace(t *testing.T) {
	backup := time.Date(2026, 12, 23, 8, 0, 0, 0, time.UTC)
	before, err := RollbackFor(CutoverBeforeActivate, backup)
	if err != nil {
		t.Fatal(err)
	}
	if before.InPlace || !before.RestoreLegacyBackup || !before.IsolateUnitized || !before.RequiresApproval || !before.RPO.Equal(backup) {
		t.Fatalf("pre-activate rollback: %+v", before)
	}
	after, err := RollbackFor(CutoverAfterActivate, backup)
	if err != nil {
		t.Fatal(err)
	}
	if after.InPlace || !after.RestoreLegacyBackup || !after.IsolateUnitized || !after.RequiresApproval || !after.RPO.Equal(backup) {
		t.Fatalf("post-activate rollback: %+v", after)
	}
	if !strings.Contains(strings.ToLower(after.DataLoss), "lost") || !strings.Contains(after.DataLoss, "RPO") {
		t.Fatalf("post-activate RPO not explicit: %+v", after)
	}
	if _, err := RollbackFor("unknown", backup); !errors.Is(err, ErrInvalidCutover) {
		t.Fatalf("unknown phase: %v", err)
	}
}

func TestW6ModeConsistencyAndCutoverAPI(t *testing.T) {
	rec := ModeRecord{WorldID: "world", Mode: ModeUnitized, CutoverID: "c1"}
	marker := ModeMarker{WorldID: "world", Mode: ModeUnitized, CutoverID: "c1"}
	if err := ModeConsistency(ModeUnitized, rec, marker); err != nil {
		t.Fatalf("consistent: %v", err)
	}
	marker.CutoverID = "other"
	if err := ModeConsistency(ModeUnitized, rec, marker); !errors.Is(err, ErrCutoverRecovery) {
		t.Fatalf("cutover recovery: %v", err)
	}
	marker = ModeMarker{WorldID: "world", Mode: ModeLegacy}
	if err := ModeConsistency(ModeLegacy, ModeRecord{WorldID: "world", Mode: ModeLegacy}, marker); err != nil {
		t.Fatalf("legacy consistent: %v", err)
	}
	if W1CutoverImportAPI == "" || W3CutoverImportAPI == "" || W5CutoverImportAPI == "" {
		t.Fatal("cutover import API names must be frozen")
	}
}
