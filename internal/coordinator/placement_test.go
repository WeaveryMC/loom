package coordinator

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/WeaveryMC/loom/internal/roles"
)

func TestUpdatePlacementPersistsAndFencesGenerations(t *testing.T) {
	directory := t.TempDir()
	store, _ := NewFileStore(filepath.Join(directory, "metadata.json"))
	node, err := Initialize("node-a", store)
	if err != nil {
		t.Fatal(err)
	}
	planned := Placement{World: "minecraft:overworld", X: 100, Z: 100, OwnerNodeID: "node-a",
		Generation: 1, State: PlacementPlanned}
	if _, err := node.UpdatePlacement(context.Background(), planned); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open("node-a", store)
	if err != nil {
		t.Fatal(err)
	}
	status, err := reopened.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Placements) != 1 || status.Placements[0] != planned {
		t.Fatalf("unexpected placements after reload: %+v", status.Placements)
	}
	if _, err := reopened.UpdatePlacement(context.Background(), planned); err != nil {
		t.Fatalf("idempotent placement update failed: %v", err)
	}
	conflicting := planned
	conflicting.OwnerNodeID = "node-b"
	if _, err := reopened.UpdatePlacement(context.Background(), conflicting); err == nil || !strings.Contains(err.Error(), "conflicts") {
		t.Fatalf("expected same-generation conflict, got %v", err)
	}
	skipped := planned
	skipped.Generation = 3
	if _, err := reopened.UpdatePlacement(context.Background(), skipped); err == nil || !strings.Contains(err.Error(), "advance by exactly one") {
		t.Fatalf("expected generation gap rejection, got %v", err)
	}
	active := planned
	active.Generation = 2
	active.State = PlacementActive
	if _, err := reopened.UpdatePlacement(context.Background(), active); err != nil {
		t.Fatal(err)
	}
	again, err := reopened.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(again.Placements) != 1 || again.Placements[0] != active {
		t.Fatalf("unexpected active placement: %+v", again.Placements)
	}
	newRegion := Placement{World: "minecraft:overworld", X: 104, Z: 100, OwnerNodeID: "node-a",
		Generation: 2, State: PlacementPlanned}
	if _, err := reopened.UpdatePlacement(context.Background(), newRegion); err == nil || !strings.Contains(err.Error(), "must be 1") {
		t.Fatalf("expected new placement generation check, got %v", err)
	}
}

func TestPlacementOverlapRequiresCommonOwner(t *testing.T) {
	directory := t.TempDir()
	store, _ := NewFileStore(filepath.Join(directory, "metadata.json"))
	node, err := Initialize("node-a", store)
	if err != nil {
		t.Fatal(err)
	}
	first := Placement{World: "minecraft:overworld", X: 0, Z: 0, OwnerNodeID: "node-a",
		Generation: 1, State: PlacementPlanned}
	if _, err := node.UpdatePlacement(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	overlapping := Placement{World: "minecraft:overworld", X: 2, Z: 0, OwnerNodeID: "node-b",
		Generation: 1, State: PlacementPlanned}
	if _, err := node.UpdatePlacement(context.Background(), overlapping); err == nil || !strings.Contains(err.Error(), "overlap") {
		t.Fatalf("expected overlapping footprint rejection, got %v", err)
	}
	status, err := node.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Placements) != 1 {
		t.Fatalf("rejected placement mutated metadata: %+v", status.Placements)
	}
	separate := Placement{World: "minecraft:overworld", X: 3, Z: 0, OwnerNodeID: "node-b",
		Generation: 1, State: PlacementPlanned}
	if _, err := node.UpdatePlacement(context.Background(), separate); err != nil {
		t.Fatalf("non-overlapping placement failed: %v", err)
	}
	if owner, ok := FootprintOwner([]Placement{first}, "minecraft:overworld", 0, 0); ok || owner != "" {
		t.Fatalf("incomplete footprint should not have an owner: %q %v", owner, ok)
	}
	full := make([]Placement, 0, 9)
	for _, center := range Footprint("minecraft:overworld", 0, 0) {
		full = append(full, Placement{World: center.World, X: center.X, Z: center.Z, OwnerNodeID: "node-a",
			Generation: 1, State: PlacementActive})
	}
	if owner, ok := FootprintOwner(full, "minecraft:overworld", 0, 0); !ok || owner != "node-a" {
		t.Fatalf("expected complete footprint owner node-a, got %q %v", owner, ok)
	}
	full[0].OwnerNodeID = "node-b"
	if owner, ok := FootprintOwner(full, "minecraft:overworld", 0, 0); ok || owner != "" {
		t.Fatalf("mixed footprint should not have an owner: %q %v", owner, ok)
	}
}

func TestPlacementMetadataCanonicalOrderAndRolesUpdate(t *testing.T) {
	directory := t.TempDir()
	store, _ := NewFileStore(filepath.Join(directory, "metadata.json"))
	node, err := Initialize("node-a", store)
	if err != nil {
		t.Fatal(err)
	}
	first := Placement{World: "minecraft:overworld", X: 100, Z: 100, OwnerNodeID: "node-a",
		Generation: 1, State: PlacementActive}
	second := Placement{World: "minecraft:overworld", X: 103, Z: 100, OwnerNodeID: "node-b",
		Generation: 1, State: PlacementPlanned}
	if _, err := node.UpdatePlacement(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if _, err := node.UpdatePlacement(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	if err := node.Update(context.Background(), roles.DesiredState{ConfigVersion: 2}); err != nil {
		t.Fatal(err)
	}
	status, err := node.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Placements) != 2 {
		t.Fatalf("role update dropped placements: %+v", status.Placements)
	}
	left := testMetadata()
	left.Placements = []Placement{second, first}
	right := testMetadata()
	right.Placements = []Placement{first, second}
	if err := left.seal(); err != nil {
		t.Fatal(err)
	}
	if err := right.seal(); err != nil {
		t.Fatal(err)
	}
	if left.Checksum != right.Checksum {
		t.Fatalf("placement order changed checksum: %s != %s", left.Checksum, right.Checksum)
	}
	if err := left.validate(); err != nil {
		t.Fatalf("canonical metadata did not validate: %v", err)
	}
}

func TestRestorePreservesPlacementsAndRejectsStandbyWrites(t *testing.T) {
	directory := t.TempDir()
	sourceStore, _ := NewFileStore(filepath.Join(directory, "source.json"))
	source, err := Initialize("node-a", sourceStore)
	if err != nil {
		t.Fatal(err)
	}
	placement := Placement{World: "minecraft:overworld", X: 100, Z: 100, OwnerNodeID: "node-a",
		Generation: 1, State: PlacementActive}
	if _, err := source.UpdatePlacement(context.Background(), placement); err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(directory, "backup.json")
	if err := source.Backup(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	targetStore, _ := NewFileStore(filepath.Join(directory, "target.json"))
	target, err := Open("node-b", targetStore)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Restore(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	status, err := target.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(status.Placements) != 1 || status.Placements[0] != placement {
		t.Fatalf("restore dropped placements: %+v", status.Placements)
	}
	next := placement
	next.Generation = 2
	next.OwnerNodeID = "node-b"
	if _, err := target.UpdatePlacement(context.Background(), next); err == nil || !strings.Contains(err.Error(), "not leader") {
		t.Fatalf("standby placement update should fail, got %v", err)
	}
}
