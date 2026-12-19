package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/region"
)

func TestMetadataPlacementSourceReadsCurrentPlacements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.json")
	store, _ := coordinator.NewFileStore(path)
	node, err := coordinator.Initialize("node-a", store)
	if err != nil {
		t.Fatal(err)
	}
	placement := coordinator.Placement{World: "minecraft:overworld", X: 100, Z: 100, OwnerNodeID: "node-a",
		Generation: 1, State: coordinator.PlacementActive}
	if _, err := node.UpdatePlacement(context.Background(), placement); err != nil {
		t.Fatal(err)
	}
	source := metadataPlacementSource{path: path}
	placements, err := source.Placements(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	got, ok := placements[region.ID{World: "minecraft:overworld", X: 100, Z: 100}]
	if !ok || got != (authority.Placement{Owner: "node-a", Generation: 1, State: authority.PlacementActive}) {
		t.Fatalf("unexpected placement mapping: %+v", placements)
	}
	changed := placement
	changed.Generation = 2
	changed.State = coordinator.PlacementActive
	changed.OwnerNodeID = "node-b"
	if _, err := node.UpdatePlacement(context.Background(), changed); err != nil {
		t.Fatal(err)
	}
	placements, err = source.Placements(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if placements[region.ID{World: "minecraft:overworld", X: 100, Z: 100}].Owner != "node-b" {
		t.Fatalf("placement source did not reload metadata: %+v", placements)
	}
}
