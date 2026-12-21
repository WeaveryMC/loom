package main

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/region"
)

func TestParseOptionsRequiresExplicitPrototypeFilesAndToken(t *testing.T) {
	base := []string{
		"--listen", "127.0.0.1:0",
		"--token", "test-token",
		"--metadata-path", "/tmp/meta.json",
		"--player-session-store", "/tmp/sessions",
	}
	if _, err := parseOptions(base); err == nil {
		t.Fatal("expected --prototype-local-files to be required")
	}
	valid := append(append([]string{}, base...), "--prototype-local-files")
	options, err := parseOptions(valid)
	if err != nil {
		t.Fatalf("parseOptions valid: %v", err)
	}
	if options.maxWaitMillis != 5000 || !options.prototypeLocal {
		t.Fatalf("unexpected options: %+v", options)
	}
	noToken := []string{"--listen", "127.0.0.1:0", "--metadata-path", "/tmp/meta.json", "--player-session-store", "/tmp/s", "--prototype-local-files"}
	if _, err := parseOptions(noToken); err == nil {
		t.Fatal("expected --token to be required")
	}
	extra := append(append([]string{}, valid...), "positional")
	if _, err := parseOptions(extra); err == nil {
		t.Fatal("expected positional arguments to be rejected")
	}
	tooLong := append(append([]string{}, valid...), "--max-wait-ms", "6000")
	if _, err := parseOptions(tooLong); err == nil {
		t.Fatal("expected max-wait-ms above 5000 to be rejected")
	}
}

func TestMetadataPlacementsAdapter(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.json")
	store, err := coordinator.NewFileStore(path)
	if err != nil {
		t.Fatalf("NewFileStore: %v", err)
	}
	node, err := coordinator.Initialize("node-b", store)
	if err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if _, err := node.MoveFootprint(context.Background(), "minecraft:overworld", 100, 100, "node-a", coordinator.PlacementActive); err != nil {
		t.Fatalf("MoveFootprint: %v", err)
	}
	placements, err := (metadataPlacements{path: path}).Placements(context.Background())
	if err != nil {
		t.Fatalf("Placements: %v", err)
	}
	center := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	placement, exists := placements[center]
	if !exists || placement.OwnerNodeID != "node-a" || placement.State != "active" || placement.Generation == 0 {
		t.Fatalf("unexpected center placement: %+v exists=%v", placement, exists)
	}
	if len(placements) != 9 {
		t.Fatalf("expected 3x3 footprint placements, got %d", len(placements))
	}
}
