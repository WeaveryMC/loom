package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/WeaveryMC/loom/internal/coordinator"
)

var testWorlds = []string{"minecraft:overworld", "minecraft:the_nether", "minecraft:the_end"}

func checkFile(path string) []string {
	return []string{"sh", "-c", fmt.Sprintf("test -f '%s'", path)}
}

func touchFile(path string) []string {
	return []string{"sh", "-c", fmt.Sprintf("touch '%s'", path)}
}

func setupTestMetadata(t *testing.T, directory string, owner string) string {
	t.Helper()
	metadataPath := filepath.Join(directory, "metadata.json")
	store, err := coordinator.NewFileStore(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	node, err := coordinator.Initialize("coordinator", store)
	if err != nil {
		t.Fatal(err)
	}
	for _, world := range testWorlds {
		if _, err := node.MoveFootprint(context.Background(), world, 100, 100, owner, coordinator.PlacementActive); err != nil {
			t.Fatal(err)
		}
		if _, err := node.MoveFootprint(context.Background(), world, 0, 0, owner, coordinator.PlacementActive); err != nil {
			t.Fatal(err)
		}
	}
	return metadataPath
}

func unitOwner(t *testing.T, metadataPath, world string) string {
	t.Helper()
	return footprintOwnerAt(t, metadataPath, world, 100, 100)
}

func footprintOwnerAt(t *testing.T, metadataPath, world string, x, z int) string {
	t.Helper()
	metadata, err := coordinator.LoadMetadata(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	owner, ok := coordinator.FootprintOwner(metadata.Placements, world, x, z)
	if !ok {
		t.Fatalf("world %s footprint %d,%d has no single owner", world, x, z)
	}
	return owner
}

func testConfig(metadataPath, directory string, threshold int, nodeB NodeConfig) Config {
	return Config{
		MetadataPath:         metadataPath,
		CoordinatorNodeID:    "coordinator",
		CheckIntervalMillis:  10,
		FailureThreshold:     threshold,
		ReadyTimeoutMillis:   1000,
		CommandTimeoutMillis: 1000,
		Units: []UnitConfig{{
			Name: "spawn-unit", Worlds: testWorlds, X: 100, Z: 100,
			Nodes: []NodeConfig{
				{ID: "node-a", Check: checkFile(filepath.Join(directory, "node-a.up"))},
				nodeB,
			},
		}},
	}
}

func TestSupervisorFailsOverWhenOwnerUnhealthy(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	aFile := filepath.Join(directory, "node-a.up")
	bFile := filepath.Join(directory, "node-b.up")
	if err := os.WriteFile(aFile, []byte("up"), 0o600); err != nil {
		t.Fatal(err)
	}
	config := testConfig(metadataPath, directory, 2, NodeConfig{
		ID: "node-b", Check: checkFile(bFile), Start: touchFile(bFile),
	})
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	ctx := context.Background()
	if err := supervisor.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if owner := unitOwner(t, metadataPath, testWorlds[0]); owner != "node-a" {
		t.Fatalf("healthy owner changed to %s", owner)
	}
	if _, err := os.Stat(bFile); !os.IsNotExist(err) {
		t.Fatal("standby was started while primary was healthy")
	}
	if err := os.Remove(aFile); err != nil {
		t.Fatal(err)
	}
	if err := supervisor.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if owner := unitOwner(t, metadataPath, testWorlds[0]); owner != "node-a" {
		t.Fatalf("failover happened below threshold: owner=%s", owner)
	}
	if err := supervisor.tick(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(bFile); err != nil {
		t.Fatalf("standby start command did not run: %v", err)
	}
	for _, world := range testWorlds {
		if owner := unitOwner(t, metadataPath, world); owner != "node-b" {
			t.Fatalf("world %s owner after failover = %s", world, owner)
		}
	}
	if err := supervisor.tick(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestSupervisorRollsBackPlacementWhenStandbyStartFails(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	aFile := filepath.Join(directory, "node-a.up")
	if err := os.WriteFile(aFile, []byte("up"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(aFile); err != nil {
		t.Fatal(err)
	}
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID:    "node-b",
		Check: checkFile(filepath.Join(directory, "node-b.up")),
		Start: []string{"sh", "-c", "exit 1"},
	})
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if err := supervisor.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, world := range testWorlds {
		if owner := unitOwner(t, metadataPath, world); owner != "node-a" {
			t.Fatalf("world %s was not rolled back to node-a: owner=%s", world, owner)
		}
	}
}

func TestSupervisorFailsOverExtraFootprints(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	aFile := filepath.Join(directory, "node-a.up")
	if err := os.WriteFile(aFile, []byte("up"), 0o600); err != nil {
		t.Fatal(err)
	}
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID:    "node-b",
		Check: checkFile(filepath.Join(directory, "node-b.up")),
		Start: touchFile(filepath.Join(directory, "node-b.up")),
	})
	config.Units[0].ExtraFootprints = []ExtraFootprint{{X: 0, Z: 0}}
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if err := os.Remove(aFile); err != nil {
		t.Fatal(err)
	}
	if err := supervisor.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, world := range testWorlds {
		if owner := unitOwner(t, metadataPath, world); owner != "node-b" {
			t.Fatalf("world %s main owner after failover = %s", world, owner)
		}
		if owner := footprintOwnerAt(t, metadataPath, world, 0, 0); owner != "node-b" {
			t.Fatalf("world %s anchor footprint owner after failover = %s", world, owner)
		}
	}
}

func TestSupervisorRollsBackExtraFootprintsWhenStandbyStartFails(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	aFile := filepath.Join(directory, "node-a.up")
	if err := os.WriteFile(aFile, []byte("up"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(aFile); err != nil {
		t.Fatal(err)
	}
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID:    "node-b",
		Check: checkFile(filepath.Join(directory, "node-b.up")),
		Start: []string{"sh", "-c", "exit 1"},
	})
	config.Units[0].ExtraFootprints = []ExtraFootprint{{X: 0, Z: 0}}
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if err := supervisor.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, world := range testWorlds {
		if owner := unitOwner(t, metadataPath, world); owner != "node-a" {
			t.Fatalf("world %s main owner was not rolled back: %s", world, owner)
		}
		if owner := footprintOwnerAt(t, metadataPath, world, 0, 0); owner != "node-a" {
			t.Fatalf("world %s anchor footprint was not rolled back: %s", world, owner)
		}
	}
}

func TestSupervisorRejectsExtraFootprintWithDifferentOwner(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	store, err := coordinator.NewFileStore(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	node, err := coordinator.Open("coordinator", store)
	if err != nil {
		t.Fatal(err)
	}
	for _, world := range testWorlds {
		if _, err := node.MoveFootprint(context.Background(), world, 0, 0, "node-b", coordinator.PlacementActive); err != nil {
			t.Fatal(err)
		}
	}
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID:    "node-b",
		Check: checkFile(filepath.Join(directory, "node-b.up")),
		Start: touchFile(filepath.Join(directory, "node-b.up")),
	})
	config.Units[0].ExtraFootprints = []ExtraFootprint{{X: 0, Z: 0}}
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if err := supervisor.tick(context.Background()); err == nil {
		t.Fatal("expected mismatched extra footprint owner to be rejected")
	}
}

func TestValidateConfigRequiresCheckCommand(t *testing.T) {
	config := Config{
		MetadataPath: "metadata.json", CoordinatorNodeID: "coordinator",
		Units: []UnitConfig{{
			Name: "u", Worlds: []string{"minecraft:overworld"},
			Nodes: []NodeConfig{{ID: "node-a"}},
		}},
	}
	if err := validateConfig(config); err == nil {
		t.Fatal("expected missing check command to be rejected")
	}
}
