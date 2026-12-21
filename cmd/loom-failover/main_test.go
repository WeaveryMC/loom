package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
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

func placementAt(t *testing.T, metadataPath, world string, x, z int) (string, coordinator.PlacementState, uint64) {
	t.Helper()
	metadata, err := coordinator.LoadMetadata(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, placement := range metadata.Placements {
		if placement.World == world && placement.X == x && placement.Z == z {
			return placement.OwnerNodeID, placement.State, placement.Generation
		}
	}
	t.Fatalf("world %s placement %d,%d not found", world, x, z)
	return "", "", 0
}

func setupTestMetadataWithoutAnchor(t *testing.T, directory string, owner string) string {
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
	}
	return metadataPath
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

func TestValidateConfigRejectsOverlappingOrDuplicateFootprints(t *testing.T) {
	base := func() Config {
		return Config{
			MetadataPath: "metadata.json", CoordinatorNodeID: "coordinator",
			Units: []UnitConfig{{
				Name: "u", Worlds: []string{"minecraft:overworld"}, X: 100, Z: 100,
				Nodes: []NodeConfig{{ID: "node-a", Check: []string{"true"}}},
			}},
		}
	}
	for _, extra := range []ExtraFootprint{{X: 100, Z: 100}, {X: 104, Z: 100}, {X: 100, Z: 96}} {
		config := base()
		config.Units[0].ExtraFootprints = []ExtraFootprint{extra}
		if err := validateConfig(config); err == nil {
			t.Fatalf("extra footprint %d,%d within the 3x3 + halo of the unit footprint was accepted", extra.X, extra.Z)
		}
	}
	valid := base()
	valid.Units[0].ExtraFootprints = []ExtraFootprint{{X: 0, Z: 0}, {X: 105, Z: 100}}
	if err := validateConfig(valid); err != nil {
		t.Fatalf("far extra footprints (distance >= 5) were rejected: %v", err)
	}
	closeExtras := base()
	closeExtras.Units[0].ExtraFootprints = []ExtraFootprint{{X: 0, Z: 0}, {X: 4, Z: 0}}
	if err := validateConfig(closeExtras); err == nil {
		t.Fatal("extra footprints within distance 4 of each other were accepted")
	}
	duplicateAcrossUnits := base()
	duplicateAcrossUnits.Units = append(duplicateAcrossUnits.Units, UnitConfig{
		Name: "other", Worlds: []string{"minecraft:overworld"}, X: 100, Z: 100,
		ExtraFootprints: []ExtraFootprint{{X: 0, Z: 0}},
		Nodes:           []NodeConfig{{ID: "node-c", Check: []string{"true"}}},
	})
	if err := validateConfig(duplicateAcrossUnits); err == nil {
		t.Fatal("footprints shared between same-world units were accepted")
	}
	disjointWorlds := base()
	disjointWorlds.Units = append(disjointWorlds.Units, UnitConfig{
		Name: "nether-only", Worlds: []string{"minecraft:the_nether"}, X: 100, Z: 100,
		Nodes: []NodeConfig{{ID: "node-c", Check: []string{"true"}}},
	})
	if err := validateConfig(disjointWorlds); err != nil {
		t.Fatalf("units that never share a world were rejected: %v", err)
	}
	sharedWorldFiveApart := base()
	sharedWorldFiveApart.Units = append(sharedWorldFiveApart.Units, UnitConfig{
		Name: "overworld-other", Worlds: []string{"minecraft:overworld"}, X: 105, Z: 100,
		Nodes: []NodeConfig{{ID: "node-c", Check: []string{"true"}}},
	})
	if err := validateConfig(sharedWorldFiveApart); err != nil {
		t.Fatalf("same-world footprints at distance 5 were rejected: %v", err)
	}
	sharedWorldFourApart := base()
	sharedWorldFourApart.Units = append(sharedWorldFourApart.Units, UnitConfig{
		Name: "overworld-other", Worlds: []string{"minecraft:overworld"}, X: 104, Z: 100,
		Nodes: []NodeConfig{{ID: "node-c", Check: []string{"true"}}},
	})
	if err := validateConfig(sharedWorldFourApart); err == nil {
		t.Fatal("same-world footprints at distance 4 were accepted")
	}
}

func TestSupervisorRejectsMissingExtraFootprint(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadataWithoutAnchor(t, directory, "node-a")
	aFile := filepath.Join(directory, "node-a.up")
	if err := os.WriteFile(aFile, []byte("up"), 0o600); err != nil {
		t.Fatal(err)
	}
	bFile := filepath.Join(directory, "node-b.up")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: checkFile(bFile), Start: touchFile(bFile),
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
	if err := supervisor.tick(context.Background()); err == nil {
		t.Fatal("expected unassigned extra footprint to be rejected")
	}
	if _, err := os.Stat(bFile); !os.IsNotExist(err) {
		t.Fatal("standby was started despite an unassigned extra footprint")
	}
	for _, world := range testWorlds {
		if owner := unitOwner(t, metadataPath, world); owner != "node-a" {
			t.Fatalf("world %s main owner changed to %s", world, owner)
		}
	}
}

func TestSupervisorRollsBackPartiallyMovedFootprints(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	// A node-a placement at (3,0) is valid while the anchor footprint is node-a, but it
	// blocks moving the anchor to node-b (different owners would share a Region halo).
	store, err := coordinator.NewFileStore(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	node, err := coordinator.Open("coordinator", store)
	if err != nil {
		t.Fatal(err)
	}
	for _, world := range testWorlds {
		if _, err := node.MoveFootprint(context.Background(), world, 3, 0, "node-a", coordinator.PlacementActive); err != nil {
			t.Fatal(err)
		}
	}
	bFile := filepath.Join(directory, "node-b.up")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: checkFile(bFile), Start: touchFile(bFile),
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
	if _, err := os.Stat(bFile); !os.IsNotExist(err) {
		t.Fatal("standby was started even though the extra footprint could not be moved")
	}
	for index, world := range testWorlds {
		owner, _, generation := placementAt(t, metadataPath, world, 100, 100)
		if owner != "node-a" {
			t.Fatalf("world %s main footprint was not rolled back: owner=%s", world, owner)
		}
		// Move order is world by world: only the first world's main footprint moved before
		// the anchor footprint of that world failed and was rolled back.
		if index == 0 && generation < 3 {
			t.Fatalf("world %s main footprint never moved before rollback: generation=%d", world, generation)
		}
		if owner := footprintOwnerAt(t, metadataPath, world, 0, 0); owner != "node-a" {
			t.Fatalf("world %s anchor footprint owner = %s", world, owner)
		}
	}
}

func TestSupervisorRollsBackWhenStandbyIsNotReady(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID:    "node-b",
		Check: checkFile(filepath.Join(directory, "node-b.up")),
		Start: []string{"true"},
	})
	config.ReadyTimeoutMillis = 50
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
			t.Fatalf("world %s main footprint was not rolled back after readiness timeout: %s", world, owner)
		}
		if owner := footprintOwnerAt(t, metadataPath, world, 0, 0); owner != "node-a" {
			t.Fatalf("world %s anchor footprint was not rolled back after readiness timeout: %s", world, owner)
		}
		if _, _, generation := placementAt(t, metadataPath, world, 0, 0); generation < 3 {
			t.Fatalf("world %s anchor footprint never moved before rollback: generation=%d", world, generation)
		}
	}
}

func TestSupervisorRestoresPreviousPlacementStateOnRollback(t *testing.T) {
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
		if _, err := node.MoveFootprint(context.Background(), world, 0, 0, "node-a", coordinator.PlacementPlanned); err != nil {
			t.Fatal(err)
		}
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
		owner, state, _ := placementAt(t, metadataPath, world, 0, 0)
		if owner != "node-a" || state != coordinator.PlacementPlanned {
			t.Fatalf("world %s anchor rollback = %s/%s, want node-a/planned", world, owner, state)
		}
		owner, state, _ = placementAt(t, metadataPath, world, 100, 100)
		if owner != "node-a" || state != coordinator.PlacementActive {
			t.Fatalf("world %s main rollback = %s/%s, want node-a/active", world, owner, state)
		}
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

func TestSupervisorLogsPhase0TimingFields(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	bFile := filepath.Join(directory, "node-b.up")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: checkFile(bFile), Start: touchFile(bFile),
	})
	config.Units[0].ExtraFootprints = []ExtraFootprint{{X: 0, Z: 0}}
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	var logs []string
	supervisor.logf = func(format string, args ...any) { logs = append(logs, fmt.Sprintf(format, args...)) }
	if err := supervisor.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	all := strings.Join(logs, "\n")
	for _, want := range []string{
		"owner node-a unhealthy (1/1); starting failover check_ms=",
		"since_first_ms=",
		"move_unit_started target=node-b footprints=6",
		"move_footprint_completed world=minecraft:overworld footprint=100,100 target=node-b duration_ms=",
		"move_unit_completed target=node-b footprints=6 duration_ms=",
		"start_issued node=node-b",
		"start_returned node=node-b ok=true duration_ms=",
		"ready_observed node=node-b ok=true duration_ms=",
		"failed over from node-a to node-b total_ms=",
		"move_ms=",
		"start_ms=",
		"ready_ms=",
	} {
		if !strings.Contains(all, want) {
			t.Fatalf("missing timing log %q in:\n%s", want, all)
		}
	}
}

func TestSupervisorWritesStandbyActivationToken(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-b")
	bFile := filepath.Join(directory, "node-b.up")
	tokenFile := filepath.Join(directory, "standby.activation")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: checkFile(bFile), Start: touchFile(bFile), ActivationFile: tokenFile,
	})
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	written, err := supervisor.writeActivationToken(config.Units[0], config.Units[0].Nodes[1])
	if err != nil {
		t.Fatal(err)
	}
	if written != tokenFile {
		t.Fatalf("activation token path = %q, want %q", written, tokenFile)
	}
	raw, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatalf("activation token was not written: %v", err)
	}
	fields := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("malformed activation token line %q", line)
		}
		fields[key] = value
	}
	for key, want := range map[string]string{
		"protocol_version": "1", "node_id": "node-b", "owner_node_id": "node-b",
		"unit": "spawn-unit", "expected_lease_epoch": "0", "ttl_ms": "30000",
	} {
		if fields[key] != want {
			t.Fatalf("activation token %s=%q, want %q\n%s", key, fields[key], want, raw)
		}
	}
	if len(fields["placement_generation"]) == 0 || fields["placement_generation"] == "0" {
		t.Fatalf("activation token placement_generation missing/zero: %q", fields["placement_generation"])
	}
	if len(fields["activation_nonce"]) != 32 {
		t.Fatalf("activation token nonce=%q, want 32 hex characters", fields["activation_nonce"])
	}
	if fields["issued_at_ms"] == "" || fields["issued_at_ms"] == "0" {
		t.Fatalf("activation token issued_at_ms missing: %q", fields["issued_at_ms"])
	}
}

func TestSupervisorRemovesActivationTokenWhenStandbyNotReady(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	tokenFile := filepath.Join(directory, "standby.activation")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: checkFile(filepath.Join(directory, "node-b.up")), Start: []string{"true"},
		ActivationFile: tokenFile,
	})
	config.ReadyTimeoutMillis = 50
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if err := supervisor.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tokenFile); !os.IsNotExist(err) {
		t.Fatalf("activation token was not removed after readiness failure: %v", err)
	}
	for _, world := range testWorlds {
		if owner := unitOwner(t, metadataPath, world); owner != "node-a" {
			t.Fatalf("world %s was not rolled back to node-a: owner=%s", world, owner)
		}
	}
}

func TestSupervisorPublishesActivationTokenBeforeStartAndRemovesItAfterReady(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	bFile := filepath.Join(directory, "node-b.up")
	tokenFile := filepath.Join(directory, "standby.activation")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: checkFile(bFile),
		Start:          []string{"sh", "-c", "test -f " + tokenFile + " && touch " + bFile},
		ActivationFile: tokenFile,
	})
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if err := supervisor.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(bFile); err != nil {
		t.Fatalf("start command did not observe the activation token before readiness: %v", err)
	}
	if _, err := os.Stat(tokenFile); !os.IsNotExist(err) {
		t.Fatalf("activation token was not removed after readiness: %v", err)
	}
	if owner := unitOwner(t, metadataPath, testWorlds[0]); owner != "node-b" {
		t.Fatalf("owner after failover = %s", owner)
	}
}

func TestSupervisorRemovesActivationTokenWhenStartFails(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-a")
	tokenFile := filepath.Join(directory, "standby.activation")
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: checkFile(filepath.Join(directory, "node-b.up")),
		Start: []string{"sh", "-c", "exit 1"}, ActivationFile: tokenFile,
	})
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if err := supervisor.tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tokenFile); !os.IsNotExist(err) {
		t.Fatalf("activation token was not removed after start failure: %v", err)
	}
	for _, world := range testWorlds {
		if owner := unitOwner(t, metadataPath, world); owner != "node-a" {
			t.Fatalf("world %s was not rolled back to node-a: owner=%s", world, owner)
		}
	}
}

func TestValidateConfigActivationTtlRange(t *testing.T) {
	base := Config{
		MetadataPath: "metadata.json", CoordinatorNodeID: "coordinator",
		Units: []UnitConfig{{
			Name: "u", Worlds: []string{"minecraft:overworld"},
			Nodes: []NodeConfig{{ID: "node-a", Check: []string{"true"}}},
		}},
	}
	for _, ttl := range []int{500, -1, 3_600_001} {
		config := base
		config.ActivationTtlMillis = ttl
		if err := validateConfig(config); err == nil {
			t.Fatalf("activation_ttl_millis=%d was accepted", ttl)
		}
	}
	for _, ttl := range []int{0, 1000, 30_000, 3_600_000} {
		config := base
		config.ActivationTtlMillis = ttl
		if err := validateConfig(config); err != nil {
			t.Fatalf("activation_ttl_millis=%d was rejected: %v", ttl, err)
		}
	}
}

func TestSupervisorWritesSignedActivationToken(t *testing.T) {
	directory := t.TempDir()
	metadataPath := setupTestMetadata(t, directory, "node-b")
	tokenFile := filepath.Join(directory, "standby.activation")
	keyFile := filepath.Join(directory, "activation-signing.key")
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		t.Fatal(err)
	}
	privateKey := ed25519.NewKeyFromSeed(seed)
	publicKey := privateKey.Public().(ed25519.PublicKey)
	if err := os.WriteFile(keyFile, []byte(base64.StdEncoding.EncodeToString(seed)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	config := testConfig(metadataPath, directory, 1, NodeConfig{
		ID: "node-b", Check: []string{"true"}, ActivationFile: tokenFile,
	})
	config.ActivationSigningKey = keyFile
	config.ActivationSigningKeyID = "key-1"
	supervisor, err := newSupervisor(context.Background(), config)
	if err != nil {
		t.Fatal(err)
	}
	supervisor.logf = func(format string, args ...any) { t.Logf(format, args...) }
	if _, err := supervisor.writeActivationToken(config.Units[0], config.Units[0].Nodes[1]); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(tokenFile)
	if err != nil {
		t.Fatal(err)
	}
	fields := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			t.Fatalf("malformed signed activation token line %q", line)
		}
		fields[key] = value
	}
	for key, want := range map[string]string{"protocol_version": "2", "node_id": "node-b", "owner_node_id": "node-b", "unit": "spawn-unit", "expected_lease_epoch": "0", "ttl_ms": "30000", "key_id": "key-1", "coordinator_node_id": "coordinator", "authority_epoch": "0"} {
		if fields[key] != want {
			t.Fatalf("signed activation token %s=%q, want %q\n%s", key, fields[key], want, raw)
		}
	}
	if fields["placement_revision"] == "" {
		t.Fatalf("signed activation token placement_revision missing: %s", raw)
	}
	signature, err := hex.DecodeString(fields["signature"])
	if err != nil || len(signature) != ed25519.SignatureSize {
		t.Fatalf("signed activation token signature invalid: %q", fields["signature"])
	}
	canonical := fmt.Sprintf("loom-standby-activation-v2\nprotocol_version=2\nnode_id=%s\nowner_node_id=%s\nunit=%s\nplacement_generation=%s\nexpected_lease_epoch=0\nactivation_nonce=%s\nissued_at_ms=%s\nttl_ms=%s\ncoordinator_node_id=%s\nplacement_revision=%s\nauthority_epoch=0\n",
		fields["node_id"], fields["owner_node_id"], fields["unit"], fields["placement_generation"], fields["activation_nonce"],
		fields["issued_at_ms"], fields["ttl_ms"], fields["coordinator_node_id"], fields["placement_revision"])
	if !ed25519.Verify(publicKey, []byte(canonical), signature) {
		t.Fatalf("signed activation token signature did not verify for canonical payload: %q", canonical)
	}
}

func TestValidateActivationSigning(t *testing.T) {
	directory := t.TempDir()
	badKey := filepath.Join(directory, "bad.key")
	if err := os.WriteFile(badKey, []byte("AAAA\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateActivationSigning(Config{ActivationSigningKey: badKey}); err == nil {
		t.Fatal("invalid signing key was accepted at startup")
	}
	seed := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seed); err != nil {
		t.Fatal(err)
	}
	goodKey := filepath.Join(directory, "good.key")
	if err := os.WriteFile(goodKey, []byte(base64.StdEncoding.EncodeToString(seed)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := validateActivationSigning(Config{ActivationSigningKey: goodKey, ActivationSigningKeyID: "key-1"}); err != nil {
		t.Fatalf("valid signing key/config was rejected: %v", err)
	}
	if err := validateActivationSigning(Config{ActivationSigningKeyID: "bad id"}); err == nil {
		t.Fatal("invalid activation_signing_key_id was accepted")
	}
	if err := validateActivationSigning(Config{}); err != nil {
		t.Fatalf("empty signing config must stay valid (v1 compatibility): %v", err)
	}
}
