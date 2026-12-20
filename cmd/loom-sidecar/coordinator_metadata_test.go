package main

import (
	"path/filepath"
	"testing"

	"github.com/WeaveryMC/loom/internal/coordinator"
)

// writeCoordinatorMetadata initializes a valid coordinator metadata file. Player
// sessions now require --coordinator-metadata even when the smoke tests do not
// exercise placement-authorized player-data operations; an empty placement set
// still fails closed for every Region.
func writeCoordinatorMetadata(t *testing.T, directory string) string {
	t.Helper()
	path := filepath.Join(directory, "coordinator-metadata.json")
	store, err := coordinator.NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := coordinator.Initialize("coordinator-smoke", store); err != nil {
		t.Fatalf("initialize coordinator metadata: %v", err)
	}
	metadata, err := coordinator.LoadMetadata(path)
	if err != nil || metadata.Leader != "coordinator-smoke" {
		t.Fatalf("load coordinator metadata: %+v, %v", metadata, err)
	}
	return path
}
