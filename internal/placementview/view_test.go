package placementview

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/ingress"
)

func writeFailoverConfig(t *testing.T, path string, units []map[string]any) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"units": units})
	if err != nil {
		t.Fatalf("marshal failover config: %v", err)
	}
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatalf("write failover config: %v", err)
	}
}

func seedPlacement(t *testing.T, directory string) (string, string, *coordinator.FileStore, *coordinator.Coordinator) {
	t.Helper()
	metadataPath := filepath.Join(directory, "metadata.json")
	failoverPath := filepath.Join(directory, "failover.json")
	store, err := coordinator.NewFileStore(metadataPath)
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
	writeFailoverConfig(t, failoverPath, []map[string]any{{
		"name": "main-region", "worlds": []string{"minecraft:overworld"}, "x": 100, "z": 100,
		"extra_footprints": []map[string]int{{"x": 0, "z": 0}},
	}})
	return metadataPath, failoverPath, store, node
}

func TestBuildPlacementViewUnitsAndRevision(t *testing.T) {
	directory := t.TempDir()
	metadataPath, failoverPath, store, node := seedPlacement(t, directory)
	config := Config{MetadataPath: metadataPath, FailoverConfigPath: failoverPath, StaleMillis: 15000}
	view, err := Build(config)
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if view.SchemaVersion != ingress.PlacementViewSchemaVersion || !strings.HasPrefix(view.Revision, "sha256:") {
		t.Fatalf("unexpected view metadata: %+v", view)
	}
	if len(view.Units) != 1 || view.Units[0].Unit != "main-region" || view.Units[0].MainX != 100 ||
		len(view.Units[0].ExtraFootprints) != 1 || len(view.Placements) != 9 {
		t.Fatalf("unexpected view content: %+v", view)
	}
	if _, err := ingress.ValidatePlacementView(view, time.UnixMilli(view.ObservedAtMillis)); err != nil {
		t.Fatalf("ValidatePlacementView: %v", err)
	}
	if _, err := node.MoveFootprint(context.Background(), "minecraft:overworld", 100, 100, "node-b", coordinator.PlacementActive); err != nil {
		t.Fatalf("MoveFootprint node-b: %v", err)
	}
	_ = store
	second, err := Build(config)
	if err != nil {
		t.Fatalf("Build after move: %v", err)
	}
	if second.Revision == view.Revision {
		t.Fatal("revision must change after a placement move")
	}
	foundOwner := false
	for _, placement := range second.Placements {
		if placement.World == "minecraft:overworld" && placement.X == 100 && placement.Z == 100 {
			foundOwner = placement.OwnerNodeID == "node-b" && placement.Generation == 2
		}
	}
	if !foundOwner {
		t.Fatalf("expected node-b generation 2 placement: %+v", second.Placements)
	}
}

func TestBuildRejectsMissingUnitsAndInvalidConfig(t *testing.T) {
	directory := t.TempDir()
	metadataPath, failoverPath, _, _ := seedPlacement(t, directory)
	if _, err := Build(Config{MetadataPath: metadataPath, FailoverConfigPath: failoverPath, StaleMillis: 10}); err == nil {
		t.Fatal("expected invalid stale range to fail")
	}
	writeFailoverConfig(t, failoverPath, nil)
	config := Config{MetadataPath: metadataPath, FailoverConfigPath: failoverPath, StaleMillis: 15000}
	if _, err := Build(config); err == nil {
		t.Fatal("expected missing units to fail")
	}
	writeFailoverConfig(t, failoverPath, []map[string]any{{"name": "", "worlds": []string{"minecraft:overworld"}, "x": 100, "z": 100}})
	if _, err := Build(config); err == nil {
		t.Fatal("expected missing unit name to fail")
	}
}

func TestHandlerAuthAndReadOnlyPlacement(t *testing.T) {
	directory := t.TempDir()
	metadataPath, failoverPath, _, node := seedPlacement(t, directory)
	config := Config{MetadataPath: metadataPath, FailoverConfigPath: failoverPath, StaleMillis: 15000}
	handler, err := NewHandler(config, "view-token", 2*time.Second)
	if err != nil {
		t.Fatalf("NewHandler: %v", err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()
	request, _ := http.NewRequest(http.MethodGet, server.URL+"/v1/placement", nil)
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("unauthenticated request: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauthenticated status = %d", response.StatusCode)
	}
	request, _ = http.NewRequest(http.MethodGet, server.URL+"/v1/placement", nil)
	request.Header.Set("Authorization", "Bearer view-token")
	response, err = http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("placement request: %v", err)
	}
	defer response.Body.Close()
	var view ingress.PlacementView
	if response.StatusCode != http.StatusOK || json.NewDecoder(response.Body).Decode(&view) != nil {
		t.Fatalf("placement response status = %d", response.StatusCode)
	}
	if view.Revision == "" || len(view.Placements) != 9 {
		t.Fatalf("unexpected placement response: %+v", view)
	}
	health, err := http.Get(server.URL + "/v1/healthz")
	if err != nil || health.StatusCode != http.StatusOK {
		t.Fatalf("healthz: status=%v err=%v", health, err)
	}
	health.Body.Close()

	// Watch: after_revision equal to the current revision long-polls until a
	// placement move changes the content revision.
	watchURL := server.URL + "/v1/placement?wait_ms=2000&after_revision=" + view.Revision
	watchRequest, _ := http.NewRequest(http.MethodGet, watchURL, nil)
	watchRequest.Header.Set("Authorization", "Bearer view-token")
	resultCh := make(chan *http.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		watchResponse, err := http.DefaultClient.Do(watchRequest)
		if err != nil {
			errCh <- err
			return
		}
		resultCh <- watchResponse
	}()
	time.Sleep(150 * time.Millisecond)
	if _, err := node.MoveFootprint(context.Background(), "minecraft:overworld", 100, 100, "node-b", coordinator.PlacementActive); err != nil {
		t.Fatalf("MoveFootprint during watch: %v", err)
	}
	select {
	case err := <-errCh:
		t.Fatalf("watch request: %v", err)
	case watchResponse := <-resultCh:
		defer watchResponse.Body.Close()
		var changed ingress.PlacementView
		if watchResponse.StatusCode != http.StatusOK || json.NewDecoder(watchResponse.Body).Decode(&changed) != nil {
			t.Fatalf("watch response status = %d", watchResponse.StatusCode)
		}
		if changed.Revision == view.Revision {
			t.Fatalf("watch did not observe revision change: %s", changed.Revision)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("watch request did not return after placement move")
	}
}
