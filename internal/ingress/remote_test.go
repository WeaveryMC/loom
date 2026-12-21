package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
)

func TestHTTPPlacementSourceFetchesValidatedViewAndUsesToken(t *testing.T) {
	now := time.Now()
	view := baseView(now)
	view.Revision = "rev-http"
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/v1/placement" || request.Header.Get("Authorization") != "Bearer placement-token" {
			http.Error(response, "forbidden", http.StatusForbidden)
			return
		}
		calls.Add(1)
		_ = json.NewEncoder(response).Encode(view)
	}))
	defer server.Close()
	source, err := NewHTTPPlacementSource(server.URL, "placement-token", server.Client(), time.Second)
	if err != nil {
		t.Fatalf("NewHTTPPlacementSource: %v", err)
	}
	first, err := source.View(context.Background())
	if err != nil {
		t.Fatalf("View: %v", err)
	}
	if first.Revision != "rev-http" || len(first.Units) != 1 || len(first.Placements) != 9 {
		t.Fatalf("unexpected view: %+v", first)
	}
	if _, err := source.View(context.Background()); err != nil {
		t.Fatalf("cached View: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected one fetch within refresh interval, got %d", calls.Load())
	}
	badSource, _ := NewHTTPPlacementSource(server.URL, "wrong-token", server.Client(), time.Second)
	if _, err := badSource.View(context.Background()); err == nil {
		t.Fatal("expected non-200 placement view to fail")
	}
}

func TestHTTPPlacementSourceRejectsStaleView(t *testing.T) {
	stale := baseView(time.Now().Add(-20 * time.Second))
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		_ = json.NewEncoder(response).Encode(stale)
	}))
	defer server.Close()
	source, _ := NewHTTPPlacementSource(server.URL, "token", server.Client(), time.Second)
	if _, err := source.View(context.Background()); !errors.Is(err, ErrPlacementViewStale) {
		t.Fatalf("expected stale placement view error, got %v", err)
	}
}

func playerProjectionJSON(playerUUID string, found bool) map[string]any {
	query := baseQuery()
	payload := map[string]any{"schema_version": 1, "player_uuid": playerUUID, "found": found,
		"observed_at_ms": time.Now().UnixMilli(), "stale_ms": 15000}
	if !found {
		return payload
	}
	payload["record"] = map[string]any{
		"player_uuid": playerUUID, "version": 1, "source_node_id": "node-a", "owner_node_id": "node-a",
		"session_epoch": 1, "snapshot_checksum": query.Record.SnapshotChecksum, "snapshot_size": 10,
		"region_world": "minecraft:overworld", "region_x": 100, "region_z": 100,
	}
	payload["session"] = map[string]any{"present": true, "owner_node_id": "node-a", "session_epoch": 1, "state": "ACTIVE"}
	return payload
}

func TestHTTPPlayerDataReaderParsesProjectionWithoutSnapshotBytes(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") != "Bearer player-token" {
			http.Error(response, "forbidden", http.StatusForbidden)
			return
		}
		calls.Add(1)
		switch {
		case request.URL.Path == "/v1/players/"+testUUID:
			_ = json.NewEncoder(response).Encode(playerProjectionJSON(testUUID, true))
		case strings.HasSuffix(request.URL.Path, "/00000000-0000-0000-0000-000000000000"):
			_ = json.NewEncoder(response).Encode(playerProjectionJSON("00000000-0000-0000-0000-000000000000", false))
		default:
			http.NotFound(response, request)
		}
	}))
	defer server.Close()
	reader, err := NewHTTPPlayerDataReader(server.URL, "player-token", server.Client())
	if err != nil {
		t.Fatalf("NewHTTPPlayerDataReader: %v", err)
	}
	query, err := reader.QueryPlayerData(context.Background(), testUUID)
	if err != nil {
		t.Fatalf("QueryPlayerData: %v", err)
	}
	if !query.HasSession || query.Session.OwnerNodeID != "node-a" || query.Record.Version != 1 ||
		query.Record.RegionWorld != "minecraft:overworld" || query.Record.RegionX != 100 {
		t.Fatalf("unexpected query: %+v", query)
	}
	if _, err := reader.QueryPlayerData(context.Background(), "00000000-0000-0000-0000-000000000000"); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing player, got %v", err)
	}
	if calls.Load() < 2 {
		t.Fatalf("expected projection requests, got %d", calls.Load())
	}
	badReader, _ := NewHTTPPlayerDataReader(server.URL, "wrong-token", server.Client())
	if _, err := badReader.QueryPlayerData(context.Background(), testUUID); err == nil {
		t.Fatal("expected unauthorized player projection to fail")
	}
}

func TestHTTPPlayerDataReaderRejectsSchemaAndUUIDMismatch(t *testing.T) {
	mutate := map[string]func(map[string]any){
		"schema": func(payload map[string]any) { payload["schema_version"] = 2 },
		"uuid": func(payload map[string]any) {
			payload["player_uuid"] = "00000000-0000-0000-0000-000000000000"
		},
		"record-missing": func(payload map[string]any) { delete(payload, "record") },
	}
	for name, change := range mutate {
		t.Run(name, func(t *testing.T) {
			payload := playerProjectionJSON(testUUID, true)
			change(payload)
			server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				_ = json.NewEncoder(response).Encode(payload)
			}))
			defer server.Close()
			reader, _ := NewHTTPPlayerDataReader(server.URL, "token", server.Client())
			if _, err := reader.QueryPlayerData(context.Background(), testUUID); err == nil {
				t.Fatalf("expected %s mismatch to fail", name)
			}
		})
	}
}

func TestHTTPPlayerDataReaderRejectsStaleFutureAndMissingFreshness(t *testing.T) {
	cases := []struct {
		name      string
		mutate    func(map[string]any)
		wantStale bool
	}{
		{"stale", func(payload map[string]any) {
			payload["observed_at_ms"] = time.Now().Add(-20 * time.Second).UnixMilli()
		}, true},
		{"future", func(payload map[string]any) {
			payload["observed_at_ms"] = time.Now().Add(60 * time.Second).UnixMilli()
		}, false},
		{"missing-observed-at", func(payload map[string]any) { delete(payload, "observed_at_ms") }, false},
		{"missing-stale-ms", func(payload map[string]any) { delete(payload, "stale_ms") }, false},
		{"invalid-stale-range", func(payload map[string]any) { payload["stale_ms"] = 10 }, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			payload := playerProjectionJSON(testUUID, true)
			testCase.mutate(payload)
			server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
				_ = json.NewEncoder(response).Encode(payload)
			}))
			defer server.Close()
			reader, _ := NewHTTPPlayerDataReader(server.URL, "token", server.Client())
			_, err := reader.QueryPlayerData(context.Background(), testUUID)
			if err == nil {
				t.Fatalf("expected %s projection to fail closed", testCase.name)
			}
			if testCase.wantStale && !errors.Is(err, ErrPlayerProjectionStale) {
				t.Fatalf("expected ErrPlayerProjectionStale for stale projection, got %v", err)
			}
		})
	}
}

func TestHTTPPlayerDataReaderFreshNotFoundStillFailsClosedAsNotFound(t *testing.T) {
	payload := playerProjectionJSON(testUUID, false)
	server := httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		_ = json.NewEncoder(response).Encode(payload)
	}))
	defer server.Close()
	reader, _ := NewHTTPPlayerDataReader(server.URL, "token", server.Client())
	if _, err := reader.QueryPlayerData(context.Background(), testUUID); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for fresh found=false projection, got %v", err)
	}
}
