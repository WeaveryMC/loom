package ingress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
)

type realSessionReader struct{ store *session.Store }

func (reader realSessionReader) QueryPlayerData(ctx context.Context, playerUUID string) (session.PlayerDataQuery, error) {
	return reader.store.QueryPlayerData(ctx, "loom-ingress", playerUUID)
}

func TestRouteWithRealPlayerSessionStore(t *testing.T) {
	store, err := session.Open(t.TempDir())
	if err != nil {
		t.Fatalf("session.Open: %v", err)
	}
	defer store.Close()
	ctx := context.Background()
	if _, err := store.Acquire(ctx, "node-a", testUUID); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	snapshot := []byte("a1-player-snapshot")
	digest := sha256.Sum256(snapshot)
	record, err := store.PutPlayerData(ctx, "node-a", testUUID, 1, 0, snapshot, hex.EncodeToString(digest[:]), testRegion)
	if err != nil {
		t.Fatalf("PutPlayerData: %v", err)
	}
	if record.Version != 1 || record.RegionWorld != testRegion.World {
		t.Fatalf("unexpected record: %+v", record)
	}
	now := time.Unix(1700000000, 0)
	readiness := NewMemoryReadiness()
	readiness.Report("node-b", baseReport(), now)
	engine := NewEngine(basePlacements(), realSessionReader{store: store}, readiness)
	engine.Now = func() time.Time { return now }
	response, err := engine.Route(ctx, testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if !response.Ready || response.TargetNodeID != "node-b" || response.SessionAction != SessionActionTakeover {
		t.Fatalf("expected ready takeover, got %+v", response)
	}
	if response.DataVersion != 1 || response.DataSourceNodeID != "node-a" || response.Session.OwnerNodeID != "node-a" || response.Session.SessionEpoch != 1 {
		t.Fatalf("unexpected projection: %+v", response)
	}
	if !response.Session.Present || response.Session.State != string(session.Active) {
		t.Fatalf("unexpected session projection: %+v", response.Session)
	}
}

func TestRouteMissingPlayerInRealStore(t *testing.T) {
	store, err := session.Open(t.TempDir())
	if err != nil {
		t.Fatalf("session.Open: %v", err)
	}
	defer store.Close()
	engine := NewEngine(basePlacements(), realSessionReader{store: store}, NewMemoryReadiness())
	response, err := engine.Route(context.Background(), testUUID, "node-a")
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	if response.Ready || !containsReason(response.Reasons, "player_data_missing") {
		t.Fatalf("expected missing data, got %+v", response)
	}
}
