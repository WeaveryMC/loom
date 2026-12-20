package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

func TestRunRegionAuthorityRequiresMetadataForPlayerSessions(t *testing.T) {
	if err := validatePlayerSessionMetadata("", ""); err != nil {
		t.Fatalf("player sessions disabled without metadata error = %v", err)
	}
	if err := validatePlayerSessionMetadata("", "metadata.json"); err != nil {
		t.Fatalf("metadata without player sessions error = %v", err)
	}
	if err := validatePlayerSessionMetadata("sessions", "metadata.json"); err != nil {
		t.Fatalf("player sessions with metadata error = %v", err)
	}
	if err := validatePlayerSessionMetadata("sessions", ""); err == nil {
		t.Fatal("player sessions without coordinator metadata were accepted")
	}
	err := runRegionAuthority([]string{"--store", t.TempDir(), "--player-session-store", t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "--coordinator-metadata") {
		t.Fatalf("runRegionAuthority without metadata error = %v, want coordinator-metadata requirement", err)
	}
}

func TestRunRegionAuthorityRejectsNegativeRelayWait(t *testing.T) {
	err := runRegionAuthority([]string{"--store", t.TempDir(), "--wait-for-relay", "-1s"})
	if err == nil || !strings.Contains(err.Error(), "--wait-for-relay") {
		t.Fatalf("runRegionAuthority with a negative relay wait error = %v, want flag validation error", err)
	}
}

type coordinatorTestNodes struct {
	coordinator transport.Transport
	nodeA       transport.Transport
	nodeB       transport.Transport
}

func newCoordinatorTestNodes(t *testing.T, ctx context.Context, directory string) coordinatorTestNodes {
	t.Helper()
	newNode := func(name string) transport.Transport {
		node, err := transport.NewLibp2p(ctx, transport.Config{
			IdentityPath: filepath.Join(directory, name+".key"), ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = node.Close() })
		return node
	}
	return coordinatorTestNodes{
		coordinator: newNode("coordinator"),
		nodeA:       newNode("a"),
		nodeB:       newNode("b"),
	}
}

func writeCoordinatorPlacement(t *testing.T, ctx context.Context, path string, placement coordinator.Placement) {
	t.Helper()
	store, err := coordinator.NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	node, err := coordinator.Initialize("coordinator", store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.UpdatePlacement(ctx, placement); err != nil {
		t.Fatalf("UpdatePlacement %+v: %v", placement, err)
	}
}

func TestRegionSessionAuthorizerEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p player-session integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	directory := t.TempDir()
	playerRegion := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	metadataPath := filepath.Join(directory, "coordinator-metadata.json")
	writeCoordinatorPlacement(t, ctx, metadataPath, coordinator.Placement{
		World: playerRegion.World, X: playerRegion.X, Z: playerRegion.Z, OwnerNodeID: "node-a",
		Generation: 1, State: coordinator.PlacementActive,
	})
	nodes := newCoordinatorTestNodes(t, ctx, directory)
	members, err := authority.NewMembership(map[string]string{"node-a": nodes.nodeA.NodeID(), "node-b": nodes.nodeB.NodeID()})
	if err != nil {
		t.Fatal(err)
	}
	authorityStore, err := authority.NewStore(filepath.Join(directory, "authority"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authorityStore.Close() })
	service, err := authority.NewService(authorityStore)
	if err != nil {
		t.Fatal(err)
	}
	source := metadataPlacementSource{path: metadataPath}
	if _, err := source.Placements(ctx); err != nil {
		t.Fatalf("load metadata placements: %v", err)
	}
	service.SetPlacementSource(source)
	if _, err := service.Acquire(ctx, "node-a", playerRegion, time.Minute); err != nil {
		t.Fatalf("acquire node-a Region lease: %v", err)
	}
	sessionStore, err := session.Open(filepath.Join(directory, "sessions"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sessionStore.Close() })
	playerService, err := sidecar.NewPlayerSessionAuthorityWithAuthorizer(sessionStore, members, regionSessionAuthorizer{service})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := authority.NewListener(nodes.coordinator, members)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	server := grpc.NewServer(grpc.MaxRecvMsgSize(session.MaxSnapshotBytes+64<<10), grpc.MaxSendMsgSize(session.MaxSnapshotBytes+64<<10))
	playerv1.RegisterPlayerSessionServiceServer(server, playerService)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connA, err := authority.Dial(nodes.nodeA, nodes.coordinator.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connA.Close() })
	connB, err := authority.Dial(nodes.nodeB, nodes.coordinator.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connB.Close() })
	clientA := playerv1.NewPlayerSessionServiceClient(connA)
	clientB := playerv1.NewPlayerSessionServiceClient(connB)
	player := "123e4567-e89b-42d3-a456-426614174000"
	if _, err := clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: player}); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	snapshot := []byte("coordinator-e2e-v1")
	put := func(client playerv1.PlayerSessionServiceClient, nodeID string, epoch, expected uint64, payload []byte, regionID region.ID) (*playerv1.PlayerDataPutResponse, error) {
		return client.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{
			NodeId: nodeID, PlayerUuid: player, Snapshot: payload, SnapshotChecksum: playerDataChecksum(payload),
			SessionEpoch: epoch, ExpectedVersion: expected,
			RegionWorld: regionID.World, RegionX: int32(regionID.X), RegionZ: int32(regionID.Z),
		})
	}
	if _, err := put(clientA, "node-a", 1, 0, snapshot, playerRegion); err != nil {
		t.Fatalf("PutPlayerData by placed lease owner: %v", err)
	}
	otherRegion := region.ID{World: playerRegion.World, X: 104, Z: 100}
	if _, err := put(clientA, "node-a", 1, 1, snapshot, otherRegion); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("PutPlayerData for an unplaced Region error = %v, want PermissionDenied", err)
	}
	if _, err := put(clientB, "node-b", 1, 1, snapshot, playerRegion); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("PutPlayerData by non-lease owner error = %v, want PermissionDenied", err)
	}
	takeover := func(client playerv1.PlayerSessionServiceClient, nodeID string, expected uint64) (*playerv1.PlayerSessionResponse, error) {
		return client.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
			NodeId: nodeID, PlayerUuid: player, ExpectedSessionEpoch: expected,
			RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z),
		})
	}
	if _, err := takeover(clientB, "node-b", 1); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("Takeover without placement or lease error = %v, want PermissionDenied", err)
	}
	writeCoordinatorPlacement(t, ctx, metadataPath, coordinator.Placement{
		World: playerRegion.World, X: playerRegion.X, Z: playerRegion.Z, OwnerNodeID: "node-b",
		Generation: 2, State: coordinator.PlacementActive,
	})
	if _, err := service.ForceHandoff(ctx, "node-b", playerRegion, time.Minute); err != nil {
		t.Fatalf("ForceHandoff to node-b: %v", err)
	}
	taken, err := takeover(clientB, "node-b", 1)
	if err != nil || taken.GetSession().GetOwnerNodeId() != "node-b" || taken.GetSession().GetSessionEpoch() != 2 ||
		taken.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("Takeover by new Region leader = %+v, %v", taken, err)
	}
	query, err := clientA.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-a", PlayerUuid: player})
	if err != nil || query.GetCurrentOwnerNodeId() != "node-b" || query.GetCurrentSessionEpoch() != 2 ||
		query.GetSessionState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE ||
		query.GetRecord().GetOwnerNodeId() != "node-a" || query.GetRecord().GetVersion() != 1 {
		t.Fatalf("QueryPlayerData after takeover = %+v, %v", query, err)
	}
	second := []byte("coordinator-e2e-v2")
	put2, err := put(clientB, "node-b", 2, 1, second, playerRegion)
	if err != nil || put2.GetRecord().GetVersion() != 2 || put2.GetRecord().GetOwnerNodeId() != "node-b" || put2.GetRecord().GetSessionEpoch() != 2 {
		t.Fatalf("PutPlayerData by new owner = %+v, %v", put2, err)
	}
	if _, _, err := sessionStore.GetPlayerData(ctx, "node-b", player, 2); err != nil {
		t.Fatalf("stored record after coordinator e2e = %v", err)
	}
}

func TestRegionSessionAuthorizerHoldsLeaseAcrossForceHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	playerRegion := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	metadataPath := filepath.Join(directory, "metadata.json")
	writeCoordinatorPlacement(t, ctx, metadataPath, coordinator.Placement{
		World: playerRegion.World, X: playerRegion.X, Z: playerRegion.Z, OwnerNodeID: "node-a",
		Generation: 1, State: coordinator.PlacementActive,
	})
	authorityStore, err := authority.NewStore(filepath.Join(directory, "authority"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authorityStore.Close() })
	service, err := authority.NewService(authorityStore)
	if err != nil {
		t.Fatal(err)
	}
	source := metadataPlacementSource{path: metadataPath}
	if _, err := source.Placements(ctx); err != nil {
		t.Fatal(err)
	}
	service.SetPlacementSource(source)
	if _, err := service.Acquire(ctx, "node-a", playerRegion, time.Minute); err != nil {
		t.Fatal(err)
	}
	store, err := session.Open(filepath.Join(directory, "sessions"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	player := "123e4567-e89b-42d3-a456-426614174000"
	if _, err := store.Acquire(ctx, "node-a", player); err != nil {
		t.Fatal(err)
	}
	first := []byte("before-handoff")
	if _, err := store.PutPlayerData(ctx, "node-a", player, 1, 0, first, playerDataChecksum(first), playerRegion); err != nil {
		t.Fatal(err)
	}
	authorizer := regionSessionAuthorizer{service}
	entered := make(chan struct{})
	release := make(chan struct{})
	authorizationDone := make(chan error, 1)
	second := []byte("during-leader-lease")
	go func() {
		authorizationDone <- authorizer.WithPlayerRegionLease(ctx, "node-a", player, playerRegion, func(lease authority.Lease) error {
			if lease.Owner != "node-a" || lease.State != region.Leader || lease.Epoch == 0 || lease.ExpiresAt.IsZero() {
				return errors.New("authorizer discarded or returned an invalid lease")
			}
			close(entered)
			<-release
			_, err := store.PutPlayerData(ctx, "node-a", player, 1, 1, second, playerDataChecksum(second), playerRegion)
			return err
		})
	}()
	<-entered
	writeCoordinatorPlacement(t, ctx, metadataPath, coordinator.Placement{
		World: playerRegion.World, X: playerRegion.X, Z: playerRegion.Z, OwnerNodeID: "node-b",
		Generation: 2, State: coordinator.PlacementActive,
	})
	handoffDone := make(chan error, 1)
	go func() {
		_, err := service.ForceHandoff(ctx, "node-b", playerRegion, time.Minute)
		handoffDone <- err
	}()
	select {
	case err := <-handoffDone:
		t.Fatalf("ForceHandoff interleaved with the held authorization boundary: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-authorizationDone; err != nil {
		t.Fatalf("authorized write: %v", err)
	}
	select {
	case err := <-handoffDone:
		if err != nil {
			t.Fatalf("ForceHandoff after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ForceHandoff did not complete after authorization released")
	}
	lease, err := service.LeaderLease(ctx, "node-b", playerRegion)
	if err != nil || lease.Owner != "node-b" || lease.Epoch != 2 {
		t.Fatalf("LeaderLease after ForceHandoff = %+v, %v", lease, err)
	}
	_, snapshot, err := store.GetPlayerData(ctx, "node-a", player, 1)
	if err != nil || string(snapshot) != string(second) {
		t.Fatalf("store write inside authorization boundary = %q, %v", snapshot, err)
	}
	called := false
	err = authorizer.WithPlayerRegionLease(ctx, "node-a", player, playerRegion, func(authority.Lease) error {
		called = true
		return nil
	})
	if err == nil || called {
		t.Fatalf("old Region owner authorized after ForceHandoff: err=%v called=%v", err, called)
	}
}

func TestRegionSessionAuthorizerRejectsExpiredLease(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	playerRegion := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	metadataPath := filepath.Join(directory, "metadata.json")
	writeCoordinatorPlacement(t, ctx, metadataPath, coordinator.Placement{
		World: playerRegion.World, X: playerRegion.X, Z: playerRegion.Z, OwnerNodeID: "node-a",
		Generation: 1, State: coordinator.PlacementActive,
	})
	authorityStore, err := authority.NewStore(filepath.Join(directory, "authority"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = authorityStore.Close() })
	service, err := authority.NewService(authorityStore)
	if err != nil {
		t.Fatal(err)
	}
	source := metadataPlacementSource{path: metadataPath}
	if _, err := source.Placements(ctx); err != nil {
		t.Fatal(err)
	}
	service.SetPlacementSource(source)
	lease, err := service.Acquire(ctx, "node-a", playerRegion, time.Second)
	if err != nil {
		t.Fatalf("acquire short lease: %v", err)
	}
	time.Sleep(time.Until(lease.ExpiresAt) + 50*time.Millisecond)
	authorizer := regionSessionAuthorizer{service}
	called := false
	err = authorizer.WithPlayerRegionLease(ctx, "node-a", "123e4567-e89b-42d3-a456-426614174000", playerRegion, func(authority.Lease) error {
		called = true
		return nil
	})
	if !errors.Is(err, region.ErrLeaseExpired) || called {
		t.Fatalf("expired lease authorization error = %v, called=%v; want ErrLeaseExpired", err, called)
	}
}

func playerDataChecksum(snapshot []byte) string {
	// Keep the checksum helper local so this package's tests do not depend on
	// internal/sidecar test files.
	digest := sha256.Sum256(snapshot)
	return hex.EncodeToString(digest[:])
}
