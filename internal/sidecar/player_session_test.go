package sidecar_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const fencingPlayer = "123e4567-e89b-42d3-a456-426614174000"

type playerSessionHarness struct {
	clientA playerv1.PlayerSessionServiceClient
	clientB playerv1.PlayerSessionServiceClient
	allowB  *atomic.Bool
	region  region.ID
}

func playerDataChecksum(snapshot []byte) string {
	sum := sha256.Sum256(snapshot)
	return hex.EncodeToString(sum[:])
}

func newPlayerFencingNode(t *testing.T, ctx context.Context, identity string) transport.Transport {
	t.Helper()
	node, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: identity, ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func newPlayerSessionHarness(t *testing.T, ctx context.Context, withAuthorizer bool) *playerSessionHarness {
	t.Helper()
	directory := t.TempDir()
	coordinator := newPlayerFencingNode(t, ctx, filepath.Join(directory, "coordinator.key"))
	nodeA := newPlayerFencingNode(t, ctx, filepath.Join(directory, "a.key"))
	nodeB := newPlayerFencingNode(t, ctx, filepath.Join(directory, "b.key"))
	members, err := authority.NewMembership(map[string]string{"node-a": nodeA.NodeID(), "node-b": nodeB.NodeID()})
	if err != nil {
		t.Fatal(err)
	}
	store, err := session.Open(filepath.Join(directory, "sessions"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	allowB := &atomic.Bool{}
	allowB.Store(true)
	playerRegion := region.ID{World: "minecraft:overworld", X: 100, Z: 100}
	authorizer := sidecar.TakeoverAuthorizerFunc(func(_ context.Context, nodeID, _ string, regionID region.ID) error {
		if nodeID == "node-b" && allowB.Load() && regionID == playerRegion {
			return nil
		}
		return errors.New("placement or lease does not authorize this takeover")
	})
	var service *sidecar.PlayerSessionAuthority
	if withAuthorizer {
		service, err = sidecar.NewPlayerSessionAuthorityWithAuthorizer(store, members, authorizer)
	} else {
		service, err = sidecar.NewPlayerSessionAuthority(store, members)
	}
	if err != nil {
		t.Fatal(err)
	}
	listener, err := authority.NewListener(coordinator, members)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(grpc.MaxRecvMsgSize(session.MaxSnapshotBytes+64<<10), grpc.MaxSendMsgSize(session.MaxSnapshotBytes+64<<10))
	playerv1.RegisterPlayerSessionServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connectionA, err := authority.Dial(nodeA, coordinator.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connectionA.Close() })
	connectionB, err := authority.Dial(nodeB, coordinator.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connectionB.Close() })
	return &playerSessionHarness{
		clientA: playerv1.NewPlayerSessionServiceClient(connectionA),
		clientB: playerv1.NewPlayerSessionServiceClient(connectionB),
		allowB:  allowB,
		region:  playerRegion,
	}
}

func requirePlayerDataFenceDetail(t *testing.T, err error, wantCode codes.Code, wantReason string) *playerv1.PlayerDataFence {
	t.Helper()
	if err == nil {
		t.Fatalf("expected %s error, got nil", wantCode)
	}
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("error is not a gRPC status: %v", err)
	}
	if st.Code() != wantCode {
		t.Fatalf("code = %s, want %s: %v", st.Code(), wantCode, err)
	}
	for _, detail := range st.Details() {
		fence, ok := detail.(*playerv1.PlayerDataFence)
		if !ok {
			continue
		}
		if fence.GetReason() != wantReason {
			t.Fatalf("fence reason = %q, want %q: %v", fence.GetReason(), wantReason, err)
		}
		return fence
	}
	t.Fatalf("missing PlayerDataFence detail: %v", st)
	return nil
}

func playerDataPut(nodeID string, epoch, expected uint64, snapshot []byte, playerRegion region.ID) *playerv1.PlayerDataPutRequest {
	return &playerv1.PlayerDataPutRequest{
		NodeId: nodeID, PlayerUuid: fencingPlayer, Snapshot: snapshot, SnapshotChecksum: playerDataChecksum(snapshot),
		SessionEpoch: epoch, ExpectedVersion: expected,
		RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z),
	}
}

func TestPlayerDataFencingOverAuthenticatedAuthority(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p player-session integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	harness := newPlayerSessionHarness(t, ctx, true)
	first := []byte("player-data-v1")
	second := []byte("player-data-v2")
	firstChecksum := playerDataChecksum(first)
	acquired, err := harness.clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: fencingPlayer})
	if err != nil || acquired.GetSession().GetSessionEpoch() != 1 || acquired.GetSession().GetOwnerNodeId() != "node-a" ||
		acquired.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("Acquire = %+v, %v", acquired, err)
	}
	if _, err := harness.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 1}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetPlayerData before publish error = %v, want NotFound", err)
	}
	_, err = harness.clientB.PutPlayerData(ctx, playerDataPut("node-b", 1, 0, first, harness.region))
	fence := requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
	if fence.GetOwnerNodeId() != "node-a" || fence.GetSessionEpoch() != 1 {
		t.Fatalf("unexpected non-owner fence: %+v", fence)
	}
	_, err = harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 2, 0, first, harness.region))
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "session_epoch_mismatch")
	if fence.GetOwnerNodeId() != "node-a" || fence.GetSessionEpoch() != 1 {
		t.Fatalf("unexpected epoch fence: %+v", fence)
	}
	put, err := harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, first, harness.region))
	if err != nil {
		t.Fatalf("PutPlayerData: %v", err)
	}
	record := put.GetRecord()
	if record.GetVersion() != 1 || record.GetOwnerNodeId() != "node-a" || record.GetSessionEpoch() != 1 ||
		record.GetSourceNodeId() != "node-a" || record.GetPreviousVersion() != 0 || record.GetPreviousChecksum() != "" ||
		record.GetRegionWorld() != harness.region.World || record.GetRegionX() != int32(harness.region.X) || record.GetRegionZ() != int32(harness.region.Z) {
		t.Fatalf("unexpected first record: %+v", record)
	}
	_, err = harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, second, harness.region))
	fence = requirePlayerDataFenceDetail(t, err, codes.Aborted, "version_conflict")
	if fence.GetCurrentVersion() != 1 || fence.GetOwnerNodeId() != "node-a" || fence.GetSessionEpoch() != 1 || fence.GetExpectedVersion() != 0 {
		t.Fatalf("unexpected version conflict detail: %+v", fence)
	}
	got, err := harness.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 1})
	if err != nil || got.GetRecord().GetVersion() != 1 || !bytes.Equal(got.GetSnapshot(), first) {
		t.Fatalf("GetPlayerData = %+v, %v", got, err)
	}
	_, err = harness.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 2})
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "session_epoch_mismatch")
	if fence.GetCurrentVersion() != 1 {
		t.Fatalf("unexpected read epoch fence: %+v", fence)
	}
	_, err = harness.clientB.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-b", PlayerUuid: fencingPlayer, SessionEpoch: 1})
	requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
	query, err := harness.clientB.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-b", PlayerUuid: fencingPlayer})
	if err != nil || query.GetVersion() != 1 || query.GetOwnerNodeId() != "node-a" || query.GetRegionWorld() != harness.region.World {
		t.Fatalf("QueryPlayerData = %+v, %v", query, err)
	}
	_, err = harness.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-a", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthorized takeover error = %v, want PermissionDenied", err)
	}
	otherRegion := region.ID{World: harness.region.World, X: 104, Z: 100}
	_, err = harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: otherRegion.World, RegionX: int32(otherRegion.X), RegionZ: int32(otherRegion.Z),
	})
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "region_mismatch")
	if fence.GetOwnerNodeId() != "node-a" || fence.GetCurrentVersion() != 1 {
		t.Fatalf("unexpected region mismatch fence: %+v", fence)
	}
	_, err = harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("takeover without Region error = %v, want InvalidArgument", err)
	}
	taken, err := harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if err != nil || taken.GetSession().GetSessionEpoch() != 2 || taken.GetSession().GetOwnerNodeId() != "node-b" ||
		taken.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("Takeover = %+v, %v", taken, err)
	}
	_, err = harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 1, second, harness.region))
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
	if fence.GetOwnerNodeId() != "node-b" || fence.GetSessionEpoch() != 2 || fence.GetCurrentVersion() != 1 {
		t.Fatalf("unexpected old-writer fence: %+v", fence)
	}
	_, err = harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 2, 1, second, harness.region))
	requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
	_, err = harness.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 1})
	requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
	put2, err := harness.clientB.PutPlayerData(ctx, playerDataPut("node-b", 2, 1, second, harness.region))
	if err != nil {
		t.Fatalf("new owner PutPlayerData: %v", err)
	}
	record2 := put2.GetRecord()
	if record2.GetVersion() != 2 || record2.GetPreviousVersion() != 1 || record2.GetPreviousChecksum() != firstChecksum ||
		record2.GetOwnerNodeId() != "node-b" || record2.GetSessionEpoch() != 2 || record2.GetSourceNodeId() != "node-b" {
		t.Fatalf("unexpected second record: %+v", record2)
	}
	previous, err := harness.clientB.GetPreviousPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-b", PlayerUuid: fencingPlayer, SessionEpoch: 2})
	if err != nil || previous.GetRecord().GetVersion() != 1 || !bytes.Equal(previous.GetSnapshot(), first) {
		t.Fatalf("GetPreviousPlayerData = %+v, %v", previous, err)
	}
	_, err = harness.clientA.GetPreviousPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 2})
	requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
	const writers = 5
	results := make(chan error, writers)
	var wait sync.WaitGroup
	for index := range writers {
		snapshot := []byte("concurrent-" + strconv.Itoa(index))
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := harness.clientB.PutPlayerData(ctx, playerDataPut("node-b", 2, 2, snapshot, harness.region))
			results <- err
		}()
	}
	wait.Wait()
	close(results)
	successes, conflicts := 0, 0
	for err := range results {
		if err == nil {
			successes++
			continue
		}
		fence := requirePlayerDataFenceDetail(t, err, codes.Aborted, "version_conflict")
		if fence.GetCurrentVersion() != 3 || fence.GetOwnerNodeId() != "node-b" || fence.GetSessionEpoch() != 2 {
			t.Fatalf("unexpected concurrent conflict: %+v", fence)
		}
		conflicts++
	}
	if successes != 1 || conflicts != writers-1 {
		t.Fatalf("concurrent results: successes=%d conflicts=%d, want 1/%d", successes, conflicts, writers-1)
	}
	idempotent, err := harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 2,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if err != nil || idempotent.GetSession().GetSessionEpoch() != 2 || idempotent.GetSession().GetOwnerNodeId() != "node-b" {
		t.Fatalf("idempotent Takeover = %+v, %v", idempotent, err)
	}
	_, err = harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale-epoch takeover error = %v, want FailedPrecondition", err)
	}
	proxy, err := sidecar.NewPlayerSessionProxy("node-a", harness.clientA)
	if err != nil {
		t.Fatal(err)
	}
	proxied, err := proxy.QueryPlayerData(context.Background(), &playerv1.PlayerDataQueryRequest{NodeId: "node-a", PlayerUuid: fencingPlayer})
	if err != nil || proxied.GetVersion() != 3 {
		t.Fatalf("proxied QueryPlayerData = %+v, %v", proxied, err)
	}
	if _, err := proxy.PutPlayerData(context.Background(), &playerv1.PlayerDataPutRequest{NodeId: "node-b"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("proxy mismatch error = %v, want PermissionDenied", err)
	}
}

func TestTakeoverWithoutAuthorizerFailsClosed(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p player-session integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	harness := newPlayerSessionHarness(t, ctx, false)
	if _, err := harness.clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: fencingPlayer}); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if _, err := harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, []byte("no-authorizer"), harness.region)); err != nil {
		t.Fatalf("PutPlayerData: %v", err)
	}
	_, err := harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("takeover without authorizer error = %v, want FailedPrecondition", err)
	}
	unchanged, err := harness.clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-a", PlayerUuid: fencingPlayer})
	if err != nil || unchanged.GetSession().GetOwnerNodeId() != "node-a" || unchanged.GetSession().GetSessionEpoch() != 1 {
		t.Fatalf("session changed after rejected takeover: %+v, %v", unchanged, err)
	}
}
