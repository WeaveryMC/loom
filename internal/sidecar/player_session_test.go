package sidecar_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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
	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const fencingPlayer = "123e4567-e89b-42d3-a456-426614174000"

var playerRegion = region.ID{World: "minecraft:overworld", X: 100, Z: 100}

type playerSessionHarness struct {
	directory string
	store     *session.Store
	clientA   playerv1.PlayerSessionServiceClient
	clientB   playerv1.PlayerSessionServiceClient
	allowA    atomic.Bool
	allowB    atomic.Bool
	leaseTTL  atomic.Int64
	region    region.ID
}

func (harness *playerSessionHarness) WithPlayerRegionLease(_ context.Context, nodeID, _ string, regionID region.ID, use func(authority.Lease) error) error {
	if regionID != harness.region {
		return errors.New("placement or lease does not authorize this Region")
	}
	var allowed *atomic.Bool
	switch nodeID {
	case "node-a":
		allowed = &harness.allowA
	case "node-b":
		allowed = &harness.allowB
	default:
		return errors.New("unknown worker")
	}
	if !allowed.Load() {
		return errors.New("placement or lease does not authorize this operation")
	}
	ttl := time.Duration(harness.leaseTTL.Load())
	if ttl == 0 {
		ttl = time.Minute
	}
	return use(authority.Lease{Epoch: 1, Owner: nodeID, State: region.Leader, ExpiresAt: time.Now().UTC().Add(ttl)})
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
	return newPlayerSessionHarnessPrepared(t, ctx, withAuthorizer, nil)
}

func newPlayerSessionHarnessPrepared(t *testing.T, ctx context.Context, withAuthorizer bool, prepare func(directory string)) *playerSessionHarness {
	t.Helper()
	directory := t.TempDir()
	if prepare != nil {
		prepare(directory)
	}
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
	harness := &playerSessionHarness{directory: directory, store: store, region: playerRegion}
	harness.allowA.Store(true)
	harness.allowB.Store(true)
	harness.leaseTTL.Store(int64(time.Minute))
	var service *sidecar.PlayerSessionAuthority
	if withAuthorizer {
		service, err = sidecar.NewPlayerSessionAuthorityWithAuthorizer(store, members, harness)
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
	harness.clientA = playerv1.NewPlayerSessionServiceClient(connectionA)
	harness.clientB = playerv1.NewPlayerSessionServiceClient(connectionB)
	return harness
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
	_, err := harness.clientB.PutPlayerData(ctx, playerDataPut("node-b", 1, 0, first, harness.region))
	fence := requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "session_missing")
	if fence.GetCurrentVersion() != 0 || fence.GetOwnerNodeId() != "" || fence.GetSessionEpoch() != 0 {
		t.Fatalf("unexpected session-missing publish fence: %+v", fence)
	}
	_, err = harness.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 1})
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "session_missing")
	if fence.GetCurrentVersion() != 0 || fence.GetOwnerNodeId() != "" || fence.GetSessionEpoch() != 0 ||
		fence.GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_UNSPECIFIED {
		t.Fatalf("unexpected session-missing read fence: %+v", fence)
	}
	if _, err := harness.clientA.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-a", PlayerUuid: fencingPlayer}); status.Code(err) != codes.NotFound {
		t.Fatalf("QueryPlayerData before publish error = %v, want NotFound", err)
	}
	acquired, err := harness.clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: fencingPlayer})
	if err != nil || acquired.GetSession().GetSessionEpoch() != 1 || acquired.GetSession().GetOwnerNodeId() != "node-a" ||
		acquired.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("Acquire = %+v, %v", acquired, err)
	}
	if _, err := harness.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 1}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetPlayerData before publish error = %v, want NotFound", err)
	}
	if _, err := harness.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{
		NodeId: "node-a", PlayerUuid: fencingPlayer, Snapshot: first, SnapshotChecksum: firstChecksum, SessionEpoch: 1,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("publish without Region error = %v, want InvalidArgument", err)
	}
	otherRegion := region.ID{World: harness.region.World, X: 104, Z: 100}
	if _, err := harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, first, otherRegion)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("publish with an unauthorized Region error = %v, want PermissionDenied", err)
	}
	harness.leaseTTL.Store(int64(-time.Second))
	if _, err := harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, first, harness.region)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("publish with an expired Region lease error = %v, want PermissionDenied", err)
	}
	harness.leaseTTL.Store(int64(time.Minute))
	_, err = harness.clientB.PutPlayerData(ctx, playerDataPut("node-b", 1, 0, first, harness.region))
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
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
	if err != nil || query.GetRecord().GetVersion() != 1 || query.GetRecord().GetOwnerNodeId() != "node-a" ||
		query.GetRecord().GetSessionEpoch() != 1 || query.GetRecord().GetRegionWorld() != harness.region.World ||
		query.GetCurrentOwnerNodeId() != "node-a" || query.GetCurrentSessionEpoch() != 1 ||
		query.GetSessionState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("QueryPlayerData = %+v, %v", query, err)
	}
	harness.allowA.Store(false)
	_, err = harness.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-a", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	harness.allowA.Store(true)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthorized takeover error = %v, want PermissionDenied", err)
	}
	_, err = harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: otherRegion.World, RegionX: int32(otherRegion.X), RegionZ: int32(otherRegion.Z),
	})
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "region_mismatch")
	if fence.GetOwnerNodeId() != "node-a" || fence.GetSessionEpoch() != 1 || fence.GetCurrentVersion() != 1 ||
		fence.GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("unexpected region mismatch fence: %+v", fence)
	}
	_, err = harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("takeover without Region error = %v, want InvalidArgument", err)
	}
	harness.leaseTTL.Store(int64(-time.Second))
	_, err = harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	harness.leaseTTL.Store(int64(time.Minute))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("takeover with an expired Region lease error = %v, want PermissionDenied", err)
	}
	taken, err := harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if err != nil || taken.GetSession().GetSessionEpoch() != 2 || taken.GetSession().GetOwnerNodeId() != "node-b" ||
		taken.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("Takeover = %+v, %v", taken, err)
	}
	takenQuery, err := harness.clientA.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-a", PlayerUuid: fencingPlayer})
	if err != nil || takenQuery.GetRecord().GetOwnerNodeId() != "node-a" || takenQuery.GetRecord().GetSessionEpoch() != 1 ||
		takenQuery.GetCurrentOwnerNodeId() != "node-b" || takenQuery.GetCurrentSessionEpoch() != 2 ||
		takenQuery.GetSessionState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("QueryPlayerData after takeover = %+v, %v", takenQuery, err)
	}
	_, err = harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 2,
		RegionWorld: otherRegion.World, RegionX: int32(otherRegion.X), RegionZ: int32(otherRegion.Z),
	})
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "region_mismatch")
	if fence.GetOwnerNodeId() != "node-b" || fence.GetSessionEpoch() != 2 || fence.GetCurrentVersion() != 1 ||
		fence.GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("unexpected post-takeover region mismatch fence: %+v", fence)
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
	if err != nil || proxied.GetRecord().GetVersion() != 3 || proxied.GetCurrentOwnerNodeId() != "node-b" || proxied.GetCurrentSessionEpoch() != 2 {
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
	if _, err := harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, []byte("no-authorizer"), harness.region)); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("publish without authorizer error = %v, want FailedPrecondition", err)
	}
	if _, err := harness.store.PutPlayerData(ctx, "node-a", fencingPlayer, 1, 0, []byte("seeded"), playerDataChecksum([]byte("seeded")), harness.region); err != nil {
		t.Fatalf("seed player data: %v", err)
	}
	_, err := harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
		RegionWorld: harness.region.World, RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("takeover without authorizer error = %v, want FailedPrecondition", err)
	}
	_, err = harness.clientB.Claim(ctx, &playerv1.PlayerSessionClaimRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, RegionWorld: harness.region.World,
		RegionX: int32(harness.region.X), RegionZ: int32(harness.region.Z),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("claim without authorizer error = %v, want FailedPrecondition", err)
	}
	unchanged, err := harness.clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-a", PlayerUuid: fencingPlayer})
	if err != nil || unchanged.GetSession().GetOwnerNodeId() != "node-a" || unchanged.GetSession().GetSessionEpoch() != 1 {
		t.Fatalf("session changed after rejected takeover: %+v, %v", unchanged, err)
	}
}

func seedPlayerDataWithoutSession(t *testing.T, directory string, snapshot []byte) {
	t.Helper()
	path := filepath.Join(directory, "sessions")
	store, err := session.Open(path)
	if err != nil {
		t.Fatalf("open seed store: %v", err)
	}
	ctx := context.Background()
	if _, err := store.Acquire(ctx, "node-a", fencingPlayer); err != nil {
		t.Fatalf("seed acquire: %v", err)
	}
	if _, err := store.PutPlayerData(ctx, "node-a", fencingPlayer, 1, 0, snapshot, playerDataChecksum(snapshot), playerRegion); err != nil {
		t.Fatalf("seed put: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close seed store: %v", err)
	}
	database, err := bolt.Open(filepath.Join(path, "sessions.db"), 0o600, nil)
	if err != nil {
		t.Fatalf("open seed db: %v", err)
	}
	if err := database.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("records")).Delete([]byte(fencingPlayer))
	}); err != nil {
		_ = database.Close()
		t.Fatalf("delete seeded session: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close seed db: %v", err)
	}
}

func TestClaimRecoversPlayerDataWithoutSessionOverAuthority(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p player-session integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	legacySnapshot := []byte("data-without-session")
	harness := newPlayerSessionHarnessPrepared(t, ctx, true, func(directory string) {
		seedPlayerDataWithoutSession(t, directory, legacySnapshot)
	})
	if _, err := harness.clientB.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-b", PlayerUuid: fencingPlayer}); status.Code(err) != codes.NotFound {
		t.Fatalf("Query without session error = %v, want NotFound", err)
	}
	query, err := harness.clientB.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-b", PlayerUuid: fencingPlayer})
	if err != nil || query.GetRecord().GetVersion() != 1 || query.GetRecord().GetOwnerNodeId() != "node-a" ||
		query.GetCurrentOwnerNodeId() != "" || query.GetCurrentSessionEpoch() != 0 ||
		query.GetSessionState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_UNSPECIFIED {
		t.Fatalf("QueryPlayerData without session = %+v, %v", query, err)
	}
	_, err = harness.clientB.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-b", PlayerUuid: fencingPlayer})
	fence := requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "player_data_without_session")
	if fence.GetCurrentVersion() != 1 || fence.GetOwnerNodeId() != "" || fence.GetSessionEpoch() != 0 ||
		fence.GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_UNSPECIFIED {
		t.Fatalf("unexpected Acquire conflict fence: %+v", fence)
	}
	otherRegion := region.ID{World: playerRegion.World, X: 104, Z: 100}
	_, err = harness.clientB.Claim(ctx, &playerv1.PlayerSessionClaimRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, RegionWorld: otherRegion.World,
		RegionX: int32(otherRegion.X), RegionZ: int32(otherRegion.Z),
	})
	fence = requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "region_mismatch")
	if fence.GetCurrentVersion() != 1 || fence.GetOwnerNodeId() != "" || fence.GetSessionEpoch() != 0 {
		t.Fatalf("unexpected claim region mismatch fence: %+v", fence)
	}
	harness.allowB.Store(false)
	_, err = harness.clientB.Claim(ctx, &playerv1.PlayerSessionClaimRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, RegionWorld: playerRegion.World,
		RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z),
	})
	harness.allowB.Store(true)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthorized claim error = %v, want PermissionDenied", err)
	}
	if _, err := harness.clientB.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-b", PlayerUuid: fencingPlayer}); status.Code(err) != codes.NotFound {
		t.Fatalf("session was created by rejected claim: %v", err)
	}
	claimed, err := harness.clientB.Claim(ctx, &playerv1.PlayerSessionClaimRequest{
		NodeId: "node-b", PlayerUuid: fencingPlayer, RegionWorld: playerRegion.World,
		RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z),
	})
	if err != nil || claimed.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE ||
		claimed.GetSession().GetOwnerNodeId() != "node-b" || claimed.GetSession().GetSessionEpoch() != 1 || claimed.GetSession().GetTransferId() != "" {
		t.Fatalf("Claim = %+v, %v", claimed, err)
	}
	query, err = harness.clientA.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-a", PlayerUuid: fencingPlayer})
	if err != nil || query.GetRecord().GetOwnerNodeId() != "node-a" || query.GetRecord().GetSessionEpoch() != 1 ||
		query.GetCurrentOwnerNodeId() != "node-b" || query.GetCurrentSessionEpoch() != 1 ||
		query.GetSessionState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("QueryPlayerData after claim = %+v, %v", query, err)
	}
	got, err := harness.clientB.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-b", PlayerUuid: fencingPlayer, SessionEpoch: 1})
	if err != nil || got.GetRecord().GetVersion() != 1 || !bytes.Equal(got.GetSnapshot(), legacySnapshot) {
		t.Fatalf("GetPlayerData after claim = %+v, %v", got, err)
	}
	second := []byte("after-claim-v2")
	put, err := harness.clientB.PutPlayerData(ctx, playerDataPut("node-b", 1, 1, second, playerRegion))
	if err != nil || put.GetRecord().GetVersion() != 2 || put.GetRecord().GetPreviousVersion() != 1 || put.GetRecord().GetOwnerNodeId() != "node-b" {
		t.Fatalf("PutPlayerData after claim = %+v, %v", put, err)
	}
	_, err = harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 2, second, playerRegion))
	requirePlayerDataFenceDetail(t, err, codes.FailedPrecondition, "not_owner")
	_, err = harness.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{
		NodeId: "node-a", PlayerUuid: fencingPlayer, RegionWorld: playerRegion.World,
		RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z),
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("claim with existing session error = %v, want FailedPrecondition", err)
	}
}

func TestFormatOnePlayerDataMapsToFailedPrecondition(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p player-session integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	legacySnapshot := []byte("legacy-format-1")
	harness := newPlayerSessionHarnessPrepared(t, ctx, true, func(directory string) {
		path := filepath.Join(directory, "sessions")
		store, err := session.Open(path)
		if err != nil {
			t.Fatalf("open seed store: %v", err)
		}
		if _, err := store.Acquire(context.Background(), "node-a", fencingPlayer); err != nil {
			t.Fatalf("seed acquire: %v", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close seed store: %v", err)
		}
		legacy := map[string]any{
			"format_version": 1, "player_uuid": fencingPlayer, "version": 1, "source_node_id": "node-a",
			"snapshot_checksum": playerDataChecksum(legacySnapshot), "snapshot_size": len(legacySnapshot),
		}
		encoded, err := json.Marshal(legacy)
		if err != nil {
			t.Fatal(err)
		}
		database, err := bolt.Open(filepath.Join(path, "sessions.db"), 0o600, nil)
		if err != nil {
			t.Fatalf("open seed db: %v", err)
		}
		if err := database.Update(func(tx *bolt.Tx) error {
			if err := tx.Bucket([]byte("player_data")).Put([]byte(fencingPlayer), encoded); err != nil {
				return err
			}
			return tx.Bucket([]byte("player_data_snapshots")).Put([]byte(fencingPlayer), legacySnapshot)
		}); err != nil {
			_ = database.Close()
			t.Fatalf("write legacy record: %v", err)
		}
		if err := database.Close(); err != nil {
			t.Fatalf("close seed db: %v", err)
		}
	})
	requests := []struct {
		name string
		call func() error
	}{
		{"QueryPlayerData", func() error {
			_, err := harness.clientB.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-b", PlayerUuid: fencingPlayer})
			return err
		}},
		{"GetPlayerData", func() error {
			_, err := harness.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, SessionEpoch: 1})
			return err
		}},
		{"PutPlayerData", func() error {
			_, err := harness.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, []byte("new"), playerRegion))
			return err
		}},
		{"Takeover", func() error {
			_, err := harness.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{
				NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1,
				RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z),
			})
			return err
		}},
		{"Claim", func() error {
			_, err := harness.clientB.Claim(ctx, &playerv1.PlayerSessionClaimRequest{
				NodeId: "node-b", PlayerUuid: fencingPlayer, RegionWorld: playerRegion.World,
				RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z),
			})
			return err
		}},
	}
	for _, test := range requests {
		if err := test.call(); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("legacy format 1 %s error = %v, want FailedPrecondition", test.name, err)
		}
	}
}
