package sidecar_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	authority "github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/sidecar"
	unitauthority "github.com/WeaveryMC/loom/internal/unitauthority"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type unitRegionAuthorizer struct {
	region region.ID
	allowA atomic.Bool
	allowB atomic.Bool
}

func (a *unitRegionAuthorizer) WithPlayerRegionLease(_ context.Context, nodeID, _ string, rid region.ID, use func(authority.Lease) error) error {
	if rid != a.region {
		return errors.New("placement or lease does not authorize this Region")
	}
	var allowed *atomic.Bool
	switch nodeID {
	case "node-a":
		allowed = &a.allowA
	case "node-b":
		allowed = &a.allowB
	default:
		return errors.New("unknown worker")
	}
	if !allowed.Load() {
		return errors.New("placement or lease does not authorize this operation")
	}
	return use(authority.Lease{Epoch: 1, Owner: nodeID, State: region.Leader, ExpiresAt: time.Now().UTC().Add(time.Minute)})
}

type authoritySessionHarness struct {
	store      *unitauthority.Store
	authorizer *unitRegionAuthorizer
	clientA    playerv1.PlayerSessionServiceClient
	clientB    playerv1.PlayerSessionServiceClient
}

func newAuthoritySessionHarness(t *testing.T) *authoritySessionHarness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	dir := t.TempDir()
	coordinator := newPlayerFencingNode(t, ctx, filepath.Join(dir, "coordinator.key"))
	nodeA := newPlayerFencingNode(t, ctx, filepath.Join(dir, "a.key"))
	nodeB := newPlayerFencingNode(t, ctx, filepath.Join(dir, "b.key"))
	members, err := authority.NewMembership(map[string]string{"node-a": nodeA.NodeID(), "node-b": nodeB.NodeID()})
	if err != nil {
		t.Fatal(err)
	}
	store, err := unitauthority.Open(dir, []byte("t142-test-seed"), unitauthority.Options{LeaseTTL: time.Minute, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Recover(); err != nil {
		t.Fatal(err)
	}
	u1p, u2p := unitauthority.FixedPlans(time.Now())
	if _, err := store.CreateUnit("authority", "create-u1", u1p); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateUnit("authority", "create-u2", u2p); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BootstrapUnit("authority", "boot-u2", "U2", "node-b"); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{unitauthority.Player1, unitauthority.Player2} {
		if _, err := store.AcquirePlayer("node-a", "acq-"+p, "U1", "node-a", p); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.AcquirePlayer("node-b", "acq-p3", "U2", "node-b", unitauthority.Player3); err != nil {
		t.Fatal(err)
	}
	if _, err := store.BindEntity("node-a", "bind-e1", "U1", "node-a", "E1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcquireUnitLease("node-a", "lease-u1", "U1", "node-a", time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := store.AcquireUnitLease("node-b", "lease-u2", "U2", "node-b", time.Minute); err != nil {
		t.Fatal(err)
	}
	authz := &unitRegionAuthorizer{region: playerRegion}
	authz.allowA.Store(true)
	authz.allowB.Store(true)
	service, err := sidecar.NewAuthorityPlayerSession(store, members, authz)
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
	connA, err := authority.Dial(nodeA, coordinator.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connA.Close() })
	connB, err := authority.Dial(nodeB, coordinator.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connB.Close() })
	return &authoritySessionHarness{store: store, authorizer: authz, clientA: playerv1.NewPlayerSessionServiceClient(connA), clientB: playerv1.NewPlayerSessionServiceClient(connB)}
}

func checksum256(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }

func TestAuthorityPlayerSessionGRPCFullTransferAndLifecycle(t *testing.T) {
	h := newAuthoritySessionHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	p := unitauthority.Player1
	acq, err := h.clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: p})
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if acq.GetSession().GetOwnerNodeId() != "node-a" || acq.GetSession().GetSessionEpoch() != 1 || acq.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("acquire session: %+v", acq.GetSession())
	}
	snap1 := bytes.Repeat([]byte{0x51}, 4096)
	cs1 := checksum256(snap1)
	put1, err := h.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-a", PlayerUuid: p, SessionEpoch: 1, ExpectedVersion: 0, Snapshot: snap1, SnapshotChecksum: cs1, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	if err != nil {
		t.Fatalf("PutPlayerData 1: %v", err)
	}
	if put1.GetRecord().GetVersion() != 1 {
		t.Fatalf("player data version: %+v", put1.GetRecord())
	}
	snap2 := bytes.Repeat([]byte{0x52}, 8192)
	cs2 := checksum256(snap2)
	if _, err := h.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-a", PlayerUuid: p, SessionEpoch: 1, ExpectedVersion: 1, Snapshot: snap2, SnapshotChecksum: cs2, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)}); err != nil {
		t.Fatalf("PutPlayerData 2: %v", err)
	}
	got, err := h.clientA.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: p, SessionEpoch: 1})
	if err != nil || !bytes.Equal(got.GetSnapshot(), snap2) {
		t.Fatalf("GetPlayerData: %v err=%v", got, err)
	}
	prev, err := h.clientA.GetPreviousPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-a", PlayerUuid: p, SessionEpoch: 1})
	if err != nil || !bytes.Equal(prev.GetSnapshot(), snap1) {
		t.Fatalf("GetPreviousPlayerData: %v err=%v", prev, err)
	}
	if q, err := h.clientA.QueryPlayerData(ctx, &playerv1.PlayerDataQueryRequest{NodeId: "node-a", PlayerUuid: p}); err != nil || q.GetCurrentOwnerNodeId() != "node-a" || q.GetCurrentSessionEpoch() != 1 {
		t.Fatalf("QueryPlayerData: %v err=%v", q, err)
	}
	tf := "1234567890abcdef1234567890abcdef"
	if _, err := h.clientA.Begin(ctx, &playerv1.PlayerSessionBeginRequest{NodeId: "node-a", PlayerUuid: p, ExpectedSessionEpoch: 1, TargetNodeId: "node-b", TransferId: tf}); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := h.clientA.Seal(ctx, &playerv1.PlayerSessionSealRequest{NodeId: "node-a", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 1, Snapshot: snap2, SnapshotChecksum: cs2}); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	join, err := h.clientB.PrepareJoin(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs2, JoinIntent: playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_TRANSFER})
	if err != nil || !join.GetRestoreRequired() || !bytes.Equal(join.GetSnapshot(), snap2) {
		t.Fatalf("PrepareJoin: restore=%v len=%d err=%v", join.GetRestoreRequired(), len(join.GetSnapshot()), err)
	}
	if _, err := h.clientB.TargetReady(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs2}); err != nil {
		t.Fatalf("TargetReady: %v", err)
	}
	if _, err := h.clientA.Commit(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-a", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs2}); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := h.clientA.MarkTransferSent(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-a", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs2}); err != nil {
		t.Fatalf("MarkTransferSent: %v", err)
	}
	if _, err := h.clientB.JoinComplete(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs2}); err != nil {
		t.Fatalf("JoinComplete: %v", err)
	}
	// Idempotent JoinComplete retry through the same unitized gRPC adapter.
	if _, err := h.clientB.JoinComplete(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs2}); err != nil {
		t.Fatalf("JoinComplete retry: %v", err)
	}
	q, err := h.clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-a", PlayerUuid: p})
	if err != nil || q.GetSession().GetOwnerNodeId() != "node-b" || q.GetSession().GetSessionEpoch() != 2 || q.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("Query after transfer: %+v err=%v", q, err)
	}
	// Old owner/epoch player-data write is fenced with a gRPC FailedPrecondition.
	_, err = h.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-a", PlayerUuid: p, SessionEpoch: 1, ExpectedVersion: 2, Snapshot: snap1, SnapshotChecksum: cs1, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	if st, ok := status.FromError(err); !ok || st.Code() != codes.FailedPrecondition {
		t.Fatalf("old owner put code=%v err=%v", st.Code(), err)
	}
	// Concurrent reads through the tx-scoped adapter are safe.
	var wg sync.WaitGroup
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := h.clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-a", PlayerUuid: p})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Query: %v", err)
		}
	}
	// Authority Close is the lifecycle close point; gRPC calls then fail Unavailable.
	if err := h.store.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := h.clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-a", PlayerUuid: p}); status.Code(err) != codes.Unavailable {
		t.Fatalf("query after authority close code=%s err=%v", status.Code(err), err)
	}
}

func TestAuthorityPlayerSessionGRPCTakeoverClaimAndErrors(t *testing.T) {
	h := newAuthoritySessionHarness(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	snap := bytes.Repeat([]byte{0x61}, 2048)
	cs := checksum256(snap)
	if _, err := h.clientB.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-b", PlayerUuid: unitauthority.Player3, SessionEpoch: 1, ExpectedVersion: 0, Snapshot: snap, SnapshotChecksum: cs, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)}); err != nil {
		t.Fatalf("Put P3 data: %v", err)
	}
	taken, err := h.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player3, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	if err != nil {
		t.Fatalf("Takeover: %v", err)
	}
	if taken.GetSession().GetOwnerNodeId() != "node-a" || taken.GetSession().GetSessionEpoch() != 2 {
		t.Fatalf("takeover session: %+v", taken.GetSession())
	}
	u1, _ := h.store.GetUnit("U1")
	u2, _ := h.store.GetUnit("U2")
	if !containsUnitMember(u1.Players, unitauthority.Player3) || containsUnitMember(u2.Players, unitauthority.Player3) {
		t.Fatalf("takeover membership not moved: u1=%v u2=%v", u1.Players, u2.Players)
	}
	// Claim on an existing session is rejected as FailedPrecondition.
	if _, err := h.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player3, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("Claim existing session code=%s err=%v", status.Code(err), err)
	}
	// Authentication mismatch and missing authorizer fail closed.
	if _, err := h.clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-b", PlayerUuid: unitauthority.Player1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("caller mismatch code=%s err=%v", status.Code(err), err)
	}
	h.authorizer.allowA.Store(false)
	if _, err := h.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, SessionEpoch: 1, ExpectedVersion: 0, Snapshot: snap, SnapshotChecksum: cs, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("region auth denial code=%s err=%v", status.Code(err), err)
	}
}

func containsUnitMember(list []string, v string) bool {
	for _, m := range list {
		if m == v {
			return true
		}
	}
	return false
}

type grpcSessionSnapshot struct {
	State string
	Owner string
	Epoch uint64
}

func runGRPCSessionSequence(t *testing.T, clientA, clientB playerv1.PlayerSessionServiceClient, player string) []grpcSessionSnapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var out []grpcSessionSnapshot
	record := func(resp *playerv1.PlayerSessionResponse, err error) {
		if err != nil {
			t.Fatalf("gRPC sequence step: %v", err)
		}
		out = append(out, grpcSessionSnapshot{State: resp.GetSession().GetState().String(), Owner: resp.GetSession().GetOwnerNodeId(), Epoch: resp.GetSession().GetSessionEpoch()})
	}
	if _, err := clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: player}); err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	q, err := clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-a", PlayerUuid: player})
	record(q, err)
	tf := "abcdefabcdefabcdefabcdefabcdef12"
	begin, err := clientA.Begin(ctx, &playerv1.PlayerSessionBeginRequest{NodeId: "node-a", PlayerUuid: player, ExpectedSessionEpoch: 1, TargetNodeId: "node-b", TransferId: tf})
	record(begin, err)
	snap := bytes.Repeat([]byte{0x71}, 2048)
	cs := checksum256(snap)
	seal, err := clientA.Seal(ctx, &playerv1.PlayerSessionSealRequest{NodeId: "node-a", PlayerUuid: player, TransferId: tf, ExpectedSessionEpoch: 1, Snapshot: snap, SnapshotChecksum: cs})
	record(seal, err)
	if _, err := clientB.PrepareJoin(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: player, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs, JoinIntent: playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_TRANSFER}); err != nil {
		t.Fatalf("PrepareJoin: %v", err)
	}
	ready, err := clientB.TargetReady(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: player, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs})
	record(ready, err)
	commit, err := clientA.Commit(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-a", PlayerUuid: player, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs})
	record(commit, err)
	sent, err := clientA.MarkTransferSent(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-a", PlayerUuid: player, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs})
	record(sent, err)
	join, err := clientB.JoinComplete(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: player, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs})
	record(join, err)
	final, err := clientA.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: "node-a", PlayerUuid: player})
	record(final, err)
	return out
}

func TestAuthorityPlayerSessionGRPCParityWithLegacy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	legacy := newPlayerSessionHarness(t, ctx, true)
	unitized := newAuthoritySessionHarness(t)
	legacyStates := runGRPCSessionSequence(t, legacy.clientA, legacy.clientB, fencingPlayer)
	unitStates := runGRPCSessionSequence(t, unitized.clientA, unitized.clientB, unitauthority.Player1)
	if len(legacyStates) != len(unitStates) {
		t.Fatalf("parity length %d vs %d", len(legacyStates), len(unitStates))
	}
	for i := range legacyStates {
		if legacyStates[i] != unitStates[i] {
			t.Fatalf("parity step %d: legacy=%+v unitized=%+v", i, legacyStates[i], unitStates[i])
		}
	}
}
