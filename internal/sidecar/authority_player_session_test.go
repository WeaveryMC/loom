package sidecar_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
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
	bolt "go.etcd.io/bbolt"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type unitRegionAuthorizer struct {
	region   region.ID
	allowA   atomic.Bool
	allowB   atomic.Bool
	allowC   atomic.Bool
	calls    atomic.Int64
	ttlNanos atomic.Int64
}

func (a *unitRegionAuthorizer) WithPlayerRegionLease(_ context.Context, nodeID, _ string, rid region.ID, use func(authority.Lease) error) error {
	a.calls.Add(1)
	if rid != a.region {
		return errors.New("placement or lease does not authorize this Region")
	}
	var allowed *atomic.Bool
	switch nodeID {
	case "node-a":
		allowed = &a.allowA
	case "node-b":
		allowed = &a.allowB
	case "node-c":
		allowed = &a.allowC
	default:
		return errors.New("unknown worker")
	}
	if !allowed.Load() {
		return errors.New("placement or lease does not authorize this operation")
	}
	ttl := time.Minute
	if nanos := a.ttlNanos.Load(); nanos != 0 {
		ttl = time.Duration(nanos)
	}
	return use(authority.Lease{Epoch: 1, Owner: nodeID, State: region.Leader, ExpiresAt: time.Now().UTC().Add(ttl)})
}

type authoritySessionHarness struct {
	store      *unitauthority.Store
	authorizer *unitRegionAuthorizer
	members    *authority.Membership
	clientA    playerv1.PlayerSessionServiceClient
	clientB    playerv1.PlayerSessionServiceClient
	clientC    playerv1.PlayerSessionServiceClient
}

func newAuthoritySessionHarness(t *testing.T) *authoritySessionHarness {
	return newAuthoritySessionHarnessWithOptions(t, nil, true, "")
}

func newAuthoritySessionHarnessWithOptions(t *testing.T, seed func(directory string), withAuthorizer bool, skipAcquire string) *authoritySessionHarness {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	dir := t.TempDir()
	if seed != nil {
		seed(dir)
	}
	coordinator := newPlayerFencingNode(t, ctx, filepath.Join(dir, "coordinator.key"))
	nodeA := newPlayerFencingNode(t, ctx, filepath.Join(dir, "a.key"))
	nodeB := newPlayerFencingNode(t, ctx, filepath.Join(dir, "b.key"))
	nodeC := newPlayerFencingNode(t, ctx, filepath.Join(dir, "c.key"))
	members, err := authority.NewMembership(map[string]string{"node-a": nodeA.NodeID(), "node-b": nodeB.NodeID(), "node-c": nodeC.NodeID()})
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
		if p == skipAcquire {
			continue
		}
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
	authz.allowC.Store(true)
	var authorizer sidecar.PlayerSessionAuthorizer
	if withAuthorizer {
		authorizer = authz
	} else {
		authorizer = nil
	}
	service, err := sidecar.NewAuthorityPlayerSession(store, members, authorizer)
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
	connC, err := authority.Dial(nodeC, coordinator.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connC.Close() })
	return &authoritySessionHarness{store: store, authorizer: authz, members: members, clientA: playerv1.NewPlayerSessionServiceClient(connA), clientB: playerv1.NewPlayerSessionServiceClient(connB), clientC: playerv1.NewPlayerSessionServiceClient(connC)}
}

// seedAuthorityPlayerDataWithoutSession creates the migration state used by
// Claim: a published player-data record with no session record. It seeds the
// same bbolt database that unitauthority.Open later attaches to.
func seedAuthorityPlayerDataWithoutSession(t *testing.T, directory, player string, snapshot []byte) {
	t.Helper()
	seedDir := filepath.Join(directory, "seed")
	store, err := session.Open(seedDir)
	if err != nil {
		t.Fatalf("open seed session store: %v", err)
	}
	ctx := context.Background()
	if _, err := store.Acquire(ctx, "node-a", player); err != nil {
		_ = store.Close()
		t.Fatalf("seed acquire: %v", err)
	}
	if _, err := store.PutPlayerData(ctx, "node-a", player, 1, 0, snapshot, checksum256(snapshot), playerRegion); err != nil {
		_ = store.Close()
		t.Fatalf("seed put: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close seed store: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(seedDir, "sessions.db"))
	if err != nil {
		t.Fatalf("read seed db: %v", err)
	}
	if err := os.WriteFile(filepath.Join(directory, "unit-authority.db"), raw, 0o600); err != nil {
		t.Fatalf("write seed authority db: %v", err)
	}
	db, err := bolt.Open(filepath.Join(directory, "unit-authority.db"), 0o600, nil)
	if err != nil {
		t.Fatalf("open seed authority db: %v", err)
	}
	if err := db.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte("records")).Delete([]byte(player)) }); err != nil {
		_ = db.Close()
		t.Fatalf("seed delete session: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close seed db: %v", err)
	}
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
	// LOGIN intent is not a transferred restore; a sealed handoff must reject it
	// with the legacy PermissionDenied code and leave the state intact.
	if _, err := h.clientB.PrepareJoin(ctx, &playerv1.PlayerSessionTransitionRequest{NodeId: "node-b", PlayerUuid: p, TransferId: tf, ExpectedSessionEpoch: 2, SnapshotChecksum: cs2, JoinIntent: playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_LOGIN}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("LOGIN PrepareJoin on sealed handoff code=%s err=%v", status.Code(err), err)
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
	// Old-owner/epoch and expired-lease errors are externally visible too;
	// compare the full gRPC code/message/fence detail after ownership moved.
	oldSnap := bytes.Repeat([]byte{0x72}, 1024)
	_, legacyErr := legacy.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 2, oldSnap, playerRegion))
	_, unitErr := unitized.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, SessionEpoch: 1, ExpectedVersion: 2, Snapshot: oldSnap, SnapshotChecksum: checksum256(oldSnap), RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	if lv, uv := grpcErrorView(legacyErr), grpcErrorView(unitErr); lv != uv {
		t.Fatalf("old-owner parity legacy=%+v unitized=%+v", lv, uv)
	}
	legacy.leaseTTL.Store(int64(-time.Second))
	unitized.authorizer.ttlNanos.Store(int64(-time.Second))
	_, legacyErr = legacy.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 2, oldSnap, playerRegion))
	_, unitErr = unitized.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, SessionEpoch: 1, ExpectedVersion: 2, Snapshot: oldSnap, SnapshotChecksum: checksum256(oldSnap), RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	if lv, uv := grpcErrorView(legacyErr), grpcErrorView(unitErr); lv != uv {
		t.Fatalf("expired-lease parity legacy=%+v unitized=%+v", lv, uv)
	}
}

type grpcErrView struct {
	Code    codes.Code
	Message string
	Reason  string
	Version uint64
}

func grpcErrorView(err error) grpcErrView {
	st := status.Convert(err)
	view := grpcErrView{Code: st.Code(), Message: st.Message()}
	for _, detail := range st.Details() {
		if fence, ok := detail.(*playerv1.PlayerDataFence); ok {
			view.Reason = fence.GetReason()
			view.Version = fence.GetCurrentVersion()
		}
	}
	return view
}

func requireFailPrecondition(t *testing.T, err error, reason string) grpcErrView {
	t.Helper()
	view := grpcErrorView(err)
	if view.Code != codes.FailedPrecondition {
		t.Fatalf("code=%s want FailedPrecondition err=%v", view.Code, err)
	}
	if reason != "" && view.Reason != reason {
		t.Fatalf("fence reason=%q want %q err=%v", view.Reason, reason, err)
	}
	return view
}

func TestAuthorityPlayerSessionGRPCClaimSuccessAndPreflight(t *testing.T) {
	seed := []byte("t145-seeded-player-data")
	h := newAuthoritySessionHarnessWithOptions(t, func(dir string) {
		seedAuthorityPlayerDataWithoutSession(t, dir, unitauthority.Player2, seed)
	}, true, unitauthority.Player2)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	h.authorizer.calls.Store(0)
	p := unitauthority.Player2
	// Takeover with only player data: legacy preflight says use Claim, before authorizer.
	_, err := h.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: p, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	view := requireFailPrecondition(t, err, "")
	if view.Message != "player-session takeover requires an existing player session; use Claim when only player data exists" {
		t.Fatalf("takeover missing session message=%q", view.Message)
	}
	if h.authorizer.calls.Load() != 0 {
		t.Fatalf("authorizer called %d times for missing session", h.authorizer.calls.Load())
	}
	// Missing player data must be FailedPrecondition (T145-F1), not NotFound.
	_, err = h.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	view = requireFailPrecondition(t, err, "")
	if view.Message != "player-session takeover requires a published player-data snapshot with a recorded Region" {
		t.Fatalf("takeover missing data message=%q", view.Message)
	}
	_, err = h.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	view = requireFailPrecondition(t, err, "")
	if view.Message != "player-session claim requires a published player-data snapshot with a recorded Region" {
		t.Fatalf("claim missing data message=%q", view.Message)
	}
	if h.authorizer.calls.Load() != 0 {
		t.Fatalf("authorizer called %d times for missing data", h.authorizer.calls.Load())
	}
	// Region mismatch must be a structured fence before authorizer (T145-F2).
	other := region.ID{World: playerRegion.World, X: 104, Z: 100}
	_, err = h.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: p, RegionWorld: other.World, RegionX: int32(other.X), RegionZ: int32(other.Z)})
	view = requireFailPrecondition(t, err, "region_mismatch")
	if view.Version != 1 {
		t.Fatalf("claim region mismatch version=%d", view.Version)
	}
	if h.authorizer.calls.Load() != 0 {
		t.Fatalf("authorizer called %d times for region mismatch", h.authorizer.calls.Load())
	}
	// Successful Claim: node-b target unit, membership moves, session epoch 1.
	claimed, err := h.clientB.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-b", PlayerUuid: p, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	if err != nil || claimed.GetSession().GetOwnerNodeId() != "node-b" || claimed.GetSession().GetSessionEpoch() != 1 || claimed.GetSession().GetState() != playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE {
		t.Fatalf("Claim success: %+v err=%v", claimed, err)
	}
	if h.authorizer.calls.Load() != 1 {
		t.Fatalf("authorizer calls after claim=%d want 1", h.authorizer.calls.Load())
	}
	u1, _ := h.store.GetUnit("U1")
	u2, _ := h.store.GetUnit("U2")
	if containsUnitMember(u1.Players, p) || !containsUnitMember(u2.Players, p) {
		t.Fatalf("claim membership not moved: u1=%v u2=%v", u1.Players, u2.Players)
	}
	// Existing session Claim rejects in preflight without another authorizer call.
	_, err = h.clientB.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-b", PlayerUuid: p, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)})
	view = requireFailPrecondition(t, err, "")
	if view.Message != "player-session claim requires a missing session record; use Takeover" {
		t.Fatalf("claim existing message=%q", view.Message)
	}
	if h.authorizer.calls.Load() != 1 {
		t.Fatalf("authorizer called for existing session claim: %d", h.authorizer.calls.Load())
	}
	got, err := h.clientB.GetPlayerData(ctx, &playerv1.PlayerDataGetRequest{NodeId: "node-b", PlayerUuid: p, SessionEpoch: 1})
	if err != nil || !bytes.Equal(got.GetSnapshot(), seed) {
		t.Fatalf("GetPlayerData after claim err=%v", err)
	}
}

func TestAuthorityPlayerSessionGRPCErrorParityWithLegacy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	legacy := newPlayerSessionHarness(t, ctx, true)
	unitized := newAuthoritySessionHarness(t)
	snap := bytes.Repeat([]byte{0x5a}, 2048)
	cs := checksum256(snap)
	if _, err := legacy.clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: fencingPlayer}); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.clientA.PutPlayerData(ctx, playerDataPut("node-a", 1, 0, snap, playerRegion)); err != nil {
		t.Fatal(err)
	}
	if _, err := unitized.clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1}); err != nil {
		t.Fatal(err)
	}
	if _, err := unitized.clientA.PutPlayerData(ctx, &playerv1.PlayerDataPutRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, SessionEpoch: 1, ExpectedVersion: 0, Snapshot: snap, SnapshotChecksum: cs, RegionWorld: playerRegion.World, RegionX: int32(playerRegion.X), RegionZ: int32(playerRegion.Z)}); err != nil {
		t.Fatal(err)
	}
	unitized.authorizer.calls.Store(0)
	compare := func(name string, legacyErr, unitErr error) grpcErrView {
		t.Helper()
		lv, uv := grpcErrorView(legacyErr), grpcErrorView(unitErr)
		if lv != uv {
			t.Fatalf("%s parity legacy=%+v unitized=%+v", name, lv, uv)
		}
		return uv
	}
	missing := "00000000-0000-0000-0000-0000000000ff"
	// Claim/Takeover missing player data: legacy preflight FailedPrecondition.
	_, legacyErr := legacy.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: missing, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	_, unitErr := unitized.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: missing, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	compare("Claim missing data", legacyErr, unitErr)
	_, legacyErr = legacy.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: missing, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	_, unitErr = unitized.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: missing, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	compare("Takeover missing data", legacyErr, unitErr)
	// Region mismatch: structured fence, authorizer not consulted, same detail.
	other := region.ID{World: playerRegion.World, X: 104, Z: 100}
	_, legacyErr = legacy.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1, RegionWorld: other.World, RegionX: int32(other.X), RegionZ: int32(other.Z)})
	_, unitErr = unitized.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, ExpectedSessionEpoch: 1, RegionWorld: other.World, RegionX: int32(other.X), RegionZ: int32(other.Z)})
	view := compare("Takeover region mismatch", legacyErr, unitErr)
	if view.Reason != "region_mismatch" || view.Version != 1 {
		t.Fatalf("region mismatch detail=%+v", view)
	}
	if unitized.authorizer.calls.Load() != 0 {
		t.Fatalf("authorizer called %d times on mismatch", unitized.authorizer.calls.Load())
	}
	// Claim existing session: same FailedPrecondition/preflight.
	_, legacyErr = legacy.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	_, unitErr = unitized.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	compare("Claim existing session", legacyErr, unitErr)
	// Begin target allowlist parity.
	_, legacyErr = legacy.clientA.Begin(ctx, &playerv1.PlayerSessionBeginRequest{NodeId: "node-a", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1, TargetNodeId: "node-z", TransferId: "1234567890abcdef1234567890abcdef"})
	_, unitErr = unitized.clientA.Begin(ctx, &playerv1.PlayerSessionBeginRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, ExpectedSessionEpoch: 1, TargetNodeId: "node-z", TransferId: "1234567890abcdef1234567890abcdef"})
	compare("Begin target allowlist", legacyErr, unitErr)
	// Seeded player-data-without-session Takeover parity.
	legacySeed := newPlayerSessionHarnessPrepared(t, ctx, true, func(directory string) { seedPlayerDataWithoutSession(t, directory, []byte("legacy-seed")) })
	unitSeed := newAuthoritySessionHarnessWithOptions(t, func(directory string) {
		seedAuthorityPlayerDataWithoutSession(t, directory, unitauthority.Player2, []byte("unit-seed"))
	}, true, unitauthority.Player2)
	_, legacyErr = legacySeed.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-b", PlayerUuid: fencingPlayer, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	_, unitErr = unitSeed.clientB.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-b", PlayerUuid: unitauthority.Player2, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	compare("Takeover missing session", legacyErr, unitErr)
	if unitSeed.authorizer.calls.Load() != 0 {
		t.Fatalf("seeded authorizer called on missing session")
	}
}

func TestAuthorityPlayerSessionGRPCNilAuthorizerAndAllowlist(t *testing.T) {
	h := newAuthoritySessionHarnessWithOptions(t, nil, false, "")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := h.clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1}); err != nil {
		t.Fatal(err)
	}
	_, err := h.clientA.Claim(ctx, &playerv1.PlayerSessionClaimRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	if v := grpcErrorView(err); v.Code != codes.FailedPrecondition || v.Message != "player-session claim requires an authority-verified Region placement or lease" {
		t.Fatalf("nil authorizer claim=%+v", v)
	}
	_, err = h.clientA.Takeover(ctx, &playerv1.PlayerSessionTakeoverRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, ExpectedSessionEpoch: 1, RegionWorld: playerRegion.World, RegionX: 100, RegionZ: 100})
	if v := grpcErrorView(err); v.Code != codes.FailedPrecondition || v.Message != "player-session takeover requires an authority-verified Region placement or lease" {
		t.Fatalf("nil authorizer takeover=%+v", v)
	}
	_, err = h.clientA.Begin(ctx, &playerv1.PlayerSessionBeginRequest{NodeId: "node-a", PlayerUuid: unitauthority.Player1, ExpectedSessionEpoch: 1, TargetNodeId: "node-z", TransferId: "1234567890abcdef1234567890abcdef"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("begin allowlist code=%s err=%v", status.Code(err), err)
	}
}
