package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const playerSessionTestFormatVersion = 1

func TestPlayerSessionAuthorityProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process player session authority smoke test in short mode")
	}
	directory := t.TempDir()
	binaries := t.TempDir()
	coordinatorBinary := buildCommand(t, binaries, "./cmd/loom-coordinator", "loom-coordinator")
	sidecarBinary := buildCommand(t, binaries, "./cmd/loom-sidecar", "loom-sidecar")

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	nodeA, nodeB := "player-source-"+suffix, "player-target-"+suffix
	peerA := newPeerIdentity(t, filepath.Join(directory, "source.key"))
	peerB := newPeerIdentity(t, filepath.Join(directory, "target.key"))
	peerCoordinator := newPeerIdentity(t, filepath.Join(directory, "coordinator.key"))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	metadataPath := writeCoordinatorMetadata(t, directory)

	coordinator := startCommand(t, coordinatorBinary,
		"serve-region-authority",
		"--store", filepath.Join(directory, "region-authority-store"),
		"--player-session-store", filepath.Join(directory, "player-session-store"),
		"--coordinator-metadata", metadataPath,
		"--identity", filepath.Join(directory, "coordinator.key"),
		"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		"--allow-worker", nodeA+"="+peerA,
		"--allow-worker", nodeB+"="+peerB,
	)
	var coordinatorInfo struct {
		NodeID          string   `json:"node_id"`
		ListenAddresses []string `json:"listen_addresses"`
	}
	coordinator.readStartup(t, &coordinatorInfo)
	if coordinatorInfo.NodeID != peerCoordinator {
		t.Fatalf("coordinator reported peer %q, want %q", coordinatorInfo.NodeID, peerCoordinator)
	}
	if len(coordinatorInfo.ListenAddresses) != 1 {
		t.Fatalf("coordinator reported invalid listen addresses: %v", coordinatorInfo.ListenAddresses)
	}
	authorityAddress := coordinatorInfo.ListenAddresses[0]
	if !strings.HasPrefix(authorityAddress, "/ip4/127.0.0.1/udp/") || strings.Contains(authorityAddress, "/udp/0/") {
		t.Fatalf("coordinator did not listen on a loopback ephemeral port: %s", authorityAddress)
	}
	t.Logf("coordinator listening at %s", authorityAddress)

	startSidecar := func(nodeID, identity, wantPeer string) (*childProcess, string) {
		t.Helper()
		sidecar := startCommand(t, sidecarBinary,
			"--identity", identity,
			"--node-id", nodeID,
			"--authority", authorityAddress,
			"--player-sessions",
			"--grpc", "127.0.0.1:0",
			"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		)
		var info struct {
			NodeID          string   `json:"node_id"`
			GRPCAddress     string   `json:"grpc_address"`
			ListenAddresses []string `json:"listen_addresses"`
		}
		sidecar.readStartup(t, &info)
		if info.NodeID != wantPeer {
			t.Fatalf("%s reported peer %q, want %q", nodeID, info.NodeID, wantPeer)
		}
		host, port, err := net.SplitHostPort(info.GRPCAddress)
		if err != nil || host != "127.0.0.1" || port == "0" {
			t.Fatalf("%s did not report a loopback ephemeral gRPC address: %q (%v)", nodeID, info.GRPCAddress, err)
		}
		if len(info.ListenAddresses) != 1 {
			t.Fatalf("%s reported invalid libp2p listen addresses: %v", nodeID, info.ListenAddresses)
		}
		t.Logf("%s gRPC listening at %s", nodeID, info.GRPCAddress)
		return sidecar, info.GRPCAddress
	}
	sidecarA, addressA := startSidecar(nodeA, filepath.Join(directory, "source.key"), peerA)
	sidecarB, addressB := startSidecar(nodeB, filepath.Join(directory, "target.key"), peerB)
	clientA := dialPlayerSessionService(t, addressA)
	clientB := dialPlayerSessionService(t, addressB)

	playerUUID := "01234567-89ab-4def-8123-456789abcdef"
	acquired, err := clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: nodeA, PlayerUuid: playerUUID})
	if err != nil {
		t.Fatalf("source acquire: %v", err)
	}
	requirePlayerSession(t, acquired.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeA, 1)

	routed, err := clientB.Query(ctx, &playerv1.PlayerSessionQueryRequest{NodeId: nodeB, PlayerUuid: playerUUID})
	if err != nil {
		t.Fatalf("target query through shared authority: %v", err)
	}
	requirePlayerSession(t, routed.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeA, 1)
	if response, err := clientB.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: nodeB, PlayerUuid: playerUUID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("target acquired an active player session: %v, %v", response, err)
	}
	if response, err := clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: nodeB, PlayerUuid: playerUUID}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("source sidecar accepted a spoofed target node ID: %v, %v", response, err)
	}

	transferID := "0123456789abcdef0123456789abcdef"
	begin := &playerv1.PlayerSessionBeginRequest{
		NodeId: nodeA, PlayerUuid: playerUUID, ExpectedSessionEpoch: 1, TargetNodeId: nodeB, TransferId: transferID,
	}
	sealing, err := clientA.Begin(ctx, begin)
	if err != nil {
		t.Fatalf("source begin: %v", err)
	}
	requirePlayerSession(t, sealing.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_SEALING, nodeA, 1)
	repeatedBegin, err := clientA.Begin(ctx, begin)
	if err != nil {
		t.Fatalf("idempotent source begin: %v", err)
	}
	requirePlayerSession(t, repeatedBegin.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_SEALING, nodeA, 1)

	// Five MiB exceeds gRPC-Go's default four MiB receive limit. Both loopback
	// hops and the authenticated libp2p hop must preserve the opaque snapshot.
	payload := bytes.Repeat([]byte{0x4c}, 5<<20)
	digest := sha256.Sum256(payload)
	checksum := hex.EncodeToString(digest[:])
	sealed, err := clientA.Seal(ctx, &playerv1.PlayerSessionSealRequest{
		NodeId: nodeA, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 1,
		Snapshot: payload, SnapshotChecksum: checksum,
	})
	if err != nil {
		t.Fatalf("source seal: %v", err)
	}
	requirePlayerSession(t, sealed.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_SEALED, "", 2)
	if sealed.GetSession().GetSnapshotChecksum() != checksum || sealed.GetSession().GetSnapshotSize() != int64(len(payload)) {
		t.Fatalf("sealed session has incorrect snapshot metadata: %v", sealed.GetSession())
	}

	targetTransition := &playerv1.PlayerSessionTransitionRequest{
		NodeId: nodeB, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 2, SnapshotChecksum: checksum,
	}
	firstJoin, err := clientB.PrepareJoin(ctx, targetTransition)
	if err != nil {
		t.Fatalf("first target prepare join: %v", err)
	}
	requirePlayerSession(t, firstJoin.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_SEALED, "", 2)
	if !firstJoin.GetRestoreRequired() || !bytes.Equal(firstJoin.GetSnapshot(), payload) {
		t.Fatalf("first prepare join did not return the immutable snapshot: restore=%t bytes=%d", firstJoin.GetRestoreRequired(), len(firstJoin.GetSnapshot()))
	}
	secondJoin, err := clientB.PrepareJoin(ctx, targetTransition)
	if err != nil {
		t.Fatalf("second target prepare join: %v", err)
	}
	requirePlayerSession(t, secondJoin.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_SEALED, "", 2)
	if !secondJoin.GetRestoreRequired() || !bytes.Equal(secondJoin.GetSnapshot(), firstJoin.GetSnapshot()) {
		t.Fatalf("prepare join retry changed the restore snapshot: restore=%t bytes=%d", secondJoin.GetRestoreRequired(), len(secondJoin.GetSnapshot()))
	}

	targetReady, err := clientB.TargetReady(ctx, targetTransition)
	if err != nil {
		t.Fatalf("target ready: %v", err)
	}
	requirePlayerSession(t, targetReady.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_TARGET_READY, "", 2)
	sourceTransition := &playerv1.PlayerSessionTransitionRequest{
		NodeId: nodeA, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 2, SnapshotChecksum: checksum,
	}
	committed, err := clientA.Commit(ctx, sourceTransition)
	if err != nil {
		t.Fatalf("source commit: %v", err)
	}
	requirePlayerSession(t, committed.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_COMMITTED, nodeB, 2)
	ordinaryTransition := &playerv1.PlayerSessionTransitionRequest{
		NodeId: nodeB, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 2, SnapshotChecksum: checksum,
		JoinIntent: playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_LOGIN,
	}
	if response, err := clientB.PrepareJoin(ctx, ordinaryTransition); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("ordinary LOGIN before Connection.send marker succeeded: %v, %v", response, err)
	}
	if response, err := clientB.MarkTransferSent(ctx, ordinaryTransition); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("target marked the source transfer packet sent: %v, %v", response, err)
	}
	sent, err := clientA.MarkTransferSent(ctx, sourceTransition)
	if err != nil || !sent.GetSession().GetTransferSent() {
		t.Fatalf("source MarkTransferSent = %v, %v", sent, err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		recovered, err := clientB.PrepareJoin(ctx, ordinaryTransition)
		if err != nil || !recovered.GetSession().GetTransferSent() || !recovered.GetRestoreRequired() || !bytes.Equal(recovered.GetSnapshot(), payload) {
			t.Fatalf("ordinary LOGIN recovery %d = %v, %v", attempt, recovered, err)
		}
	}
	committedJoin, err := clientB.PrepareJoin(ctx, targetTransition)
	if err != nil {
		t.Fatalf("target prepare join after commit: %v", err)
	}
	requirePlayerSession(t, committedJoin.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_COMMITTED, nodeB, 2)
	if !committedJoin.GetRestoreRequired() || !bytes.Equal(committedJoin.GetSnapshot(), payload) {
		t.Fatalf("commit discarded the target restore snapshot: restore=%t bytes=%d", committedJoin.GetRestoreRequired(), len(committedJoin.GetSnapshot()))
	}

	joined, err := clientB.JoinComplete(ctx, targetTransition)
	if err != nil {
		t.Fatalf("target join complete: %v", err)
	}
	requirePlayerSession(t, joined.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeB, 2)
	completedJoin, err := clientB.PrepareJoin(ctx, targetTransition)
	if err != nil {
		t.Fatalf("target prepare join after completion: %v", err)
	}
	requirePlayerSession(t, completedJoin.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeB, 2)
	if completedJoin.GetRestoreRequired() || len(completedJoin.GetSnapshot()) != 0 {
		t.Fatalf("completed join still requires restore: restore=%t bytes=%d", completedJoin.GetRestoreRequired(), len(completedJoin.GetSnapshot()))
	}

	current, err := clientA.Begin(ctx, begin)
	if err != nil {
		t.Fatalf("same-transfer begin after completion: %v", err)
	}
	requirePlayerSession(t, current.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeB, 2)
	staleBegin := &playerv1.PlayerSessionBeginRequest{
		NodeId: nodeA, PlayerUuid: playerUUID, ExpectedSessionEpoch: 1, TargetNodeId: nodeB,
		TransferId: "fedcba9876543210fedcba9876543210",
	}
	if response, err := clientA.Begin(ctx, staleBegin); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale source begin with a new transfer ID succeeded: %v, %v", response, err)
	}
	if response, err := clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: nodeA, PlayerUuid: playerUUID}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old source reacquired the transferred player: %v, %v", response, err)
	}
	reacquired, err := clientB.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: nodeB, PlayerUuid: playerUUID})
	if err != nil {
		t.Fatalf("same-owner target acquire: %v", err)
	}
	requirePlayerSession(t, reacquired.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeB, 2)

	if !coordinator.running() || !sidecarA.running() || !sidecarB.running() {
		t.Fatal("a player session authority process exited during the transfer")
	}
}

func requirePlayerSession(t *testing.T, actual *playerv1.PlayerSession, playerUUID string, state playerv1.PlayerSessionState, owner string, epoch uint64) {
	t.Helper()
	if actual == nil {
		t.Fatal("player session response has no session")
	}
	if actual.GetFormatVersion() != playerSessionTestFormatVersion || actual.GetPlayerUuid() != playerUUID ||
		actual.GetState() != state || actual.GetOwnerNodeId() != owner || actual.GetSessionEpoch() != epoch {
		t.Fatalf("unexpected player session: got %v, want format=%d player=%s state=%s owner=%q epoch=%d",
			actual, playerSessionTestFormatVersion, playerUUID, state, owner, epoch)
	}
}

func dialPlayerSessionService(t *testing.T, address string) playerv1.PlayerSessionServiceClient {
	t.Helper()
	messageLimit := session.MaxSnapshotBytes + 64<<10
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(messageLimit), grpc.MaxCallSendMsgSize(messageLimit)))
	if err != nil {
		t.Fatalf("dial %s: %v", address, err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return playerv1.NewPlayerSessionServiceClient(connection)
}
