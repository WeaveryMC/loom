package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
)

func TestPlayerSessionRestartRecoveryProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process restart recovery test in short mode")
	}
	for _, target := range []string{"coordinator", "sidecar-b"} {
		t.Run(target, func(t *testing.T) {
			testPlayerSessionRestartRecovery(t, target)
		})
	}
}

func testPlayerSessionRestartRecovery(t *testing.T, restartTarget string) {
	directory := t.TempDir()
	binaries := t.TempDir()
	coordinatorBinary := buildCommand(t, binaries, "./cmd/loom-coordinator", "loom-coordinator")
	sidecarBinary := buildCommand(t, binaries, "./cmd/loom-sidecar", "loom-sidecar")

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	nodeA, nodeB := "restart-source-"+suffix, "restart-target-"+suffix
	peerA := newPeerIdentity(t, filepath.Join(directory, "source.key"))
	peerB := newPeerIdentity(t, filepath.Join(directory, "target.key"))
	peerCoordinator := newPeerIdentity(t, filepath.Join(directory, "coordinator.key"))
	coordinatorListen := fmt.Sprintf("/ip4/127.0.0.1/udp/%d/quic-v1", unusedUDPPort(t))
	coordinatorAddress := coordinatorListen + "/p2p/" + peerCoordinator
	sidecarBAddress := unusedTCPAddress(t)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	metadataPath := writeCoordinatorMetadata(t, directory)
	type startupInfo struct {
		NodeID          string   `json:"node_id"`
		GRPCAddress     string   `json:"grpc_address"`
		ListenAddresses []string `json:"listen_addresses"`
	}
	startCoordinator := func() *childProcess {
		t.Helper()
		process := startCommand(t, coordinatorBinary,
			"serve-region-authority",
			"--store", filepath.Join(directory, "region-authority-store"),
			"--player-session-store", filepath.Join(directory, "player-session-store"),
			"--coordinator-metadata", metadataPath,
			"--identity", filepath.Join(directory, "coordinator.key"),
			"--listen", coordinatorListen,
			"--allow-worker", nodeA+"="+peerA,
			"--allow-worker", nodeB+"="+peerB,
		)
		var info startupInfo
		process.readStartup(t, &info)
		if info.NodeID != peerCoordinator || len(info.ListenAddresses) != 1 || info.ListenAddresses[0] != coordinatorAddress {
			t.Fatalf("coordinator restart changed identity or address: got %+v, want peer=%q address=%q", info, peerCoordinator, coordinatorAddress)
		}
		return process
	}
	coordinator := startCoordinator()

	startSidecar := func(nodeID, identity, wantPeer, grpcAddress string) (*childProcess, string) {
		t.Helper()
		process := startCommand(t, sidecarBinary,
			"--identity", identity,
			"--node-id", nodeID,
			"--authority", coordinatorAddress,
			"--player-sessions",
			"--grpc", grpcAddress,
			"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		)
		var info startupInfo
		process.readStartup(t, &info)
		if info.NodeID != wantPeer {
			t.Fatalf("%s restart changed worker identity: got %q, want %q", nodeID, info.NodeID, wantPeer)
		}
		if grpcAddress != "127.0.0.1:0" && info.GRPCAddress != grpcAddress {
			t.Fatalf("%s restart changed loopback gRPC address: got %q, want %q", nodeID, info.GRPCAddress, grpcAddress)
		}
		return process, info.GRPCAddress
	}
	sidecarA, addressA := startSidecar(nodeA, filepath.Join(directory, "source.key"), peerA, "127.0.0.1:0")
	startSidecarB := func() *childProcess {
		t.Helper()
		process, _ := startSidecar(nodeB, filepath.Join(directory, "target.key"), peerB, sidecarBAddress)
		return process
	}
	sidecarB := startSidecarB()
	clientA := dialPlayerSessionService(t, addressA)
	clientB := dialPlayerSessionService(t, sidecarBAddress)

	restart := func() {}
	switch restartTarget {
	case "coordinator":
		restart = func() {
			coordinator.stop(t)
			coordinator = startCoordinator()
		}
	case "sidecar-b":
		restart = func() {
			sidecarB.stop(t)
			sidecarB = startSidecarB()
		}
	default:
		t.Fatalf("unknown restart target %q", restartTarget)
	}

	playerUUID := "01234567-89ab-4def-8123-456789abcdef"
	transferID := "0123456789abcdef0123456789abcdef"
	if _, err := clientA.Acquire(ctx, &playerv1.PlayerSessionAcquireRequest{NodeId: nodeA, PlayerUuid: playerUUID}); err != nil {
		t.Fatalf("source acquire: %v", err)
	}
	if _, err := clientA.Begin(ctx, &playerv1.PlayerSessionBeginRequest{
		NodeId: nodeA, PlayerUuid: playerUUID, ExpectedSessionEpoch: 1, TargetNodeId: nodeB, TransferId: transferID,
	}); err != nil {
		t.Fatalf("source begin: %v", err)
	}
	payload := []byte("snapshot retained across control-plane restart")
	digest := sha256.Sum256(payload)
	checksum := hex.EncodeToString(digest[:])
	if _, err := clientA.Seal(ctx, &playerv1.PlayerSessionSealRequest{
		NodeId: nodeA, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 1,
		Snapshot: payload, SnapshotChecksum: checksum,
	}); err != nil {
		t.Fatalf("source seal: %v", err)
	}
	targetTransition := &playerv1.PlayerSessionTransitionRequest{
		NodeId: nodeB, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 2, SnapshotChecksum: checksum,
	}
	if _, err := clientB.TargetReady(ctx, targetTransition); err != nil {
		t.Fatalf("target ready: %v", err)
	}
	sourceTransition := &playerv1.PlayerSessionTransitionRequest{
		NodeId: nodeA, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 2, SnapshotChecksum: checksum,
	}
	if _, err := clientA.Commit(ctx, sourceTransition); err != nil {
		t.Fatalf("source commit: %v", err)
	}
	sent, err := clientA.MarkTransferSent(ctx, sourceTransition)
	if err != nil {
		t.Fatalf("source transfer-sent marker: %v", err)
	}
	requirePlayerSession(t, sent.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_COMMITTED, nodeB, 2)
	if !sent.GetSession().GetTransferSent() {
		t.Fatal("restart window did not durably record transfer_sent")
	}
	ordinaryLogin := &playerv1.PlayerSessionTransitionRequest{
		NodeId: nodeB, PlayerUuid: playerUUID, TransferId: transferID, ExpectedSessionEpoch: 2, SnapshotChecksum: checksum,
		JoinIntent: playerv1.PlayerSessionJoinIntent_PLAYER_SESSION_JOIN_INTENT_LOGIN,
	}

	// COMMITTED + transfer_sent is the post-source-release, pre-admission window.
	restart()
	prepareJoinAfterRestart(t, ctx, clientB, ordinaryLogin,
		playerv1.PlayerSessionState_PLAYER_SESSION_STATE_COMMITTED, nodeB, payload, true)
	joined, err := clientB.JoinComplete(ctx, targetTransition)
	if err != nil {
		t.Fatalf("target join complete after %s restart: %v", restartTarget, err)
	}
	requirePlayerSession(t, joined.GetSession(), playerUUID, playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeB, 2)

	// Once JoinComplete is durable, ordinary LOGIN must never replay the snapshot.
	restart()
	for attempt := 0; attempt < 2; attempt++ {
		prepareJoinAfterRestart(t, ctx, clientB, ordinaryLogin,
			playerv1.PlayerSessionState_PLAYER_SESSION_STATE_ACTIVE, nodeB, nil, false)
	}
	if !coordinator.running() || !sidecarA.running() || !sidecarB.running() {
		t.Fatal("a process exited during restart recovery")
	}
}

func prepareJoinAfterRestart(t *testing.T, ctx context.Context, client playerv1.PlayerSessionServiceClient,
	request *playerv1.PlayerSessionTransitionRequest, wantState playerv1.PlayerSessionState, wantOwner string,
	wantSnapshot []byte, wantRestore bool) {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	var lastErr error
	for {
		attemptCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		response, err := client.PrepareJoin(attemptCtx, request)
		cancel()
		if err == nil {
			requirePlayerSession(t, response.GetSession(), request.GetPlayerUuid(), wantState, wantOwner, request.GetExpectedSessionEpoch())
			if response.GetRestoreRequired() != wantRestore {
				t.Fatalf("LOGIN restore=%t, want %t; response=%v", response.GetRestoreRequired(), wantRestore, response)
			}
			if wantRestore && !bytes.Equal(response.GetSnapshot(), wantSnapshot) {
				t.Fatalf("LOGIN snapshot changed after restart: got %x, want %x", response.GetSnapshot(), wantSnapshot)
			}
			if !wantRestore && len(response.GetSnapshot()) != 0 {
				t.Fatalf("ACTIVE LOGIN replayed %d snapshot bytes", len(response.GetSnapshot()))
			}
			return
		}
		lastErr = err
		if time.Now().After(deadline) {
			t.Fatalf("control plane did not reconnect after restart: %v", lastErr)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("control-plane reconnect deadline: %v (last RPC error: %v)", ctx.Err(), lastErr)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func unusedTCPAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func unusedUDPPort(t *testing.T) int {
	t.Helper()
	listener, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.LocalAddr().(*net.UDPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}
