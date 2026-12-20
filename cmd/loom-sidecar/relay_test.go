package main

import (
	"context"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
)

// TestRelayedCoordinatorSidecarProcesses verifies Loom's own P2P data plane:
// a sidecar uses the coordinator's static-relay circuit address as --authority,
// the coordinator advertises only an unreachable direct address plus the relay
// circuit address, and the relay allowlist admits only node-a (not node-b).
func TestRelayedCoordinatorSidecarProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process relay integration test in short mode")
	}
	directory := t.TempDir()
	binaries := t.TempDir()
	coordinatorBinary := buildCommand(t, binaries, "./cmd/loom-coordinator", "loom-coordinator")
	sidecarBinary := buildCommand(t, binaries, "./cmd/loom-sidecar", "loom-sidecar")
	relayBinary := buildCommand(t, binaries, "./cmd/loom-transport", "loom-transport")

	coordinatorKey := filepath.Join(directory, "coordinator.key")
	nodeAKey := filepath.Join(directory, "node-a.key")
	nodeBKey := filepath.Join(directory, "node-b.key")
	relayKey := filepath.Join(directory, "relay.key")
	coordinatorID := newPeerIdentity(t, coordinatorKey)
	nodeAID := newPeerIdentity(t, nodeAKey)
	nodeBID := newPeerIdentity(t, nodeBKey)
	relayID := newPeerIdentity(t, relayKey)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	relay := startCommand(t, relayBinary, "relay",
		"--identity", relayKey,
		"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		"--allow-peer", coordinatorID,
		"--allow-peer", nodeAID,
	)
	var relayInfo struct {
		NodeID          string   `json:"node_id"`
		ListenAddresses []string `json:"listen_addresses"`
	}
	relay.readStartup(t, &relayInfo)
	if relayInfo.NodeID != relayID || len(relayInfo.ListenAddresses) != 1 {
		t.Fatalf("unexpected relay startup: %+v", relayInfo)
	}
	relayAddress := relayInfo.ListenAddresses[0]
	if !strings.HasSuffix(relayAddress, "/p2p/"+relayID) {
		t.Fatalf("relay address %q does not include its peer ID", relayAddress)
	}
	relayCircuitSuffix := "/p2p-circuit/p2p/"

	coordinator := startCommand(t, coordinatorBinary, "serve-region-authority",
		"--store", filepath.Join(directory, "authority-store"),
		"--identity", coordinatorKey,
		"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		// The only advertised direct address is TEST-NET-1 and unreachable, so
		// the sidecar must use the relay circuit path.
		"--advertise", "/ip4/192.0.2.1/udp/9/quic-v1",
		"--relay", relayAddress,
		"--hole-punch",
		"--wait-for-relay", "30s",
		"--allow-worker", "node-a="+nodeAID,
		"--allow-worker", "node-b="+nodeBID,
	)
	var coordinatorInfo struct {
		NodeID          string   `json:"node_id"`
		ListenAddresses []string `json:"listen_addresses"`
		RelayAddress    string   `json:"relay_address"`
	}
	coordinator.readStartup(t, &coordinatorInfo)
	wantCoordinatorCircuit := relayAddress + relayCircuitSuffix + coordinatorID
	if coordinatorInfo.NodeID != coordinatorID || coordinatorInfo.RelayAddress != wantCoordinatorCircuit {
		t.Fatalf("unexpected coordinator startup: %+v (want relay %q)", coordinatorInfo, wantCoordinatorCircuit)
	}
	if !containsString(coordinatorInfo.ListenAddresses, wantCoordinatorCircuit) {
		t.Fatalf("coordinator listen addresses %v omit the circuit address %q", coordinatorInfo.ListenAddresses, wantCoordinatorCircuit)
	}

	sidecarA := startCommand(t, sidecarBinary,
		"--identity", nodeAKey,
		"--node-id", "node-a",
		"--authority", coordinatorInfo.RelayAddress,
		"--relay", relayAddress,
		"--hole-punch",
		"--wait-for-relay", "30s",
		"--authority-timeout", "30s",
		"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		"--grpc", "127.0.0.1:0",
	)
	var sidecarAInfo struct {
		NodeID             string   `json:"node_id"`
		GRPCAddress        string   `json:"grpc_address"`
		ListenAddresses    []string `json:"listen_addresses"`
		RelayAddress       string   `json:"relay_address"`
		AuthorityTimeoutMS int64    `json:"authority_timeout_ms"`
	}
	sidecarA.readStartup(t, &sidecarAInfo)
	wantSidecarACircuit := relayAddress + relayCircuitSuffix + nodeAID
	if sidecarAInfo.NodeID != nodeAID || sidecarAInfo.RelayAddress != wantSidecarACircuit {
		t.Fatalf("unexpected node-a sidecar startup: %+v (want relay %q)", sidecarAInfo, wantSidecarACircuit)
	}
	if sidecarAInfo.AuthorityTimeoutMS != 30000 {
		t.Fatalf("sidecar authority_timeout_ms = %d, want 30000", sidecarAInfo.AuthorityTimeoutMS)
	}
	clientA := dialRegionService(t, sidecarAInfo.GRPCAddress)
	lease, err := clientA.Acquire(ctx, &regionv1.AcquireRequest{
		NodeId: "node-a", Region: &regionv1.Region{World: "minecraft:overworld", X: 12, Z: -34},
		LeaseDurationMs: 30000,
	})
	if err != nil {
		t.Fatalf("Acquire through coordinator relay circuit: %v", err)
	}
	if lease.GetOwner() != "node-a" || lease.GetEpoch() != 1 || lease.GetState() != "leader" {
		t.Fatalf("unexpected relayed Acquire response: %+v", lease)
	}

	// node-b is allowlisted by the coordinator but excluded from the relay ACL.
	// Its authority Dial is lazy, so startup succeeds; the RPC must fail because
	// the relay refuses to connect it and no direct coordinator address is
	// advertised.
	sidecarB := startCommand(t, sidecarBinary,
		"--identity", nodeBKey,
		"--node-id", "node-b",
		"--authority", coordinatorInfo.RelayAddress,
		"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		"--grpc", "127.0.0.1:0",
	)
	var sidecarBInfo struct {
		GRPCAddress        string `json:"grpc_address"`
		AuthorityTimeoutMS int64  `json:"authority_timeout_ms"`
	}
	sidecarB.readStartup(t, &sidecarBInfo)
	if sidecarBInfo.AuthorityTimeoutMS != 30000 {
		t.Fatalf("sidecar default authority_timeout_ms = %d, want 30000", sidecarBInfo.AuthorityTimeoutMS)
	}
	clientB := dialRegionService(t, sidecarBInfo.GRPCAddress)
	rpcCtx, rpcCancel := context.WithTimeout(ctx, 5*time.Second)
	defer rpcCancel()
	if leaseB, err := clientB.Acquire(rpcCtx, &regionv1.AcquireRequest{
		NodeId: "node-b", Region: &regionv1.Region{World: "minecraft:overworld", X: 12, Z: -34},
		LeaseDurationMs: 30000,
	}); err == nil {
		t.Fatalf("relay ACL admitted node-b: %+v", leaseB)
	}
	coordinator.stop(t)
	sidecarA.stop(t)
	sidecarB.stop(t)
	requireNoPrivateLog(t, "coordinator stderr", coordinator.stderr.String())
	requireNoPrivateLog(t, "sidecar-a stderr", sidecarA.stderr.String())
	requireNoPrivateLog(t, "sidecar-b stderr", sidecarB.stderr.String())
	if !strings.Contains(sidecarA.stderr.String(), "authority timeout: 30s") {
		t.Fatalf("sidecar-a stderr missing configured authority timeout: %q", sidecarA.stderr.String())
	}
	if strings.Contains(sidecarA.stderr.String(), "WARNING") {
		t.Fatalf("sidecar-a unexpectedly warned about the 30s timeout: %q", sidecarA.stderr.String())
	}
}

func requireNoPrivateLog(t *testing.T, label, text string) {
	t.Helper()
	for _, value := range []string{"/ip4/", "/ip6/", "/udp/", "/tcp/", "/dns4/", "/dns6/", "p2p-circuit"} {
		if strings.Contains(text, value) {
			t.Fatalf("%s leaked multiaddr component %q: %q", label, value, text)
		}
	}
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`\b10\.\d+\.\d+\.\d+\b`),
		regexp.MustCompile(`\b192\.168\.\d+\.\d+\b`),
		regexp.MustCompile(`\b172\.(1[6-9]|2[0-9]|3[01])\.\d+\.\d+\b`),
		regexp.MustCompile(`\b127\.\d+\.\d+\.\d+\b`),
	}
	for _, pattern := range patterns {
		if pattern.MatchString(text) {
			t.Fatalf("%s leaked private/loopback IPv4 (%s): %q", label, pattern.String(), text)
		}
	}
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}
