package gametunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
)

func newTestTransport(t *testing.T, ctx context.Context, directory, name string) transport.Transport {
	t.Helper()
	node, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: filepath.Join(directory, name+".key"), ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func waitFor(t *testing.T, timeout time.Duration, label string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", label)
}

func startEchoBackend(t *testing.T) (string, *int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var accepted int32
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			accepted++
			go func() {
				defer connection.Close()
				_, _ = io.Copy(connection, connection)
			}()
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })
	return listener.Addr().String(), &accepted
}

func setStreamDeadline(stream transport.Stream, deadline time.Time) {
	if peerStream, ok := stream.(transport.PeerStream); ok {
		_ = peerStream.SetDeadline(deadline)
	}
}

func TestRegistryHeartbeatTTLRouteSwitchAndValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	nodeA := newTestTransport(t, ctx, directory, "node-a")
	nodeB := newTestTransport(t, ctx, directory, "node-b")
	now := time.Unix(1800000000000, 0).UTC()
	registry, err := NewRegistry(RegistryConfig{Nodes: map[string]NodePolicy{
		"node-a": {PeerID: nodeA.NodeID(), Unit: "main-region", Routes: []string{"main-region"}},
		"node-b": {PeerID: nodeB.NodeID(), Unit: "main-region", Routes: []string{"main-region"}},
	}, TTL: 5 * time.Second, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	request := Registration{ProtocolVersion: 1, NodeID: "node-a", Unit: "main-region",
		RouteIDs: []string{"main-region", "unknown-route"}, Ready: true, Sequence: 1, ObservedAtMillis: now.UnixMilli()}
	if ack := registry.HandleRegister(nodeB.NodeID(), request); ack.OK || ack.Reason != "node_peer_mismatch" {
		t.Fatalf("peer mismatch ack = %+v", ack)
	}
	missing := request
	missing.NodeID = "unknown"
	if ack := registry.HandleRegister(nodeA.NodeID(), missing); ack.OK || ack.Reason != "unknown_node" {
		t.Fatalf("unknown node ack = %+v", ack)
	}
	wrongUnit := request
	wrongUnit.Unit = "other-unit"
	if ack := registry.HandleRegister(nodeA.NodeID(), wrongUnit); ack.OK || ack.Reason != "unit_mismatch" {
		t.Fatalf("unit mismatch ack = %+v", ack)
	}
	badProtocol := request
	badProtocol.ProtocolVersion = 2
	if ack := registry.HandleRegister(nodeA.NodeID(), badProtocol); ack.OK || ack.Reason != "protocol_version" {
		t.Fatalf("protocol mismatch ack = %+v", ack)
	}
	ack := registry.HandleRegister(nodeA.NodeID(), request)
	if !ack.OK || len(ack.AcceptedRouteIDs) != 1 || ack.AcceptedRouteIDs[0] != "main-region" {
		t.Fatalf("register ack = %+v", ack)
	}
	state, ok := registry.ReadyNode("main-region")
	if !ok || state.NodeID != "node-a" || !state.Ready || state.Sequence != 1 {
		t.Fatalf("ready node = %+v, %v", state, ok)
	}
	stale := request
	stale.Ready = false
	if ack := registry.HandleRegister(nodeA.NodeID(), stale); ack.OK || ack.Reason != "stale_sequence" {
		t.Fatalf("stale sequence ack = %+v", ack)
	}
	notReady := request
	notReady.Sequence = 2
	notReady.Ready = false
	if ack := registry.HandleRegister(nodeA.NodeID(), notReady); !ack.OK {
		t.Fatalf("not-ready heartbeat ack = %+v", ack)
	}
	if _, ok := registry.ReadyNode("main-region"); ok {
		t.Fatal("not-ready node was still returned")
	}
	now = now.Add(6 * time.Second)
	if _, ok := registry.Node("node-a"); ok {
		t.Fatal("expired node state was still fresh")
	}
	if _, ok := registry.ReadyNode("main-region"); ok {
		t.Fatal("expired node was still ready")
	}
	requestB := request
	requestB.NodeID = "node-b"
	if ack := registry.HandleRegister(nodeB.NodeID(), requestB); !ack.OK {
		t.Fatalf("node-b register ack = %+v", ack)
	}
	state, ok = registry.ReadyNode("main-region")
	if !ok || state.NodeID != "node-b" {
		t.Fatalf("route switch ready node = %+v, %v", state, ok)
	}
}

func TestNodeProxiesToLoopbackBackendAndAudit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	ingress := newTestTransport(t, ctx, directory, "ingress")
	nodeTransport := newTestTransport(t, ctx, directory, "node-b")
	backend, _ := startEchoBackend(t)
	var mu sync.Mutex
	events := make([]AuditEvent, 0)
	node, err := NewNode(NodeConfig{NodeID: "node-b", Unit: "main-region", Routes: map[string]string{"main-region": backend},
		AllowedIngressPeers: map[string]struct{}{ingress.NodeID(): {}}, HeaderTimeout: 3 * time.Second, DialTimeout: 3 * time.Second,
		Audit: func(event AuditEvent) { mu.Lock(); events = append(events, event); mu.Unlock() }})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Register(nodeTransport); err != nil {
		t.Fatal(err)
	}
	stream, err := OpenDataStream(ctx, ingress, nodeTransport.ListenAddresses()[0], DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: "conn-1", ObservedAtMillis: time.Now().UnixMilli()})
	if err != nil {
		t.Fatal(err)
	}
	setStreamDeadline(stream, time.Now().Add(5*time.Second))
	payload := []byte("hello-game-tunnel")
	if _, err := stream.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	response, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(response, payload) {
		t.Fatalf("echo = %q, want %q", response, payload)
	}
	_ = stream.Close()
	waitFor(t, 5*time.Second, "audit close", func() bool {
		mu.Lock()
		defer mu.Unlock()
		for _, event := range events {
			if event.Phase == "close" {
				return true
			}
		}
		return false
	})
	mu.Lock()
	defer mu.Unlock()
	var closed *AuditEvent
	for index := range events {
		if events[index].Phase == "close" {
			closed = &events[index]
		}
	}
	if closed == nil || closed.BytesClientToBackend != int64(len(payload)) || closed.BytesBackendToClient != int64(len(payload)) {
		t.Fatalf("audit close = %+v", closed)
	}
	if closed.PeerID != ingress.NodeID() || closed.RouteID != "main-region" || closed.ConnectionID != "conn-1" {
		t.Fatalf("audit binding = %+v", closed)
	}
}

func TestNodeRejectsUnauthorizedPeersAndBadHeaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	ingress := newTestTransport(t, ctx, directory, "ingress")
	unauthorized := newTestTransport(t, ctx, directory, "unauthorized")
	nodeTransport := newTestTransport(t, ctx, directory, "node-b")
	backend, _ := startEchoBackend(t)
	var mu sync.Mutex
	events := make([]AuditEvent, 0)
	record := func(event AuditEvent) { mu.Lock(); events = append(events, event); mu.Unlock() }
	node, err := NewNode(NodeConfig{NodeID: "node-b", Unit: "main-region", Routes: map[string]string{"main-region": backend},
		AllowedIngressPeers: map[string]struct{}{ingress.NodeID(): {}}, HeaderTimeout: 500 * time.Millisecond, DialTimeout: time.Second, Audit: record})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Register(nodeTransport); err != nil {
		t.Fatal(err)
	}
	address := nodeTransport.ListenAddresses()[0]
	attempt := func(label string, sender transport.Transport, header DataHeader) {
		t.Helper()
		stream, err := OpenDataStream(ctx, sender, address, header)
		if err != nil {
			t.Fatalf("%s: open: %v", label, err)
		}
		setStreamDeadline(stream, time.Now().Add(2*time.Second))
		_, _ = stream.Write([]byte("payload"))
		buffer := make([]byte, 1)
		if _, err := stream.Read(buffer); err == nil {
			t.Fatalf("%s: rejected stream returned data", label)
		}
		_ = stream.Close()
	}
	attempt("unauthorized peer", unauthorized, DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: "conn-peer", ObservedAtMillis: time.Now().UnixMilli()})
	attempt("wrong node", ingress, DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-x", ConnectionID: "conn-node", ObservedAtMillis: time.Now().UnixMilli()})
	attempt("wrong route", ingress, DataHeader{ProtocolVersion: 1, RouteID: "other", NodeID: "node-b", ConnectionID: "conn-route", ObservedAtMillis: time.Now().UnixMilli()})
	attempt("missing observed_at", ingress, DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: "conn-time-zero"})
	attempt("future observed_at", ingress, DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: "conn-time-future", ObservedAtMillis: time.Now().Add(time.Minute).UnixMilli()})
	attempt("stale observed_at", ingress, DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: "conn-time-stale", ObservedAtMillis: time.Now().Add(-10 * time.Minute).UnixMilli()})
	stream, err := ingress.OpenStream(ctx, address, DataProtocol)
	if err != nil {
		t.Fatal(err)
	}
	setStreamDeadline(stream, time.Now().Add(2*time.Second))
	oversized := append(bytes.Repeat([]byte("a"), MaxDataHeaderBytes+16), '\n')
	_, _ = stream.Write(oversized)
	_, _ = stream.Read(make([]byte, 1))
	_ = stream.Close()
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	defer mu.Unlock()
	phases := make([]string, 0, len(events))
	for _, event := range events {
		phases = append(phases, event.Phase)
	}
	joined := strings.Join(phases, ",")
	if !strings.Contains(joined, "rejected_peer") || !strings.Contains(joined, "rejected_header") || !strings.Contains(joined, "rejected_route") {
		t.Fatalf("audit phases = %s", joined)
	}
	if strings.Contains(joined, "dial_failed") || strings.Contains(joined, "open") {
		t.Fatalf("rejected streams reached backend: %s", joined)
	}
}

func TestControlLoopHeartbeatsAndReadiness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	ingress := newTestTransport(t, ctx, directory, "ingress")
	nodeTransport := newTestTransport(t, ctx, directory, "node-b")
	now := time.Unix(1800000000000, 0).UTC()
	registry, err := NewRegistry(RegistryConfig{Nodes: map[string]NodePolicy{
		"node-b": {PeerID: nodeTransport.NodeID(), Unit: "main-region", Routes: []string{"main-region"}},
	}, TTL: 5 * time.Second, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	controlCtx, controlCancel := context.WithCancel(ctx)
	defer controlCancel()
	go func() { _ = ServeControl(controlCtx, ingress, registry) }()
	var mu sync.Mutex
	ready := true
	readyFunc := func() bool { mu.Lock(); defer mu.Unlock(); return ready }
	loopCtx, loopCancel := context.WithCancel(ctx)
	defer loopCancel()
	go func() {
		_ = RegisterLoop(loopCtx, nodeTransport, ingress.ListenAddresses()[0], ControlConfig{
			NodeID: "node-b", Unit: "main-region", RouteIDs: []string{"main-region"}, Ready: readyFunc,
			Heartbeat: 50 * time.Millisecond, Backoff: 50 * time.Millisecond,
			Addresses: func() []string { return nodeTransport.ListenAddresses() }, Logf: func(string, ...any) {},
		})
	}()
	waitFor(t, 5*time.Second, "ready registration", func() bool {
		state, ok := registry.ReadyNode("main-region")
		return ok && state.NodeID == "node-b"
	})
	mu.Lock()
	ready = false
	mu.Unlock()
	waitFor(t, 5*time.Second, "not-ready heartbeat", func() bool {
		_, ok := registry.ReadyNode("main-region")
		return !ok
	})
	state, ok := registry.Node("node-b")
	if !ok || state.Ready || state.Sequence < 2 {
		t.Fatalf("final state = %+v, %v", state, ok)
	}
}

func TestReadReadinessFileFailClosed(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "ready.json")
	now := time.Unix(1800000000000, 0).UTC()
	write := func(value any) {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(ReadinessFile{Ready: true, NodeID: "node-b", Unit: "main-region", ObservedAtMillis: now.Add(-time.Second).UnixMilli()})
	if ready, _ := ReadReadinessFile(path, "node-b", "main-region", 5*time.Second, now); !ready {
		t.Fatal("fresh matching ready file was rejected")
	}
	if ready, _ := ReadReadinessFile(path, "node-a", "main-region", 5*time.Second, now); ready {
		t.Fatal("node mismatch was accepted")
	}
	if ready, _ := ReadReadinessFile(path, "node-b", "other-unit", 5*time.Second, now); ready {
		t.Fatal("unit mismatch was accepted")
	}
	if ready, _ := ReadReadinessFile(path, "node-b", "main-region", 500*time.Millisecond, now); ready {
		t.Fatal("stale readiness file was accepted")
	}
	write(ReadinessFile{Ready: false, NodeID: "node-b", Unit: "main-region", ObservedAtMillis: now.UnixMilli()})
	if ready, _ := ReadReadinessFile(path, "node-b", "main-region", 5*time.Second, now); ready {
		t.Fatal("not-ready file was accepted")
	}
	write(ReadinessFile{Ready: true, NodeID: "node-b", Unit: "main-region", ObservedAtMillis: now.Add(time.Minute).UnixMilli()})
	if ready, _ := ReadReadinessFile(path, "node-b", "main-region", 5*time.Second, now); ready {
		t.Fatal("future observed_at was accepted")
	}
	write(ReadinessFile{Ready: true, NodeID: "", Unit: "main-region", ObservedAtMillis: now.UnixMilli()})
	if ready, _ := ReadReadinessFile(path, "node-b", "main-region", 5*time.Second, now); ready {
		t.Fatal("missing node_id was accepted")
	}
	write(ReadinessFile{Ready: true, NodeID: "", Unit: "", ObservedAtMillis: now.UnixMilli()})
	if ready, _ := ReadReadinessFile(path, "", "", 5*time.Second, now); ready {
		t.Fatal("empty expected identity was accepted")
	}
	write(ReadinessFile{Ready: true, NodeID: "node-b", Unit: "", ObservedAtMillis: now.UnixMilli()})
	if ready, _ := ReadReadinessFile(path, "node-b", "main-region", 5*time.Second, now); ready {
		t.Fatal("missing unit was accepted")
	}
	if ready, _ := ReadReadinessFile(filepath.Join(directory, "missing.json"), "node-b", "main-region", 5*time.Second, now); ready {
		t.Fatal("missing readiness file was accepted")
	}
	if err := os.WriteFile(path, []byte("not-json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ready, _ := ReadReadinessFile(path, "node-b", "main-region", 5*time.Second, now); ready {
		t.Fatal("malformed readiness file was accepted")
	}
}

func TestDataStreamThroughStaticRelay(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	nodeIdentity, err := transport.LoadOrCreateIdentity(filepath.Join(directory, "node.key"))
	if err != nil {
		t.Fatal(err)
	}
	nodeID, err := transport.NodeIDFromIdentity(nodeIdentity)
	if err != nil {
		t.Fatal(err)
	}
	ingressIdentity, err := transport.LoadOrCreateIdentity(filepath.Join(directory, "ingress.key"))
	if err != nil {
		t.Fatal(err)
	}
	ingressID, err := transport.NodeIDFromIdentity(ingressIdentity)
	if err != nil {
		t.Fatal(err)
	}
	relay, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:    filepath.Join(directory, "relay.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true, RelayService: true, AllowedPeers: []string{nodeID, ingressID},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = relay.Close() })
	relayAddress := relay.ListenAddresses()[0]
	nodeTransport, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:    filepath.Join(directory, "node.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:    []string{relayAddress}, ForcePrivate: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = nodeTransport.Close() })
	relayCtx, relayCancel := context.WithTimeout(ctx, 15*time.Second)
	nodeRelayAddress, err := nodeTransport.WaitForRelayAddress(relayCtx)
	relayCancel()
	if err != nil {
		t.Fatalf("node relay address: %v", err)
	}
	ingress := newTestTransport(t, ctx, directory, "ingress")
	backend, _ := startEchoBackend(t)
	node, err := NewNode(NodeConfig{NodeID: "node-b", Unit: "main-region", Routes: map[string]string{"main-region": backend},
		AllowedIngressPeers: map[string]struct{}{ingress.NodeID(): {}}, HeaderTimeout: 3 * time.Second, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Register(nodeTransport); err != nil {
		t.Fatal(err)
	}
	stream, err := OpenDataStream(ctx, ingress, nodeRelayAddress, DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: "conn-relay", ObservedAtMillis: time.Now().UnixMilli()})
	if err != nil {
		t.Fatalf("open relayed data stream: %v", err)
	}
	setStreamDeadline(stream, time.Now().Add(8*time.Second))
	payload := []byte("relayed-game-tunnel")
	if _, err := stream.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	response, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(response, payload) {
		t.Fatalf("relayed echo = %q, want %q", response, payload)
	}
	_ = stream.Close()
}
