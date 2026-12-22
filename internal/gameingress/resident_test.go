package gameingress

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/WeaveryMC/loom/internal/placementpublish"
	"github.com/WeaveryMC/loom/internal/transport"
)

const testResidentKeyID = "resident-test"

func makePlacementView(owner string, observedAt time.Time, staleMillis int64) ingress.PlacementView {
	view := ingress.PlacementView{
		SchemaVersion:    ingress.PlacementViewSchemaVersion,
		Revision:         "rev-" + owner,
		ObservedAtMillis: observedAt.UnixMilli(),
		StaleMillis:      staleMillis,
		Units: []ingress.UnitFootprint{{
			Unit: "main-region", World: "minecraft:overworld", MainX: 100, MainZ: 100,
		}},
	}
	for dx := -1; dx <= 1; dx++ {
		for dz := -1; dz <= 1; dz++ {
			view.Placements = append(view.Placements, ingress.PlacementRecord{
				World: "minecraft:overworld", X: 100 + dx, Z: 100 + dz,
				OwnerNodeID: owner, Generation: 1, State: "active",
			})
		}
	}
	return view
}

func newResidentHarness(t *testing.T, nodeNames []string, requireSignature bool) (*testHarness, transport.Transport, ed25519.PrivateKey, string) {
	t.Helper()
	dir := t.TempDir()
	nodes := make(map[string]transport.Transport, len(nodeNames))
	for _, name := range nodeNames {
		nodes[name] = newTestTransport(t, dir, "node-"+name)
	}
	resident := newTestTransport(t, dir, "resident")
	ingressNode := newTestTransport(t, dir, "ingress")
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519 key: %v", err)
	}
	options := Options{
		Routes:                []Route{{ID: "main-region", ListenAddr: "127.0.0.1:0"}},
		Nodes:                 make(map[string]string, len(nodes)),
		ResidentPeer:          resident.NodeID(),
		ResidentKeys:          map[string]ed25519.PublicKey{testResidentKeyID: publicKey},
		ResidentAllowUnsigned: !requireSignature,
		ResidentStateDir:      filepath.Join(dir, "placement-state"),
		Logger:                log.New(io.Discard, "", 0),
	}
	for name, node := range nodes {
		options.Nodes[name] = node.NodeID()
	}
	server, err := NewServer(ingressNode, options)
	if err != nil {
		t.Fatalf("new resident server: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := server.Start(ctx); err != nil {
		t.Fatalf("start resident server: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		server.Close()
	})
	statuses := server.RouteStatuses()
	if len(statuses) != 1 {
		t.Fatalf("route statuses: %+v", statuses)
	}
	harness := &testHarness{
		t: t, dir: dir, server: server, ingress: ingressNode, nodes: nodes,
		routeAddr:   statuses[0].ListenAddress,
		ingressAddr: peerAddress(t, ingressNode), ingressPeerID: ingressNode.NodeID(),
	}
	return harness, resident, privateKey, testResidentKeyID
}

func openResidentStream(t *testing.T, harness *testHarness, resident transport.Transport) transport.Stream {
	t.Helper()
	stream, err := resident.OpenStream(context.Background(), harness.ingressAddr, placementpublish.Protocol)
	if err != nil {
		t.Fatalf("open resident placement stream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream
}

func sendResidentSnapshot(t *testing.T, stream transport.Stream, resident transport.Transport, privateKey ed25519.PrivateKey, keyID string, sequence uint64, owner string, ttl time.Duration, sign bool) {
	t.Helper()
	snapshot := placementpublish.Snapshot{
		ProtocolVersion: placementpublish.ProtocolVersion,
		Sequence:        sequence,
		ResidentPeer:    resident.NodeID(),
		IssuedAtMillis:  time.Now().UnixMilli(),
		TTLMillis:       ttl.Milliseconds(),
		PlacementView:   makePlacementView(owner, time.Now(), 60000),
	}
	if sign {
		if err := placementpublish.Sign(&snapshot, privateKey, keyID); err != nil {
			t.Fatalf("sign resident snapshot: %v", err)
		}
	}
	if err := placementpublish.WriteSnapshot(stream, snapshot); err != nil {
		t.Fatalf("write resident snapshot: %v", err)
	}
}

func waitForResidentSnapshot(t *testing.T, harness *testHarness, sequence uint64) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		resident := harness.server.resident
		resident.mu.Lock()
		matched := resident.hasSnapshot && resident.snapshot.Sequence == sequence
		resident.mu.Unlock()
		if matched {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for resident snapshot sequence %d", sequence)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitForResidentUnavailable(t *testing.T, harness *testHarness) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		resident := harness.server.resident
		resident.mu.Lock()
		unavailable := !resident.hasSnapshot || !resident.active
		resident.mu.Unlock()
		if unavailable {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for resident placement to become unavailable")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestResidentPlacementReceiverSequencePersistenceAndFailClosed(t *testing.T) {
	harness, resident, privateKey, keyID := newResidentHarness(t, []string{"node-a"}, true)
	backend := startEchoBackend(t, "", "")
	installTestNodeHandler(t, harness, "node-a", backend, "main-region", nil, nil)
	control := harness.openControl("node-a")
	if ack := control.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("node registration rejected: %+v", ack)
	}
	stream := openResidentStream(t, harness, resident)
	sendResidentSnapshot(t, stream, resident, privateKey, keyID, 1, "node-a", 15*time.Second, true)
	waitForResidentSnapshot(t, harness, 1)
	client := dialRoute(t, harness)
	if _, err := io.WriteString(client, "ok"); err != nil {
		t.Fatalf("write initial client: %v", err)
	}
	if got := readN(t, client, 2); got != "ok" {
		t.Fatalf("initial echo: %q", got)
	}
	_ = client.Close()

	// Stream loss clears the route immediately (fail closed).
	_ = stream.Close()
	waitForResidentUnavailable(t, harness)
	client = dialRoute(t, harness)
	assertClosed(t, client)

	// Replaying sequence 1 on a new stream must be rejected; sequence must not reset.
	replayStream := openResidentStream(t, harness, resident)
	sendResidentSnapshot(t, replayStream, resident, privateKey, keyID, 1, "node-a", 15*time.Second, true)
	time.Sleep(100 * time.Millisecond)
	client = dialRoute(t, harness)
	assertClosed(t, client)

	// Sequence 2 on another new stream is accepted and persists to disk.
	stream = openResidentStream(t, harness, resident)
	sendResidentSnapshot(t, stream, resident, privateKey, keyID, 2, "node-a", 15*time.Second, true)
	waitForResidentSnapshot(t, harness, 2)
	client = dialRoute(t, harness)
	if _, err := io.WriteString(client, "up"); err != nil {
		t.Fatalf("write recovered client: %v", err)
	}
	if got := readN(t, client, 2); got != "up" {
		t.Fatalf("recovered echo: %q", got)
	}
	_ = client.Close()
	raw, err := os.ReadFile(filepath.Join(harness.server.options.ResidentStateDir, ResidentSequenceFileName))
	if err != nil {
		t.Fatalf("read sequence state: %v", err)
	}
	var state residentSequenceFile
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatalf("decode sequence state: %v", err)
	}
	if state.LastSequence != 2 || state.PeerID != resident.NodeID() {
		t.Fatalf("unexpected persisted sequence: %+v", state)
	}

	// Snapshot TTL expiry must fail closed until a newer snapshot arrives.
	streamTTL := stream
	sendResidentSnapshot(t, streamTTL, resident, privateKey, keyID, 3, "node-a", time.Second, true)
	waitForResidentSnapshot(t, harness, 3)
	time.Sleep(1200 * time.Millisecond)
	client = dialRoute(t, harness)
	assertClosed(t, client)
	sendResidentSnapshot(t, streamTTL, resident, privateKey, keyID, 4, "node-a", 15*time.Second, true)
	waitForResidentSnapshot(t, harness, 4)
	client = dialRoute(t, harness)
	if _, err := io.WriteString(client, "ok"); err != nil {
		t.Fatalf("write after TTL recovery: %v", err)
	}
	if got := readN(t, client, 2); got != "ok" {
		t.Fatalf("TTL recovery echo: %q", got)
	}
}

func TestResidentPlacementRejectsUnsignedWhenRequired(t *testing.T) {
	harness, resident, privateKey, _ := newResidentHarness(t, []string{"node-a"}, true)
	stream := openResidentStream(t, harness, resident)
	sendResidentSnapshot(t, stream, resident, privateKey, "", 1, "node-a", 15*time.Second, false)
	time.Sleep(100 * time.Millisecond)
	residentState := harness.server.resident
	residentState.mu.Lock()
	hasSnapshot := residentState.hasSnapshot
	residentState.mu.Unlock()
	if hasSnapshot {
		t.Fatal("unsigned snapshot accepted while signature is required")
	}
	client := dialRoute(t, harness)
	assertClosed(t, client)
}

func TestLoadResidentSequenceState(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, ResidentSequenceFileName)
	if err := os.WriteFile(path, []byte("{\"peer_id\":\"peer-a\",\"last_sequence\":7}"), 0o600); err != nil {
		t.Fatalf("write sequence state: %v", err)
	}
	sequence, err := loadResidentSequence(path, "peer-a")
	if err != nil || sequence != 7 {
		t.Fatalf("load sequence = %d, %v", sequence, err)
	}
	if _, err := loadResidentSequence(path, "peer-b"); err == nil {
		t.Fatal("peer mismatch should reject state")
	}
	if sequence, err := loadResidentSequence(filepath.Join(directory, "missing.json"), "peer-a"); err != nil || sequence != 0 {
		t.Fatalf("missing sequence = %d, %v", sequence, err)
	}
}

func TestResidentStateMissingAfterInitializationFailsClosed(t *testing.T) {
	directory := t.TempDir()
	if _, err := newResidentPlacement("peer-a", nil, false, directory, nil); err != nil {
		t.Fatalf("initialize resident placement: %v", err)
	}
	statePath := filepath.Join(directory, ResidentSequenceFileName)
	if err := os.Remove(statePath); err != nil {
		t.Fatalf("remove sequence state: %v", err)
	}
	if _, err := newResidentPlacement("peer-a", nil, false, directory, nil); err == nil {
		t.Fatal("missing sequence state after initialization was silently recreated")
	}
}
