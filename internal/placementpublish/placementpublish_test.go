package placementpublish

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/WeaveryMC/loom/internal/placementview"
	"github.com/WeaveryMC/loom/internal/transport"
)

func writeFailover(t *testing.T, path string) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"units": []map[string]any{{"name": "main-region", "worlds": []string{"minecraft:overworld"}, "x": 100, "z": 100}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatal(err)
	}
}

func seed(t *testing.T, directory string) (string, string, *coordinator.Coordinator) {
	t.Helper()
	metadataPath := filepath.Join(directory, "metadata.json")
	failoverPath := filepath.Join(directory, "failover.json")
	store, err := coordinator.NewFileStore(metadataPath)
	if err != nil {
		t.Fatal(err)
	}
	node, err := coordinator.Initialize("node-b", store)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.MoveFootprint(context.Background(), "minecraft:overworld", 100, 100, "node-a", coordinator.PlacementActive); err != nil {
		t.Fatal(err)
	}
	writeFailover(t, failoverPath)
	return metadataPath, failoverPath, node
}

func fixtureSnapshot(t *testing.T, directory string) (Snapshot, *coordinator.Coordinator) {
	t.Helper()
	metadataPath, failoverPath, node := seed(t, directory)
	view, err := placementview.Build(placementview.Config{MetadataPath: metadataPath, FailoverConfigPath: failoverPath, StaleMillis: 15000})
	if err != nil {
		t.Fatal(err)
	}
	return Snapshot{ProtocolVersion: ProtocolVersion, Sequence: 1, ResidentPeer: "12D3KooWResident", IssuedAtMillis: time.Now().UnixMilli(), TTLMillis: 15000, PlacementView: view}, node
}

func TestSnapshotSignVerifyValidate(t *testing.T) {
	directory := t.TempDir()
	snapshot, _ := fixtureSnapshot(t, directory)
	seedKey := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seedKey); err != nil {
		t.Fatal(err)
	}
	privateKey := ed25519.NewKeyFromSeed(seedKey)
	if err := Sign(&snapshot, privateKey, "resident-2026"); err != nil {
		t.Fatal(err)
	}
	if snapshot.KeyID != "resident-2026" || snapshot.Signature == "" {
		t.Fatalf("signature missing: %+v", snapshot)
	}
	publicKey := PublicKeyFromSigningKey(privateKey)
	if err := Verify(snapshot, publicKey); err != nil {
		t.Fatalf("Verify: %v", err)
	}
	now := time.UnixMilli(snapshot.IssuedAtMillis)
	if err := Validate(snapshot, now); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if err := Validate(snapshot, now.Add(16*time.Second)); !errors.Is(err, ErrSnapshotStale) {
		t.Fatalf("expected stale TTL error, got %v", err)
	}
	tampered := snapshot
	tampered.Placements = append([]ingress.PlacementRecord(nil), snapshot.Placements...)
	tampered.Placements[0].OwnerNodeID = "node-c"
	if err := Verify(tampered, publicKey); !errors.Is(err, ErrSignature) {
		t.Fatalf("expected signature failure, got %v", err)
	}
	tampered = snapshot
	tampered.Sequence++
	if err := Verify(tampered, publicKey); !errors.Is(err, ErrSignature) {
		t.Fatalf("expected sequence signature failure, got %v", err)
	}
	unsigned := snapshot
	unsigned.Signature = ""
	if err := Verify(unsigned, publicKey); !errors.Is(err, ErrSignature) {
		t.Fatalf("expected missing signature failure, got %v", err)
	}
	bad := snapshot
	bad.ProtocolVersion = 2
	if err := Validate(bad, now); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("expected protocol error, got %v", err)
	}
	bad = snapshot
	bad.TTLMillis = 10
	if err := Validate(bad, now); !errors.Is(err, ErrInvalidSnapshot) {
		t.Fatalf("expected ttl error, got %v", err)
	}
	bad = snapshot
	bad.Placements = append([]ingress.PlacementRecord(nil), snapshot.Placements[:0]...)
	if err := Validate(bad, now); err != nil {
		t.Fatalf("empty placements should remain structurally valid: %v", err)
	}
}

func TestFramingRoundTripAndBounds(t *testing.T) {
	directory := t.TempDir()
	snapshot, _ := fixtureSnapshot(t, directory)
	var buffer strings.Builder
	if err := WriteSnapshot(&buffer, snapshot); err != nil {
		t.Fatal(err)
	}
	read, err := ReadSnapshot(bufio.NewReader(strings.NewReader(buffer.String())))
	if err != nil {
		t.Fatal(err)
	}
	if read.Revision != snapshot.Revision || read.Sequence != snapshot.Sequence || len(read.Placements) != len(snapshot.Placements) {
		t.Fatalf("round trip mismatch: %+v", read)
	}
	chunk := make([]byte, MaxSnapshotBytes+2)
	for i := range chunk {
		chunk[i] = 'x'
	}
	chunk[len(chunk)-1] = '\n'
	if _, err := ReadSnapshot(bufio.NewReader(strings.NewReader(string(chunk)))); err == nil {
		t.Fatal("expected oversized snapshot failure")
	}
	if _, err := ReadSnapshot(bufio.NewReader(strings.NewReader(""))); !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
}

func TestPublishLoopLocalTransport(t *testing.T) {
	directory := t.TempDir()
	metadataPath, failoverPath, coordinatorNode := seed(t, directory)
	seedKey := make([]byte, ed25519.SeedSize)
	if _, err := rand.Read(seedKey); err != nil {
		t.Fatal(err)
	}
	keyPath := filepath.Join(directory, "placement-signing.key")
	if err := os.WriteFile(keyPath, []byte(base64.StdEncoding.EncodeToString(seedKey)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: filepath.Join(directory, "ingress.key")})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	snapshots := make(chan Snapshot, 8)
	server.SetStreamHandler(Protocol, func(stream transport.Stream) {
		defer stream.Close()
		reader := bufio.NewReader(stream)
		for {
			snapshot, err := ReadSnapshot(reader)
			if err != nil {
				return
			}
			snapshots <- snapshot
		}
	})
	stateDir := filepath.Join(directory, "publisher-state")
	identityPath := filepath.Join(directory, "publisher.key")
	config := Config{
		IdentityPath: identityPath, IngressAddress: server.ListenAddresses()[0],
		MetadataPath: metadataPath, FailoverConfig: failoverPath, StateDir: stateDir,
		StaleMillis: 15000, Interval: 100 * time.Millisecond, TTL: 5 * time.Second,
		SigningKeyPath: keyPath, SigningKeyID: "resident-key", Logf: func(string, ...any) {},
	}
	result := make(chan error, 1)
	go func() { result <- Run(ctx, config) }()
	var first Snapshot
	select {
	case first = <-snapshots:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for first placement snapshot")
	}
	if first.ProtocolVersion != ProtocolVersion || first.ResidentPeer == "" || first.KeyID != "resident-key" {
		t.Fatalf("unexpected first snapshot: %+v", first)
	}
	if err := Verify(first, PublicKeyFromSigningKey(ed25519.NewKeyFromSeed(seedKey))); err != nil {
		t.Fatalf("first snapshot signature: %v", err)
	}
	if err := Validate(first, time.Now()); err != nil {
		t.Fatalf("first snapshot validation: %v", err)
	}
	if len(first.Units) != 1 || len(first.Placements) != 9 || first.Revision == "" {
		t.Fatalf("unexpected placement content: %+v", first)
	}
	if _, err := coordinatorNode.MoveFootprint(context.Background(), "minecraft:overworld", 100, 100, "node-c", coordinator.PlacementActive); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(10 * time.Second)
	changed := false
	for !changed {
		select {
		case next := <-snapshots:
			if next.Revision != first.Revision && next.Sequence > first.Sequence {
				changed = true
			}
		case <-deadline:
			t.Fatal("timed out waiting for placement revision change")
		}
	}
	cancel()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("publisher did not stop")
	}
	raw, err := os.ReadFile(filepath.Join(stateDir, "placement-sequence"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(string(raw)) == "0" || strings.TrimSpace(string(raw)) == "" {
		t.Fatalf("sequence was not persisted: %q", raw)
	}
}
