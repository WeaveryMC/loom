package transport

import (
	"context"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	circuitclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	ma "github.com/multiformats/go-multiaddr"
)

func TestRelayRequiresAllowlist(t *testing.T) {
	_, err := NewLibp2p(context.Background(), Config{
		IdentityPath: filepath.Join(t.TempDir(), "relay.key"),
		RelayService: true,
		ForcePublic:  true,
	})
	if err == nil {
		t.Fatal("expected non-empty allowlist error")
	}
}

func TestRelayedPingAndACL(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	directory := t.TempDir()
	relayKey := filepath.Join(directory, "relay.key")
	serverKey := filepath.Join(directory, "server.key")
	clientKey := filepath.Join(directory, "client.key")
	unauthorizedKey := filepath.Join(directory, "unauthorized.key")
	serverID := identityID(t, serverKey)
	clientID := identityID(t, clientKey)

	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:             relayKey,
		ListenAddresses:          []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:              true,
		RelayService:             true,
		NATService:               true,
		AllowedPeers:             []string{serverID, clientID},
		reservationAddressFilter: func(ma.Multiaddr) bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayAddress := relayNode.ListenAddresses()[0]
	t.Logf("relay address: %s", relayAddress)

	server, err := NewLibp2p(ctx, Config{
		IdentityPath:    serverKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	relayInfo, err := peer.AddrInfoFromString(relayAddress)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := circuitclient.Reserve(ctx, server.(*libp2pTransport).host, *relayInfo); err != nil {
		t.Fatal(err)
	}
	serverRelayAddress := relayAddress + "/p2p-circuit/p2p/" + server.NodeID()

	client, err := NewLibp2p(ctx, Config{
		IdentityPath:    clientKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Ping(ctx, serverRelayAddress); err != nil {
		t.Fatal(err)
	}
	paths, err := client.ConnectionPaths(serverRelayAddress)
	if err != nil {
		t.Fatal(err)
	}
	if !containsString(paths, "relay") {
		t.Fatalf("expected relay path, got %v", paths)
	}

	unauthorized, err := NewLibp2p(ctx, Config{
		IdentityPath:    unauthorizedKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer unauthorized.Close()
	pingCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if _, err := unauthorized.Ping(pingCtx, serverRelayAddress); err == nil {
		t.Fatal("expected unauthorized relay connection to fail")
	}
}

func identityID(t *testing.T, path string) string {
	t.Helper()
	key, err := LoadOrCreateIdentity(path)
	if err != nil {
		t.Fatal(err)
	}
	id, err := NodeIDFromIdentity(key)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func TestStaticPrivateRelayAutoReservationAndRelayPath(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	directory := t.TempDir()
	relayKey := filepath.Join(directory, "relay.key")
	serverKey := filepath.Join(directory, "server.key")
	clientKey := filepath.Join(directory, "client.key")
	serverID := identityID(t, serverKey)
	clientID := identityID(t, clientKey)
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:    relayKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		NATService:      true,
		AllowedPeers:    []string{serverID, clientID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayAddress := relayNode.ListenAddresses()[0]
	server, err := NewLibp2p(ctx, Config{
		IdentityPath:       serverKey,
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:       []string{relayAddress},
		ForcePrivate:       true,
		EnableHolePunching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	server.SetStreamHandler("/loom/relay-poc/1.0.0", func(stream Stream) {
		_, _ = io.Copy(stream, stream)
		_ = stream.Close()
	})
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	serverRelayAddress, err := server.WaitForRelayAddress(waitCtx)
	waitCancel()
	if err != nil {
		t.Fatalf("WaitForRelayAddress for a private static relay: %v", err)
	}
	if !containsString(server.ListenAddresses(), serverRelayAddress) {
		t.Fatalf("relay address %q is not in listen addresses %v", serverRelayAddress, server.ListenAddresses())
	}
	if serverRelayAddress != relayAddress+"/p2p-circuit/p2p/"+server.NodeID() {
		t.Fatalf("relay address = %q, want %q", serverRelayAddress, relayAddress+"/p2p-circuit/p2p/"+server.NodeID())
	}
	client, err := NewLibp2p(ctx, Config{
		IdentityPath:       clientKey,
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		EnableHolePunching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Ping(ctx, serverRelayAddress); err != nil {
		t.Fatalf("relayed ping through private static relay: %v", err)
	}
	paths, err := client.ConnectionPaths(serverRelayAddress)
	if err != nil {
		t.Fatal(err)
	}
	if !containsString(paths, "relay") {
		t.Fatalf("expected a relay connection path, got %v", paths)
	}
	stream, err := client.OpenStream(ctx, serverRelayAddress, "/loom/relay-poc/1.0.0")
	if err != nil {
		t.Fatalf("OpenStream over a limited relay connection: %v", err)
	}
	defer stream.Close()
	if _, err := stream.Write([]byte("relay")); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 5)
	if _, err := io.ReadFull(stream, reply); err != nil || string(reply) != "relay" {
		t.Fatalf("relayed stream reply = %q, %v", reply, err)
	}
}

func TestStaticPrivateRelayReservationRequiresACL(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	relayKey := filepath.Join(directory, "relay.key")
	allowedKey := filepath.Join(directory, "allowed.key")
	deniedKey := filepath.Join(directory, "denied.key")
	allowedID := identityID(t, allowedKey)
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:    relayKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		AllowedPeers:    []string{allowedID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayAddress := relayNode.ListenAddresses()[0]
	denied, err := NewLibp2p(ctx, Config{
		IdentityPath:    deniedKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:    []string{relayAddress},
		ForcePrivate:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer denied.Close()
	waitCtx, waitCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer waitCancel()
	if address, err := denied.WaitForRelayAddress(waitCtx); err == nil {
		t.Fatalf("unauthorized peer obtained relay address %q", address)
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unauthorized relay wait error = %v, want DeadlineExceeded", err)
	}
}
