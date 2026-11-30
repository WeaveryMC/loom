package transport

import (
	"context"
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
