package transport

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestLibp2pPingLocal(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local network integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()

	server, err := NewLibp2p(ctx, Config{
		IdentityPath:    filepath.Join(directory, "server.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	addresses := server.ListenAddresses()
	if len(addresses) == 0 {
		t.Fatal("server has no listen address")
	}

	client, err := NewLibp2p(ctx, Config{
		IdentityPath:    filepath.Join(directory, "client.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if client.NodeID() == server.NodeID() {
		t.Fatal("client and server have the same node ID")
	}

	rtt, err := client.Ping(ctx, addresses[0])
	if err != nil {
		t.Fatal(err)
	}
	if rtt <= 0 {
		t.Fatalf("invalid RTT: %v", rtt)
	}
}
