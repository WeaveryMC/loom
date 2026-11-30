package transport

import (
	"context"
	"path/filepath"
	"testing"
)

func TestAdvertiseAddresses(t *testing.T) {
	node, err := NewLibp2p(context.Background(), Config{
		IdentityPath:       filepath.Join(t.TempDir(), "node.key"),
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		AdvertiseAddresses: []string{"/dns4/example.com/udp/443/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	addresses := node.ListenAddresses()
	if len(addresses) != 1 {
		t.Fatalf("unexpected addresses: %v", addresses)
	}
	want := "/dns4/example.com/udp/443/quic-v1/p2p/" + node.NodeID()
	if addresses[0] != want {
		t.Fatalf("got %q, want %q", addresses[0], want)
	}
}
