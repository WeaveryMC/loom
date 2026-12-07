package transport

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestWaitForRelayAddressTimeout(t *testing.T) {
	node, err := NewLibp2p(context.Background(), Config{
		IdentityPath:    filepath.Join(t.TempDir(), "node.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := node.WaitForRelayAddress(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error, got %v", err)
	}
}
