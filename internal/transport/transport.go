// Package transport defines Loom's version-independent cluster transport contract.
package transport

import (
	"context"
	"time"
)

// Config controls how a transport node listens and identifies itself.
type Config struct {
	IdentityPath    string
	ListenAddresses []string
}

// Transport is the minimal contract needed by the connectivity benchmark.
// Cluster streams and relay policy are added behind separate contracts as they land.
type Transport interface {
	NodeID() string
	ListenAddresses() []string
	Connect(ctx context.Context, peerAddress string) error
	Ping(ctx context.Context, peerAddress string) (time.Duration, error)
	Close() error
}

func DefaultListenAddresses() []string {
	return []string{
		"/ip4/0.0.0.0/udp/0/quic-v1",
		"/ip4/0.0.0.0/tcp/0",
	}
}
