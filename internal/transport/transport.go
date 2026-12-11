// Package transport defines Loom's version-independent cluster transport contract.
package transport

import (
	"context"
	"io"
	"time"

	ma "github.com/multiformats/go-multiaddr"
)

// Stream is a reliable application protocol stream with half-close support.
type Stream interface {
	io.ReadWriteCloser
	CloseWrite() error
	Reset() error
}

// PeerStream carries the identity verified by the transport handshake, not by the application payload.
type PeerStream interface {
	Stream
	RemotePeerID() string
	SetDeadline(time.Time) error
	SetReadDeadline(time.Time) error
	SetWriteDeadline(time.Time) error
}

// Config controls how a transport node listens and identifies itself.
type Config struct {
	IdentityPath             string
	ListenAddresses          []string
	AdvertiseAddresses       []string
	StaticRelays             []string
	AllowedPeers             []string
	ForcePrivate             bool
	ForcePublic              bool
	EnableHolePunching       bool
	RelayService             bool
	NATService               bool
	RelayConnectionDuration  time.Duration
	RelayConnectionBytes     int64
	MaxRelayReservations     int
	reservationAddressFilter func(ma.Multiaddr) bool
}

// Transport is the minimal contract needed by the connectivity benchmark.
// Cluster streams and relay policy are added behind separate contracts as they land.
type Transport interface {
	NodeID() string
	ListenAddresses() []string
	Connect(ctx context.Context, peerAddress string) error
	Ping(ctx context.Context, peerAddress string) (time.Duration, error)
	ConnectionPaths(peerAddress string) ([]string, error)
	WaitForRelayAddress(ctx context.Context) (string, error)
	OpenStream(ctx context.Context, peerAddress, protocol string) (Stream, error)
	SetStreamHandler(protocol string, handler func(Stream))
	Close() error
}

func DefaultListenAddresses() []string {
	return []string{
		"/ip4/0.0.0.0/udp/0/quic-v1",
		"/ip4/0.0.0.0/tcp/0",
	}
}
