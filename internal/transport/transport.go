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

// PathStream optionally reports the selected underlying path ("direct" or "relay").
// Callers must type-assert; fake transports in tests need not implement it.
type PathStream interface {
	Stream
	Path() string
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
	IdentityPath            string
	ListenAddresses         []string
	AdvertiseAddresses      []string
	StaticRelays            []string
	AllowedPeers            []string
	ForcePrivate            bool
	ForcePublic             bool
	EnableHolePunching      bool
	RelayService            bool
	NATService              bool
	RelayConnectionDuration time.Duration
	RelayConnectionBytes    int64
	MaxRelayReservations    int
	// MaxRelayReservationsPerIP limits active reservations per client IP. Zero
	// uses the go-libp2p default of 8; negative is invalid. Raise it when
	// several approved peers share one NAT/public IP.
	MaxRelayReservationsPerIP int
	// MaxRelayReservationsPerASN limits active reservations per client ASN.
	// go-libp2p only applies it to IPv6 peers. Zero uses the default of 32.
	MaxRelayReservationsPerASN int
	// MaxRelayReservationsPerPeer is the configured per-peer reservation cap.
	// Zero uses 1. go-libp2p circuit relay v2 keeps at most one reservation per
	// peer (a refresh replaces the previous one), so values above 1 are accepted
	// with a startup warning and never add capacity.
	MaxRelayReservationsPerPeer int
	// RelayReservationTTL is the lifetime of a reservation before it expires
	// unless refreshed. Zero uses one hour. Values below one second are
	// rejected; values below three minutes log a warning because clients that
	// refresh reservations on their own schedule may only refresh within two
	// minutes of expiry.
	RelayReservationTTL time.Duration
	// RelayMaxCircuits limits simultaneous relayed connections per peer. Zero
	// uses 16.
	RelayMaxCircuits int
	// RelayHealthInterval enables periodic address-free relay health logs on
	// stderr for a hosted relay service. Zero disables those logs; negative is
	// invalid. When RelayProbeInterval is zero, a positive value is also used
	// as the static relay reservation probe interval.
	RelayHealthInterval time.Duration
	// RelayProbeInterval is the interval for the static relay reservation
	// health probe. Every static relay (public or private) is maintained by an
	// explicit Connect+Reserve loop; each probe refreshes the reservation. A
	// failed probe withdraws the advertised circuit address immediately and
	// retries every second until the relay recovers. Zero uses
	// RelayHealthInterval when positive, otherwise the default of 30s; negative
	// is invalid.
	RelayProbeInterval       time.Duration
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

// RelayStatusReporter is an optional interface implemented by transports that
// host a relay service. The snapshot contains counters and effective limits
// only, never peer or IP addresses.
type RelayStatusReporter interface {
	RelayStatus() RelayStatus
}

func DefaultListenAddresses() []string {
	return []string{
		"/ip4/0.0.0.0/udp/0/quic-v1",
		"/ip4/0.0.0.0/tcp/0",
	}
}
