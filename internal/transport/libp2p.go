package transport

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	libp2pping "github.com/libp2p/go-libp2p/p2p/protocol/ping"
)

type libp2pTransport struct {
	host host.Host
}

// NewLibp2p starts a node with encrypted transports and the ping protocol enabled.
func NewLibp2p(_ context.Context, config Config) (Transport, error) {
	key, err := LoadOrCreateIdentity(config.IdentityPath)
	if err != nil {
		return nil, err
	}
	listen := config.ListenAddresses
	if listen == nil {
		listen = DefaultListenAddresses()
	}
	h, err := libp2p.New(
		libp2p.Identity(key),
		libp2p.ListenAddrStrings(listen...),
		libp2p.Ping(true),
	)
	if err != nil {
		return nil, fmt.Errorf("start libp2p host: %w", err)
	}
	return &libp2pTransport{host: h}, nil
}

func (transport *libp2pTransport) NodeID() string {
	return transport.host.ID().String()
}

func (transport *libp2pTransport) ListenAddresses() []string {
	addresses := transport.host.Addrs()
	result := make([]string, 0, len(addresses))
	for _, address := range addresses {
		result = append(result, fmt.Sprintf("%s/p2p/%s", address, transport.NodeID()))
	}
	return result
}

func (transport *libp2pTransport) Connect(ctx context.Context, peerAddress string) error {
	if peerAddress == "" {
		return errors.New("peer address is required")
	}
	info, err := peer.AddrInfoFromString(peerAddress)
	if err != nil {
		return fmt.Errorf("parse peer address: %w", err)
	}
	if info.ID == "" {
		return errors.New("peer address must include a node ID")
	}
	if err := transport.host.Connect(ctx, *info); err != nil {
		return fmt.Errorf("connect peer: %w", err)
	}
	return nil
}

func (transport *libp2pTransport) Ping(ctx context.Context, peerAddress string) (time.Duration, error) {
	if err := transport.Connect(ctx, peerAddress); err != nil {
		return 0, err
	}
	info, _ := peer.AddrInfoFromString(peerAddress)
	results := libp2pping.Ping(ctx, transport.host, info.ID)
	select {
	case <-ctx.Done():
		return 0, fmt.Errorf("ping peer: %w", ctx.Err())
	case result, ok := <-results:
		if !ok {
			return 0, errors.New("ping peer: result channel closed")
		}
		if result.Error != nil {
			return 0, fmt.Errorf("ping peer: %w", result.Error)
		}
		if result.RTT <= 0 {
			return 0, errors.New("ping peer: invalid non-positive RTT")
		}
		return result.RTT, nil
	}
}

func (transport *libp2pTransport) Close() error {
	return transport.host.Close()
}
