package transport

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	coreprotocol "github.com/libp2p/go-libp2p/core/protocol"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	relayv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	libp2pping "github.com/libp2p/go-libp2p/p2p/protocol/ping"
	ma "github.com/multiformats/go-multiaddr"
)

const (
	defaultRelayConnectionDuration = 15 * time.Minute
	defaultRelayConnectionBytes    = int64(64 << 20)
	defaultMaxRelayReservations    = 32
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
	if config.ForcePrivate && config.ForcePublic {
		return nil, errors.New("force private and force public are mutually exclusive")
	}
	listen := config.ListenAddresses
	if listen == nil {
		listen = DefaultListenAddresses()
	}
	options := []libp2p.Option{
		libp2p.Identity(key),
		libp2p.ListenAddrStrings(listen...),
		libp2p.Ping(true),
	}
	if config.ForcePrivate {
		options = append(options, libp2p.ForceReachabilityPrivate())
	}
	if config.ForcePublic {
		options = append(options, libp2p.ForceReachabilityPublic())
	}
	if len(config.AdvertiseAddresses) > 0 {
		advertised := make([]ma.Multiaddr, 0, len(config.AdvertiseAddresses))
		for _, address := range config.AdvertiseAddresses {
			parsed, err := ma.NewMultiaddr(address)
			if err != nil {
				return nil, fmt.Errorf("parse advertise address: %w", err)
			}
			advertised = append(advertised, parsed)
		}
		options = append(options, libp2p.AddrsFactory(func([]ma.Multiaddr) []ma.Multiaddr {
			return advertised
		}))
	}
	if config.NATService {
		options = append(options, libp2p.EnableNATService())
	}
	if len(config.StaticRelays) > 0 {
		relays := make([]peer.AddrInfo, 0, len(config.StaticRelays))
		for _, address := range config.StaticRelays {
			info, err := peer.AddrInfoFromString(address)
			if err != nil {
				return nil, fmt.Errorf("parse static relay: %w", err)
			}
			if info.ID == "" {
				return nil, errors.New("static relay must include a node ID")
			}
			relays = append(relays, *info)
		}
		options = append(options, libp2p.EnableAutoRelayWithStaticRelays(relays))
	}
	if config.EnableHolePunching {
		options = append(options, libp2p.EnableHolePunching())
	}
	if config.RelayService {
		if !config.ForcePublic {
			return nil, errors.New("relay service requires force public reachability")
		}
		if len(config.AllowedPeers) == 0 {
			return nil, errors.New("relay service requires a non-empty peer allowlist")
		}
		acl, err := newPeerACL(config.AllowedPeers)
		if err != nil {
			return nil, err
		}
		resources, err := relayResources(config)
		if err != nil {
			return nil, err
		}
		relayOptions := []relayv2.Option{relayv2.WithACL(acl), relayv2.WithResources(resources)}
		if config.reservationAddressFilter != nil {
			relayOptions = append(relayOptions, relayv2.WithReservationAddressFilter(config.reservationAddressFilter))
		}
		options = append(options, libp2p.EnableRelayService(relayOptions...))
	}

	h, err := libp2p.New(options...)
	if err != nil {
		return nil, fmt.Errorf("start libp2p host: %w", err)
	}
	return &libp2pTransport{host: h}, nil
}

func relayResources(config Config) (relayv2.Resources, error) {
	duration := config.RelayConnectionDuration
	if duration == 0 {
		duration = defaultRelayConnectionDuration
	}
	if duration < 0 {
		return relayv2.Resources{}, errors.New("relay connection duration cannot be negative")
	}
	bytes := config.RelayConnectionBytes
	if bytes == 0 {
		bytes = defaultRelayConnectionBytes
	}
	if bytes < 0 {
		return relayv2.Resources{}, errors.New("relay connection bytes cannot be negative")
	}
	reservations := config.MaxRelayReservations
	if reservations == 0 {
		reservations = defaultMaxRelayReservations
	}
	if reservations < 1 {
		return relayv2.Resources{}, errors.New("max relay reservations must be positive")
	}
	resources := relayv2.DefaultResources()
	resources.Limit = &relayv2.RelayLimit{Duration: duration, Data: bytes}
	resources.MaxReservations = reservations
	return resources, nil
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

func (transport *libp2pTransport) ConnectionPaths(peerAddress string) ([]string, error) {
	info, err := peer.AddrInfoFromString(peerAddress)
	if err != nil {
		return nil, fmt.Errorf("parse peer address: %w", err)
	}
	seen := make(map[string]struct{})
	for _, connection := range transport.host.Network().ConnsToPeer(info.ID) {
		kind := "direct"
		if strings.Contains(connection.RemoteMultiaddr().String(), "/p2p-circuit") {
			kind = "relay"
		}
		seen[kind] = struct{}{}
	}
	paths := make([]string, 0, len(seen))
	for path := range seen {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths, nil
}

func (transport *libp2pTransport) OpenStream(ctx context.Context, peerAddress, protocol string) (Stream, error) {
	if protocol == "" {
		return nil, errors.New("protocol is required")
	}
	if err := transport.Connect(ctx, peerAddress); err != nil {
		return nil, err
	}
	info, _ := peer.AddrInfoFromString(peerAddress)
	stream, err := transport.host.NewStream(ctx, info.ID, coreprotocol.ID(protocol))
	if err != nil {
		return nil, fmt.Errorf("open stream %s: %w", protocol, err)
	}
	return authenticatedStream{stream}, nil
}

type authenticatedStream struct{ network.Stream }

func (stream authenticatedStream) RemotePeerID() string { return stream.Conn().RemotePeer().String() }

func (transport *libp2pTransport) SetStreamHandler(protocol string, handler func(Stream)) {
	transport.host.SetStreamHandler(coreprotocol.ID(protocol), func(stream network.Stream) {
		handler(authenticatedStream{stream})
	})
}

func (transport *libp2pTransport) WaitForRelayAddress(ctx context.Context) (string, error) {
	if address := transport.firstRelayAddress(); address != "" {
		return address, nil
	}
	subscription, err := transport.host.EventBus().Subscribe(new(event.EvtAutoRelayAddrsUpdated), eventbus.BufSize(1))
	if err != nil {
		return "", fmt.Errorf("subscribe relay addresses: %w", err)
	}
	defer subscription.Close()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return "", fmt.Errorf("wait for relay address: %w", ctx.Err())
		case _, open := <-subscription.Out():
			if !open {
				return "", errors.New("relay address subscription closed")
			}
		case <-ticker.C:
		}
		if address := transport.firstRelayAddress(); address != "" {
			return address, nil
		}
	}
}

func (transport *libp2pTransport) firstRelayAddress() string {
	for _, address := range transport.ListenAddresses() {
		if strings.Contains(address, "/p2p-circuit") {
			return address
		}
	}
	return ""
}

func (transport *libp2pTransport) Close() error {
	return transport.host.Close()
}
