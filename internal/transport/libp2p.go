package transport

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/event"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/network"
	"github.com/libp2p/go-libp2p/core/peer"
	coreprotocol "github.com/libp2p/go-libp2p/core/protocol"
	autorelay "github.com/libp2p/go-libp2p/p2p/host/autorelay"
	"github.com/libp2p/go-libp2p/p2p/host/eventbus"
	circuitv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	relayv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	libp2pping "github.com/libp2p/go-libp2p/p2p/protocol/ping"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

const (
	defaultRelayConnectionDuration = 15 * time.Minute
	defaultRelayConnectionBytes    = int64(64 << 20)
	defaultMaxRelayReservations    = 32
	// Reservation limits default to the go-libp2p circuit relay v2 values so
	// an existing deployment keeps its previous admission behaviour until the
	// operator explicitly raises a limit.
	defaultMaxRelayReservationsPerIP   = 8
	defaultMaxRelayReservationsPerASN  = 32
	defaultMaxRelayReservationsPerPeer = 1
	defaultRelayReservationTTL         = time.Hour
	defaultRelayMaxCircuits            = 16
	// AutoRelay clients refresh a reservation at most once per minute and only
	// when it expires within two minutes (go-libp2p autorelay
	// rsvpRefreshInterval/rsvpExpirationSlack). Shorter TTLs can therefore
	// expire between refreshes and are only intended for tests.
	minRecommendedRelayReservationTTL = 3 * time.Minute
	// go-libp2p circuit relay v2 keeps at most one reservation per peer: a
	// refresh replaces the previous reservation. The per-peer limit is
	// therefore always effectively 1 regardless of the configured value.
	effectiveRelayReservationsPerPeer = 1
	defaultAutoRelayBackoff           = 30 * time.Second
)

type libp2pTransport struct {
	host   host.Host
	relayM sync.Mutex
	// privateRelayAddrs holds circuit addresses (without the local /p2p/<self>
	// suffix) for static relays whose configured address is not public; they are
	// explicitly reserved and advertised through the address factory.
	privateRelayAddrs map[peer.ID][]ma.Multiaddr
	relaySnapshot     atomic.Pointer[[]ma.Multiaddr]
	cancel            context.CancelFunc
	background        sync.WaitGroup
	relayMetrics      *relayMetrics
	relayLimits       RelayLimits
	relayHealthEvery  time.Duration
	staticRelayCount  int
	lastRelayFailure  atomic.Value
}

// NewLibp2p starts a node with encrypted transports and the ping protocol enabled.
func NewLibp2p(ctx context.Context, config Config) (Transport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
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
	transport := &libp2pTransport{privateRelayAddrs: make(map[peer.ID][]ma.Multiaddr)}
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
	var advertised []ma.Multiaddr
	for _, address := range config.AdvertiseAddresses {
		parsed, err := ma.NewMultiaddr(address)
		if err != nil {
			return nil, fmt.Errorf("parse advertise address: %w", err)
		}
		advertised = append(advertised, parsed)
	}
	if config.NATService {
		options = append(options, libp2p.EnableNATService())
	}
	var autoRelays, explicitRelays []peer.AddrInfo
	for _, address := range config.StaticRelays {
		info, err := peer.AddrInfoFromString(address)
		if err != nil {
			return nil, fmt.Errorf("parse static relay: %w", err)
		}
		if info.ID == "" {
			return nil, errors.New("static relay must include a node ID")
		}
		if len(info.Addrs) == 0 {
			return nil, errors.New("static relay must include an address")
		}
		// AutoRelay only advertises/publicly reserves relay addresses that are
		// publicly routable. Static relays with loopback or private addresses
		// (loopback POC and private LAN deployments) get an explicit Circuit
		// Relay v2 reservation below instead of being silently filtered out.
		public := false
		for _, addr := range info.Addrs {
			if manet.IsPublicAddr(addr) {
				public = true
				break
			}
		}
		if public {
			autoRelays = append(autoRelays, *info)
		} else {
			explicitRelays = append(explicitRelays, *info)
		}
	}
	if len(autoRelays) > 0 {
		// The go-libp2p AutoRelay default backoff after a failed reservation is
		// one hour. Static relays are operator-approved and a refusal is often
		// transient (reservation limit, relay restart), so retry after 30s
		// instead of leaving the node unregistered for an hour.
		options = append(options, libp2p.EnableAutoRelayWithStaticRelays(autoRelays, autorelay.WithBackoff(defaultAutoRelayBackoff)))
	}
	if len(advertised) > 0 || len(explicitRelays) > 0 {
		options = append(options, libp2p.AddrsFactory(func(addrs []ma.Multiaddr) []ma.Multiaddr {
			base := addrs
			if len(advertised) > 0 {
				base = make([]ma.Multiaddr, 0, len(advertised)+len(addrs))
				base = append(base, advertised...)
				// AutoRelay circuit addresses are still reachable through the
				// relay even when a direct --advertise address is configured.
				for _, addr := range addrs {
					if strings.Contains(addr.String(), "/p2p-circuit") {
						base = append(base, addr)
					}
				}
			}
			private := transport.privateRelayAddresses()
			if len(private) == 0 {
				return base
			}
			result := make([]ma.Multiaddr, 0, len(base)+len(private))
			result = append(result, base...)
			result = append(result, private...)
			return result
		}))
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
		if config.RelayHealthInterval < 0 {
			return nil, errors.New("relay health interval cannot be negative")
		}
		limits := relayLimitsFromResources(resources)
		transport.relayLimits = limits
		transport.relayMetrics = newRelayMetrics(limits)
		transport.relayHealthEvery = config.RelayHealthInterval
		if limits.MaxReservationsPerPeerConfigured > effectiveRelayReservationsPerPeer {
			log.Printf("loom relay warning max_reservations_per_peer_configured=%d exceeds %d; go-libp2p circuit relay v2 keeps at most one reservation per peer (effective=%d), so the extra value adds no capacity",
				limits.MaxReservationsPerPeerConfigured, effectiveRelayReservationsPerPeer, limits.MaxReservationsPerPeerEffective)
		}
		if limits.ReservationTTL < minRecommendedRelayReservationTTL {
			log.Printf("loom relay warning reservation_ttl=%s is shorter than the recommended %s; AutoRelay clients refresh at most once per minute and only within two minutes of expiry, so shorter TTLs can expire before refresh and are only recommended for tests",
				limits.ReservationTTL, minRecommendedRelayReservationTTL)
		}
		relayOptions := []relayv2.Option{relayv2.WithACL(acl), relayv2.WithResources(resources), relayv2.WithMetricsTracer(transport.relayMetrics)}
		if config.reservationAddressFilter != nil {
			relayOptions = append(relayOptions, relayv2.WithReservationAddressFilter(config.reservationAddressFilter))
		}
		options = append(options, libp2p.EnableRelayService(relayOptions...))
	}

	h, err := libp2p.New(options...)
	if err != nil {
		return nil, fmt.Errorf("start libp2p host: %w", err)
	}
	transport.host = h
	transport.staticRelayCount = len(config.StaticRelays)
	if len(explicitRelays) > 0 || (transport.relayMetrics != nil && transport.relayHealthEvery > 0) {
		runCtx, cancel := context.WithCancel(ctx)
		transport.cancel = cancel
		for _, relay := range explicitRelays {
			relay := relay
			transport.background.Add(1)
			go func() {
				defer transport.background.Done()
				transport.maintainPrivateRelay(runCtx, relay)
			}()
		}
		if transport.relayMetrics != nil && transport.relayHealthEvery > 0 {
			transport.background.Add(1)
			go func() {
				defer transport.background.Done()
				transport.logRelayHealthPeriodically(runCtx, transport.relayHealthEvery)
			}()
		}
	}
	if transport.relayMetrics != nil {
		log.Printf("loom relay limits %s", transport.relayLimits.fields())
	}
	return transport, nil
}

// maintainPrivateRelay holds a Circuit Relay v2 reservation for a static relay
// whose configured address is not publicly routable. The reservation address is
// published through the address factory only after the relay accepts it, and is
// refreshed before expiry. Failures retry until the node context is cancelled.
func (transport *libp2pTransport) maintainPrivateRelay(ctx context.Context, relay peer.AddrInfo) {
	attempts := 0
	for {
		if ctx.Err() != nil {
			return
		}
		reserveCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		expiration := time.Time{}
		connected := transport.host.Connect(reserveCtx, relay)
		if connected == nil {
			reservation, err := circuitv2.Reserve(reserveCtx, transport.host, relay)
			if err == nil {
				expiration = reservation.Expiration
				transport.setPrivateRelay(relay, true)
			} else {
				connected = err
			}
		}
		cancel()
		if connected != nil {
			transport.setPrivateRelay(relay, false)
			attempts++
			transport.recordRelayFailure(relayFailureCategory(connected))
			if attempts == 1 || attempts%10 == 0 {
				log.Printf("loom relay reservation failed relay=%s attempt=%d category=%s", relay.ID, attempts, relayFailureCategory(connected))
			}
			if !sleepContext(ctx, time.Second) {
				return
			}
			continue
		}
		attempts = 0
		transport.recordRelayFailure("")
		// Never log relay.Addrs or the full circuit multiaddr here: this path is
		// only used for non-public static relays (loopback/private LAN), so the
		// log must not disclose private addresses. The relay peer ID and
		// failure category are sufficient to correlate reservations.
		log.Printf("loom relay reservation established relay=%s classification=private-static expires=%s",
			relay.ID, expiration.UTC().Format(time.RFC3339))
		wait := 5 * time.Minute
		if !expiration.IsZero() {
			wait = relayRefreshDelay(time.Until(expiration))
		}
		if !sleepContext(ctx, wait) {
			return
		}
	}
}

// relayFailureCategory reduces a connection/reservation error to a
// non-address-bearing category for logs. Raw network errors can contain the
// relay's private multiaddr, so they must never be formatted into logs.
func relayFailureCategory(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	var reservation circuitv2.ReservationError
	if errors.As(err, &reservation) {
		return "reservation_" + reservation.Status.String()
	}
	var netErr interface{ Timeout() bool }
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	return "connect_failed"
}

// relayRefreshDelay returns how long to wait before refreshing a reservation
// with the given remaining lifetime. It keeps a safety margin of at most 30s
// (one third of short TTLs) so explicitly managed static relays also refresh
// correctly when operators configure a shorter --relay-reservation-ttl.
func relayRefreshDelay(remaining time.Duration) time.Duration {
	if remaining <= 0 {
		return time.Second
	}
	margin := remaining / 3
	if margin > 30*time.Second {
		margin = 30 * time.Second
	}
	wait := remaining - margin
	if wait < time.Second {
		wait = time.Second
	}
	return wait
}

func sleepContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (transport *libp2pTransport) setPrivateRelay(relay peer.AddrInfo, active bool) {
	circuit := ma.StringCast(fmt.Sprintf("/p2p/%s/p2p-circuit", relay.ID))
	addrs := make([]ma.Multiaddr, 0, len(relay.Addrs))
	for _, addr := range relay.Addrs {
		addrs = append(addrs, addr.Encapsulate(circuit))
	}
	transport.relayM.Lock()
	defer transport.relayM.Unlock()
	if active {
		transport.privateRelayAddrs[relay.ID] = addrs
	} else {
		delete(transport.privateRelayAddrs, relay.ID)
	}
	combined := make([]ma.Multiaddr, 0, len(transport.privateRelayAddrs))
	for _, relayAddrs := range transport.privateRelayAddrs {
		combined = append(combined, relayAddrs...)
	}
	sort.Slice(combined, func(i, j int) bool {
		return combined[i].String() < combined[j].String()
	})
	transport.relaySnapshot.Store(&combined)
}

func (transport *libp2pTransport) privateRelayAddresses() []ma.Multiaddr {
	snapshot := transport.relaySnapshot.Load()
	if snapshot == nil {
		return nil
	}
	return *snapshot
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
	perIP := config.MaxRelayReservationsPerIP
	if perIP < 0 {
		return relayv2.Resources{}, errors.New("max relay reservations per IP cannot be negative")
	}
	if perIP == 0 {
		perIP = defaultMaxRelayReservationsPerIP
	}
	perASN := config.MaxRelayReservationsPerASN
	if perASN < 0 {
		return relayv2.Resources{}, errors.New("max relay reservations per ASN cannot be negative")
	}
	if perASN == 0 {
		perASN = defaultMaxRelayReservationsPerASN
	}
	perPeer := config.MaxRelayReservationsPerPeer
	if perPeer < 0 {
		return relayv2.Resources{}, errors.New("max relay reservations per peer cannot be negative")
	}
	if perPeer == 0 {
		perPeer = defaultMaxRelayReservationsPerPeer
	}
	if perPeer < 1 {
		return relayv2.Resources{}, errors.New("max relay reservations per peer must be positive")
	}
	ttl := config.RelayReservationTTL
	if ttl == 0 {
		ttl = defaultRelayReservationTTL
	}
	if ttl < time.Second {
		return relayv2.Resources{}, errors.New("relay reservation ttl must be at least 1s")
	}
	maxCircuits := config.RelayMaxCircuits
	if maxCircuits < 0 {
		return relayv2.Resources{}, errors.New("relay max circuits cannot be negative")
	}
	if maxCircuits == 0 {
		maxCircuits = defaultRelayMaxCircuits
	}
	resources := relayv2.DefaultResources()
	resources.Limit = &relayv2.RelayLimit{Duration: duration, Data: bytes}
	resources.MaxReservations = reservations
	resources.MaxReservationsPerIP = perIP
	resources.MaxReservationsPerASN = perASN
	// MaxReservationsPerPeer is deprecated in go-libp2p and not consulted by
	// the relay constraints, but it is set so the reported configuration matches
	// the requested value. The effective per-peer capacity is always one.
	resources.MaxReservationsPerPeer = perPeer
	resources.ReservationTTL = ttl
	resources.MaxCircuits = maxCircuits
	return resources, nil
}

// RelayStatus returns a point-in-time snapshot of relay service counters and
// effective limits. It is safe for concurrent use and never contains peer
// addresses or IP addresses.
func (transport *libp2pTransport) RelayStatus() RelayStatus {
	if transport.relayMetrics == nil {
		return RelayStatus{Enabled: false}
	}
	return transport.relayMetrics.snapshot()
}

func (transport *libp2pTransport) recordRelayFailure(category string) {
	transport.lastRelayFailure.Store(category)
}

func (transport *libp2pTransport) lastRelayFailureCategory() string {
	value := transport.lastRelayFailure.Load()
	if value == nil {
		return ""
	}
	category, _ := value.(string)
	return category
}

func (transport *libp2pTransport) logRelayHealthPeriodically(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			transport.logRelayHealth()
		}
	}
}

// logRelayHealth emits one address-free structured health line. The prefix is
// stable for log-based alerting and never contains peer IDs or IP addresses.
func (transport *libp2pTransport) logRelayHealth() {
	if transport.relayMetrics == nil {
		return
	}
	log.Printf("LOOM_RELAY_HEALTH event=status %s", transport.relayMetrics.snapshot().String())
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
	// Circuit Relay v2 connections are limited connections. Application
	// protocols that deliberately use the relay fallback must opt in; a direct
	// connection, once available (for example after DCUtR), remains preferred by
	// the swarm.
	stream, err := transport.host.NewStream(network.WithAllowLimitedConn(ctx, protocol), info.ID, coreprotocol.ID(protocol))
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
			return "", transport.relayWaitError(ctx.Err())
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

// relayWaitError wraps the wait context error with address-free diagnostics so
// operators can distinguish an ACL refusal, exhausted reservation limits and
// plain network reachability failures.
func (transport *libp2pTransport) relayWaitError(err error) error {
	hint := ""
	if failure := transport.lastRelayFailureCategory(); failure != "" && failure != "none" {
		hint = "; last reservation failure=" + failure
	} else if transport.staticRelayCount > 0 {
		hint = "; check static relay reachability, allowlist and reservation limits/status, or restart the relay to clear stale reservations"
	}
	return fmt.Errorf("wait for relay address: %w%s", err, hint)
}

func (transport *libp2pTransport) Close() error {
	if transport.cancel != nil {
		transport.cancel()
	}
	err := transport.host.Close()
	transport.background.Wait()
	return err
}
