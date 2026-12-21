package transport

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/core/peerstore"
	swarm "github.com/libp2p/go-libp2p/p2p/net/swarm"
	relayv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/relay"
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// flakyRelayACL rejects the first rejectReserve reservation attempts for
// allowed peers before admitting them, modelling a transient relay-side refusal.
type flakyRelayACL struct {
	mutex              sync.Mutex
	allowed            map[peer.ID]bool
	rejectReserveCount int
	reserveAttempts    int
}

func (acl *flakyRelayACL) AllowReserve(id peer.ID, _ ma.Multiaddr) bool {
	acl.mutex.Lock()
	defer acl.mutex.Unlock()
	acl.reserveAttempts++
	if !acl.allowed[id] {
		return false
	}
	if acl.rejectReserveCount > 0 {
		acl.rejectReserveCount--
		return false
	}
	return true
}

func (acl *flakyRelayACL) AllowConnect(source peer.ID, _ ma.Multiaddr, destination peer.ID) bool {
	acl.mutex.Lock()
	defer acl.mutex.Unlock()
	return acl.allowed[source] && acl.allowed[destination]
}

func (acl *flakyRelayACL) attempts() int {
	acl.mutex.Lock()
	defer acl.mutex.Unlock()
	return acl.reserveAttempts
}

func waitForCondition(t *testing.T, timeout time.Duration, label string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", label)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestStaticRelayRetriesAfterTransientReservationFailure verifies the explicit
// static relay maintenance loop (used for public and private relays alike):
// the first reservation attempt is refused by the relay ACL, the loop records
// an address-free failure category, retries after about one second, and
// publishes the circuit address once the second attempt succeeds.
func TestStaticRelayRetriesAfterTransientReservationFailure(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	directory := t.TempDir()
	relayKeyPath := filepath.Join(directory, "relay.key")
	clientKey := filepath.Join(directory, "client.key")
	clientID := identityID(t, clientKey)
	clientPeerID, err := peer.Decode(clientID)
	if err != nil {
		t.Fatal(err)
	}
	relayKey, err := LoadOrCreateIdentity(relayKeyPath)
	if err != nil {
		t.Fatal(err)
	}
	relayHost, err := libp2p.New(
		libp2p.Identity(relayKey),
		libp2p.ListenAddrStrings("/ip4/127.0.0.1/udp/0/quic-v1"),
		libp2p.ForceReachabilityPublic(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer relayHost.Close()
	acl := &flakyRelayACL{allowed: map[peer.ID]bool{clientPeerID: true}, rejectReserveCount: 1}
	relay, err := relayv2.New(relayHost, relayv2.WithACL(acl), relayv2.WithResources(relayv2.DefaultResources()))
	if err != nil {
		t.Fatal(err)
	}
	defer relay.Close()
	relayAddress := fmt.Sprintf("%s/p2p/%s", relayHost.Addrs()[0].String(), relayHost.ID().String())
	logs := captureStandardLog(t)
	client, err := NewLibp2p(ctx, Config{
		IdentityPath:    clientKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:    []string{relayAddress},
		ForcePrivate:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	waitCtx, waitCancel := context.WithTimeout(ctx, 6*time.Second)
	started := time.Now()
	address, err := client.WaitForRelayAddress(waitCtx)
	waitCancel()
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("WaitForRelayAddress after a transient refusal: %v", err)
	}
	want := relayAddress + "/p2p-circuit/p2p/" + clientID
	if address != want {
		t.Fatalf("relay address = %q, want %q", address, want)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("reservation recovered too slowly: %s", elapsed)
	}
	if got := acl.attempts(); got != 2 {
		t.Fatalf("reservation attempts = %d, want 2 (one refusal then success)", got)
	}
	output := logs.String()
	if !strings.Contains(output, "loom relay reservation failed relay="+relayHost.ID().String()+" attempt=1 category=reservation_PERMISSION_DENIED") {
		t.Fatalf("missing address-free failure log: %q", output)
	}
	if !strings.Contains(output, "loom relay reservation established relay="+relayHost.ID().String()+" classification=static") {
		t.Fatalf("missing recovery log: %q", output)
	}
	requireNoPrivateAddressInLog(t, "transient reservation failure", output)
}

// TestStaticRelayProbeWithdrawsAndRecovers verifies active probing: after the
// relay disappears the advertised circuit address is withdrawn within the
// probe window, and after the relay restarts with the same identity/address
// the client re-reserves, republishes the address, and relayed traffic works.
func TestStaticRelayProbeWithdrawsAndRecovers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientKey := filepath.Join(directory, "client.key")
	proberKey := filepath.Join(directory, "prober.key")
	clientID := identityID(t, clientKey)
	proberID := identityID(t, proberKey)
	relayConfig := Config{
		IdentityPath:    filepath.Join(directory, "relay.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		NATService:      true,
		AllowedPeers:    []string{clientID, proberID},
	}
	relay, err := NewLibp2p(ctx, relayConfig)
	if err != nil {
		t.Fatal(err)
	}
	relayAddress := relay.ListenAddresses()[0]
	relayInfo, err := peer.AddrInfoFromString(relayAddress)
	if err != nil {
		t.Fatal(err)
	}
	bindAddress := relayInfo.Addrs[0].String()
	client, err := NewLibp2p(ctx, Config{
		IdentityPath:       clientKey,
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:       []string{relayAddress},
		ForcePrivate:       true,
		RelayProbeInterval: 150 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	circuitAddress := relayAddress + "/p2p-circuit/p2p/" + clientID
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	got, err := client.WaitForRelayAddress(waitCtx)
	waitCancel()
	if err != nil {
		t.Fatalf("initial WaitForRelayAddress: %v", err)
	}
	if got != circuitAddress {
		t.Fatalf("relay address = %q, want %q", got, circuitAddress)
	}
	if !containsString(client.ListenAddresses(), circuitAddress) {
		t.Fatalf("client listen addresses %v omit %q", client.ListenAddresses(), circuitAddress)
	}
	if err := relay.Close(); err != nil {
		t.Fatal(err)
	}
	waitForCondition(t, 5*time.Second, "circuit address withdrawn after relay loss", func() bool {
		return !containsString(client.ListenAddresses(), circuitAddress)
	})
	// Restart the relay with the same identity and listen address so the peer
	// ID and published circuit address are identical.
	restartConfig := relayConfig
	restartConfig.ListenAddresses = []string{bindAddress}
	var restarted Transport
	var startErr error
	startDeadline := time.Now().Add(5 * time.Second)
	for {
		restarted, startErr = NewLibp2p(ctx, restartConfig)
		if startErr == nil {
			break
		}
		if time.Now().After(startDeadline) {
			t.Fatalf("restart relay: %v", startErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
	defer restarted.Close()
	if restarted.ListenAddresses()[0] != relayAddress {
		t.Fatalf("restarted relay address = %q, want %q", restarted.ListenAddresses()[0], relayAddress)
	}
	waitForCondition(t, 15*time.Second, "circuit address republished after relay recovery", func() bool {
		return containsString(client.ListenAddresses(), circuitAddress)
	})
	prober, err := NewLibp2p(ctx, Config{
		IdentityPath:    proberKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer prober.Close()
	pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
	_, err = prober.Ping(pingCtx, circuitAddress)
	pingCancel()
	if err != nil {
		t.Fatalf("ping through recovered static relay: %v", err)
	}
	if status := restarted.(*libp2pTransport).RelayStatus(); status.ActiveReservations < 1 {
		t.Fatalf("restarted relay has no active reservations: %+v", status)
	}
}

// TestStaticRelayDualStackCircuitAddresses verifies that multiple --relay
// addresses for the same relay peer (TCP and UDP/QUIC) are merged into one
// reservation loop and that both circuit addresses are published and usable.
func TestStaticRelayDualStackCircuitAddresses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientKey := filepath.Join(directory, "client.key")
	proberKey := filepath.Join(directory, "prober.key")
	clientID := identityID(t, clientKey)
	proberID := identityID(t, proberKey)
	relay, err := NewLibp2p(ctx, Config{
		IdentityPath:    filepath.Join(directory, "relay.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1", "/ip4/127.0.0.1/tcp/0"},
		ForcePublic:     true,
		RelayService:    true,
		AllowedPeers:    []string{clientID, proberID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relay.Close()
	var relayAddresses []string
	for _, address := range relay.ListenAddresses() {
		if strings.HasPrefix(address, "/ip4/127.0.0.1/") {
			relayAddresses = append(relayAddresses, address)
		}
	}
	if len(relayAddresses) != 2 {
		t.Fatalf("relay listen addresses = %v, want one TCP and one UDP/QUIC address", relay.ListenAddresses())
	}
	var hasTCP, hasUDP bool
	for _, address := range relayAddresses {
		hasTCP = hasTCP || strings.Contains(address, "/tcp/")
		hasUDP = hasUDP || strings.Contains(address, "/udp/")
	}
	if !hasTCP || !hasUDP {
		t.Fatalf("relay listen addresses = %v, want both TCP and UDP/QUIC", relayAddresses)
	}
	client, err := NewLibp2p(ctx, Config{
		IdentityPath:    clientKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:    relayAddresses,
		ForcePrivate:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	wantCircuit := make([]string, 0, len(relayAddresses))
	for _, address := range relayAddresses {
		wantCircuit = append(wantCircuit, address+"/p2p-circuit/p2p/"+clientID)
	}
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	got, err := client.WaitForRelayAddress(waitCtx)
	waitCancel()
	if err != nil {
		t.Fatalf("WaitForRelayAddress: %v", err)
	}
	if got != wantCircuit[0] && got != wantCircuit[1] {
		t.Fatalf("relay address = %q, want one of %v", got, wantCircuit)
	}
	waitForCondition(t, 5*time.Second, "both TCP and UDP circuit addresses published", func() bool {
		addresses := client.ListenAddresses()
		return containsString(addresses, wantCircuit[0]) && containsString(addresses, wantCircuit[1])
	})
	status := relay.(*libp2pTransport).RelayStatus()
	if status.ActiveReservations != 1 || status.ReservationsOpenedTotal != 1 {
		t.Fatalf("relay status with two addresses for one peer = %+v, want a single reservation", status)
	}
	prober, err := NewLibp2p(ctx, Config{
		IdentityPath:    proberKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer prober.Close()
	for _, circuitAddress := range wantCircuit {
		pingCtx, pingCancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := prober.Ping(pingCtx, circuitAddress)
		pingCancel()
		if err != nil {
			t.Fatalf("ping via circuit address %q: %v", circuitAddress, err)
		}
	}
}

// TestClearDialBackoff verifies that the swarm dial backoff for a relay peer is
// cleared before retries so recovery is not delayed by the quadratic backoff.
func TestClearDialBackoff(t *testing.T) {
	directory := t.TempDir()
	node, err := NewLibp2p(context.Background(), Config{
		IdentityPath:    filepath.Join(directory, "node.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	transport := node.(*libp2pTransport)
	concrete, ok := transport.host.Network().(*swarm.Swarm)
	if !ok {
		t.Fatal("host network is not a swarm")
	}
	peerID, err := peer.Decode(identityID(t, filepath.Join(directory, "relay.key")))
	if err != nil {
		t.Fatal(err)
	}
	address := ma.StringCast("/ip4/127.0.0.1/udp/40001/quic-v1")
	concrete.Backoff().AddBackoff(peerID, address)
	if !concrete.Backoff().Backoff(peerID, address) {
		t.Fatal("expected a dial backoff entry before clearing")
	}
	transport.clearDialBackoff(peerID)
	if concrete.Backoff().Backoff(peerID, address) {
		t.Fatal("clearDialBackoff did not clear the relay peer dial backoff")
	}
}

// TestStaticRelayPublishesLearnedPublicAddresses verifies that publicly
// routable addresses learned for the relay (as identify does in production)
// are added to the published circuit addresses on refresh/probe, while
// configured private/loopback addresses remain published.
func TestStaticRelayPublishesLearnedPublicAddresses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientKey := filepath.Join(directory, "client.key")
	clientID := identityID(t, clientKey)
	proberID := identityID(t, filepath.Join(directory, "prober.key"))
	relay, err := NewLibp2p(ctx, Config{
		IdentityPath:    filepath.Join(directory, "relay.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		AllowedPeers:    []string{clientID, proberID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relay.Close()
	relayAddress := relay.ListenAddresses()[0]
	relayInfo, err := peer.AddrInfoFromString(relayAddress)
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewLibp2p(ctx, Config{
		IdentityPath:       clientKey,
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:       []string{relayAddress},
		ForcePrivate:       true,
		RelayProbeInterval: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	configuredCircuit := relayAddress + "/p2p-circuit/p2p/" + clientID
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	if got, err := client.WaitForRelayAddress(waitCtx); err != nil || got != configuredCircuit {
		waitCancel()
		t.Fatalf("initial WaitForRelayAddress = %q, %v; want %q", got, err, configuredCircuit)
	}
	waitCancel()
	learned := ma.StringCast("/ip4/1.1.1.1/udp/44001/quic-v1")
	if !manet.IsPublicAddr(learned) {
		t.Fatalf("test address %s is not classified as public", learned)
	}
	transport := client.(*libp2pTransport)
	transport.host.Peerstore().AddAddr(relayInfo.ID, learned, peerstore.PermanentAddrTTL)
	learnedCircuit := learned.Encapsulate(ma.StringCast("/p2p/"+relayInfo.ID.String()+"/p2p-circuit")).String() + "/p2p/" + clientID
	waitForCondition(t, 5*time.Second, "learned public relay address published as a circuit address", func() bool {
		return containsString(client.ListenAddresses(), learnedCircuit)
	})
	if !containsString(client.ListenAddresses(), configuredCircuit) {
		t.Fatalf("configured relay address %q was dropped after adding the learned address", configuredCircuit)
	}
}

func TestRelayProbeIntervalDefaultsAndValidation(t *testing.T) {
	directory := t.TempDir()
	newNode := func(name string, config Config) *libp2pTransport {
		t.Helper()
		config.IdentityPath = filepath.Join(directory, name+".key")
		config.ListenAddresses = []string{"/ip4/127.0.0.1/udp/0/quic-v1"}
		node, err := NewLibp2p(context.Background(), config)
		if err != nil {
			t.Fatalf("NewLibp2p(%s): %v", name, err)
		}
		t.Cleanup(func() { _ = node.Close() })
		return node.(*libp2pTransport)
	}
	if got := newNode("default", Config{}).relayProbeEvery; got != 30*time.Second {
		t.Fatalf("default relay probe interval = %s, want 30s", got)
	}
	if got := newNode("probe", Config{RelayProbeInterval: 2 * time.Second}).relayProbeEvery; got != 2*time.Second {
		t.Fatalf("configured relay probe interval = %s, want 2s", got)
	}
	if got := newNode("health", Config{RelayHealthInterval: 5 * time.Second}).relayProbeEvery; got != 5*time.Second {
		t.Fatalf("relay probe fallback to health interval = %s, want 5s", got)
	}
	if got := newNode("both", Config{RelayHealthInterval: 5 * time.Second, RelayProbeInterval: 2 * time.Second}).relayProbeEvery; got != 2*time.Second {
		t.Fatalf("relay probe interval should prefer RelayProbeInterval, got %s", got)
	}
	_, err := NewLibp2p(context.Background(), Config{
		IdentityPath:       filepath.Join(directory, "bad-probe.key"),
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		RelayProbeInterval: -time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "relay probe interval") {
		t.Fatalf("negative probe interval error = %v, want relay probe interval validation", err)
	}
	_, err = NewLibp2p(context.Background(), Config{
		IdentityPath:        filepath.Join(directory, "bad-health.key"),
		ListenAddresses:     []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		RelayHealthInterval: -time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "relay health interval") {
		t.Fatalf("negative health interval error = %v, want relay health interval validation", err)
	}
}
