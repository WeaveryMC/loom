package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	circuitv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	pbv2 "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/pb"
)

func TestRelayResourcesDefaultsAndOverrides(t *testing.T) {
	defaults, err := relayResources(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if defaults.MaxReservations != 32 || defaults.MaxReservationsPerIP != 8 || defaults.MaxReservationsPerASN != 32 || defaults.MaxReservationsPerPeer != 1 {
		t.Fatalf("default reservation limits = total %d, per-IP %d, per-ASN %d, per-peer %d; want 32/8/32/1",
			defaults.MaxReservations, defaults.MaxReservationsPerIP, defaults.MaxReservationsPerASN, defaults.MaxReservationsPerPeer)
	}
	if defaults.ReservationTTL != time.Hour || defaults.MaxCircuits != 16 {
		t.Fatalf("default ttl/max circuits = %s/%d, want 1h/16", defaults.ReservationTTL, defaults.MaxCircuits)
	}
	if defaults.Limit == nil || defaults.Limit.Duration != 15*time.Minute || defaults.Limit.Data != 64<<20 {
		t.Fatalf("default per-connection limit = %+v, want 15m/64MiB", defaults.Limit)
	}
	defaultLimits := relayLimitsFromResources(defaults)
	if defaultLimits.MaxReservationsPerPeerConfigured != 1 || defaultLimits.MaxReservationsPerPeerEffective != 1 {
		t.Fatalf("default per-peer limits = configured %d / effective %d, want 1/1",
			defaultLimits.MaxReservationsPerPeerConfigured, defaultLimits.MaxReservationsPerPeerEffective)
	}

	// Raising the total reservation count does not silently raise the per-IP
	// or per-ASN caps: operators must raise those explicitly for peers that
	// share a NAT, and the default stays at the go-libp2p values.
	large, err := relayResources(Config{MaxRelayReservations: 256})
	if err != nil {
		t.Fatal(err)
	}
	if large.MaxReservations != 256 || large.MaxReservationsPerIP != 8 || large.MaxReservationsPerASN != 32 {
		t.Fatalf("large reservation limits = %d/%d/%d, want 256/8/32",
			large.MaxReservations, large.MaxReservationsPerIP, large.MaxReservationsPerASN)
	}

	explicit, err := relayResources(Config{
		MaxRelayReservations:        100,
		MaxRelayReservationsPerIP:   12,
		MaxRelayReservationsPerASN:  24,
		MaxRelayReservationsPerPeer: 2,
		RelayReservationTTL:         10 * time.Minute,
		RelayMaxCircuits:            4,
		RelayConnectionDuration:     24 * time.Hour,
		RelayConnectionBytes:        8 << 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	if explicit.MaxReservations != 100 || explicit.MaxReservationsPerIP != 12 || explicit.MaxReservationsPerASN != 24 || explicit.MaxReservationsPerPeer != 2 {
		t.Fatalf("explicit reservation limits = %d/%d/%d/%d, want 100/12/24/2",
			explicit.MaxReservations, explicit.MaxReservationsPerIP, explicit.MaxReservationsPerASN, explicit.MaxReservationsPerPeer)
	}
	if explicit.ReservationTTL != 10*time.Minute || explicit.MaxCircuits != 4 {
		t.Fatalf("explicit ttl/max circuits = %s/%d, want 10m/4", explicit.ReservationTTL, explicit.MaxCircuits)
	}
	if explicit.Limit.Duration != 24*time.Hour || explicit.Limit.Data != 8<<30 {
		t.Fatalf("explicit per-connection limit = %+v, want 24h/8GiB", explicit.Limit)
	}
	explicitLimits := relayLimitsFromResources(explicit)
	if explicitLimits.MaxReservationsPerPeerConfigured != 2 || explicitLimits.MaxReservationsPerPeerEffective != 1 {
		t.Fatalf("explicit per-peer limits = configured %d / effective %d, want 2/1",
			explicitLimits.MaxReservationsPerPeerConfigured, explicitLimits.MaxReservationsPerPeerEffective)
	}

	invalid := []struct {
		name   string
		config Config
		want   string
	}{
		{"negative total", Config{MaxRelayReservations: -1}, "max relay reservations"},
		{"negative per ip", Config{MaxRelayReservationsPerIP: -1}, "per IP"},
		{"negative per asn", Config{MaxRelayReservationsPerASN: -1}, "per ASN"},
		{"negative per peer", Config{MaxRelayReservationsPerPeer: -1}, "per peer"},
		{"short ttl", Config{RelayReservationTTL: 500 * time.Millisecond}, "at least 1s"},
		{"negative ttl", Config{RelayReservationTTL: -time.Second}, "at least 1s"},
		{"negative max circuits", Config{RelayMaxCircuits: -1}, "max circuits"},
		{"negative duration", Config{RelayConnectionDuration: -time.Second}, "duration"},
		{"negative bytes", Config{RelayConnectionBytes: -1}, "bytes"},
	}
	for _, test := range invalid {
		t.Run(test.name, func(t *testing.T) {
			if _, err := relayResources(test.config); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("relayResources error = %v, want substring %q", err, test.want)
			}
		})
	}

	// JSON/status renderings expose duration strings and no address material.
	encoded, err := json.Marshal(defaultLimits)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded["reservation_ttl"] != "1h0m0s" || decoded["limit_duration"] != "15m0s" ||
		decoded["max_reservations_per_ip"] != float64(8) || decoded["max_reservations_per_asn"] != float64(32) ||
		decoded["max_reservations_per_peer_configured"] != float64(1) || decoded["max_reservations_per_peer_effective"] != float64(1) {
		t.Fatalf("unexpected relay_limits JSON: %s", encoded)
	}
	if strings.Contains(string(encoded), "/ip4/") || strings.Contains(string(encoded), "p2p-circuit") {
		t.Fatalf("relay_limits JSON leaked address material: %s", encoded)
	}
}

func TestRelayHealthIntervalValidation(t *testing.T) {
	directory := t.TempDir()
	_, err := NewLibp2p(context.Background(), Config{
		IdentityPath:        filepath.Join(t.TempDir(), "relay.key"),
		ListenAddresses:     []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:         true,
		RelayService:        true,
		AllowedPeers:        []string{identityID(t, filepath.Join(directory, "client.key"))},
		RelayHealthInterval: -time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "health interval") {
		t.Fatalf("negative health interval error = %v, want health interval validation", err)
	}
}

func TestRelayRefreshDelay(t *testing.T) {
	cases := []struct {
		name      string
		remaining time.Duration
		want      time.Duration
	}{
		{"one hour", time.Hour, time.Hour - 30*time.Second},
		{"ten seconds", 10 * time.Second, 10*time.Second - 10*time.Second/3},
		{"three seconds", 3 * time.Second, 2 * time.Second},
		{"two seconds", 2 * time.Second, 2*time.Second - 2*time.Second/3},
		{"tiny positive", 200 * time.Millisecond, time.Second},
		{"expired", 0, time.Second},
		{"negative", -time.Second, time.Second},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := relayRefreshDelay(test.remaining); got != test.want {
				t.Fatalf("relayRefreshDelay(%s) = %s, want %s", test.remaining, got, test.want)
			}
		})
	}
}

func TestRelayStatusDisabledWithoutRelayService(t *testing.T) {
	node, err := NewLibp2p(context.Background(), Config{
		IdentityPath:    filepath.Join(t.TempDir(), "node.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	if status := node.(*libp2pTransport).RelayStatus(); status.Enabled || status.ActiveReservations != 0 {
		t.Fatalf("non-relay transport reported enabled relay status: %+v", status)
	}
}

func TestRelayRefusalLogRateLimit(t *testing.T) {
	limits := RelayLimits{
		MaxReservations:                  32,
		MaxReservationsPerIP:             8,
		MaxReservationsPerASN:            32,
		MaxReservationsPerPeerConfigured: 1,
		MaxReservationsPerPeerEffective:  1,
		ReservationTTL:                   time.Hour,
	}
	metrics := newRelayMetrics(limits)
	now := time.Unix(1000, 0)
	metrics.now = func() time.Time { return now }
	var lines []string
	metrics.logf = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }

	metrics.ReservationAllowed(false)
	metrics.ReservationRequestHandled(pbv2.Status_RESERVATION_REFUSED)
	metrics.ReservationRequestHandled(pbv2.Status_RESERVATION_REFUSED)
	metrics.ReservationRequestHandled(pbv2.Status_PERMISSION_DENIED)
	if len(lines) != 1 {
		t.Fatalf("refusal log lines = %d, want 1 (rate limited): %v", len(lines), lines)
	}
	if !strings.Contains(lines[0], "LOOM_RELAY_HEALTH event=reservation_refused status=RESERVATION_REFUSED category=constraint") ||
		!strings.Contains(lines[0], "active_reservations=1") ||
		!strings.Contains(lines[0], "max_reservations_per_ip=8") ||
		!strings.Contains(lines[0], "max_reservations_per_peer_effective=1") ||
		!strings.Contains(lines[0], "suppressed=0") {
		t.Fatalf("unexpected refusal log line: %q", lines[0])
	}

	now = now.Add(defaultRelayRefusalLogInterval)
	metrics.ReservationRequestHandled(pbv2.Status_RESOURCE_LIMIT_EXCEEDED)
	if len(lines) != 2 {
		t.Fatalf("refusal log lines after interval = %d, want 2", len(lines))
	}
	if !strings.Contains(lines[1], "status=RESOURCE_LIMIT_EXCEEDED category=resource_limit") || !strings.Contains(lines[1], "suppressed=2") {
		t.Fatalf("unexpected second refusal log line: %q", lines[1])
	}

	snapshot := metrics.snapshot()
	if snapshot.ReservationRequestsRejected != 4 || snapshot.ReservationRejectionsConstraint != 2 ||
		snapshot.ReservationRejectionsPermission != 1 || snapshot.ReservationRejectionsResourceLimit != 1 ||
		snapshot.ActiveReservations != 1 {
		t.Fatalf("unexpected refusal counters: %+v", snapshot)
	}
}

// TestRelayDefaultReservationLimitMatchesGoLibp2p proves the default per-IP
// limit remains the go-libp2p value of 8: eight approved peers reserving from
// the same loopback IP succeed and the ninth is refused with a constraint
// status. The refusal is logged with a category but no IP address.
func TestRelayDefaultReservationLimitMatchesGoLibp2p(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	directory := t.TempDir()
	const clients = 9
	clientIDs := make([]string, 0, clients)
	for index := 0; index < clients; index++ {
		clientIDs = append(clientIDs, identityID(t, filepath.Join(directory, fmt.Sprintf("client-%d.key", index))))
	}
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:    filepath.Join(directory, "relay.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		NATService:      true,
		AllowedPeers:    clientIDs,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayInfo, err := peer.AddrInfoFromString(relayNode.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	reserve := func(index int) (Transport, error) {
		client, err := NewLibp2p(ctx, Config{
			IdentityPath:    filepath.Join(directory, fmt.Sprintf("client-%d.key", index)),
			ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_, reserveErr := circuitv2.Reserve(ctx, client.(*libp2pTransport).host, *relayInfo)
		return client, reserveErr
	}
	for index := 0; index < 8; index++ {
		client, err := reserve(index)
		if err != nil {
			t.Fatalf("reservation %d within the default per-IP limit: %v", index, err)
		}
		defer client.Close()
	}
	logs := captureStandardLog(t)
	client, err := reserve(8)
	if client != nil {
		defer client.Close()
	}
	var reservationErr circuitv2.ReservationError
	if !errors.As(err, &reservationErr) || reservationErr.Status != pbv2.Status_RESERVATION_REFUSED {
		t.Fatalf("ninth reservation error = %v, want reservation_RESERVATION_REFUSED", err)
	}
	line := logs.String()
	if !strings.Contains(line, "LOOM_RELAY_HEALTH event=reservation_refused status=RESERVATION_REFUSED category=constraint") ||
		!strings.Contains(line, "max_reservations_per_ip=8") {
		t.Fatalf("missing address-free refusal log: %q", line)
	}
	requireNoPrivateAddressInLog(t, "refusal", line)
	status := relayNode.(*libp2pTransport).RelayStatus()
	if status.ActiveReservations != 8 || status.ReservationRequestsOK != 8 || status.ReservationRequestsRejected != 1 ||
		status.ReservationRejectionsConstraint != 1 {
		t.Fatalf("relay status after default per-IP rejection = %+v", status)
	}
	if status.Limits.MaxReservationsPerIP != 8 || status.Limits.MaxReservationsPerASN != 32 {
		t.Fatalf("unexpected default limits: %+v", status.Limits)
	}
}

// TestRelayRaisedPerIPLimitAdmitsSharedNAT proves the production fix: raising
// --relay-reservations-per-ip lets nine approved peers behind the same IP all
// hold reservations.
func TestRelayRaisedPerIPLimitAdmitsSharedNAT(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	directory := t.TempDir()
	const clients = 9
	clientIDs := make([]string, 0, clients)
	for index := 0; index < clients; index++ {
		clientIDs = append(clientIDs, identityID(t, filepath.Join(directory, fmt.Sprintf("client-%d.key", index))))
	}
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:              filepath.Join(directory, "relay.key"),
		ListenAddresses:           []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:               true,
		RelayService:              true,
		NATService:                true,
		AllowedPeers:              clientIDs,
		MaxRelayReservations:      64,
		MaxRelayReservationsPerIP: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayInfo, err := peer.AddrInfoFromString(relayNode.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < clients; index++ {
		client, err := NewLibp2p(ctx, Config{
			IdentityPath:    filepath.Join(directory, fmt.Sprintf("client-%d.key", index)),
			ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if _, err := circuitv2.Reserve(ctx, client.(*libp2pTransport).host, *relayInfo); err != nil {
			t.Fatalf("client %d reservation with raised per-IP limit: %v", index, err)
		}
	}
	status := relayNode.(*libp2pTransport).RelayStatus()
	if status.ActiveReservations != clients || status.ReservationRequestsOK != clients || status.ReservationRequestsRejected != 0 {
		t.Fatalf("relay status after raised per-IP reservations = %+v", status)
	}
	if status.Limits.MaxReservationsPerIP != 64 || status.Limits.MaxReservations != 64 {
		t.Fatalf("unexpected raised limits: %+v", status.Limits)
	}
}

func TestRelayReservationPerIPLimitAndCleanup(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientIDs := make([]string, 0, 3)
	for index := 0; index < 3; index++ {
		clientIDs = append(clientIDs, identityID(t, filepath.Join(directory, fmt.Sprintf("client-%d.key", index))))
	}
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:              filepath.Join(directory, "relay.key"),
		ListenAddresses:           []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:               true,
		RelayService:              true,
		NATService:                true,
		AllowedPeers:              clientIDs,
		MaxRelayReservations:      16,
		MaxRelayReservationsPerIP: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayInfo, err := peer.AddrInfoFromString(relayNode.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	clients := make([]Transport, 3)
	for index := range clients {
		client, err := NewLibp2p(ctx, Config{
			IdentityPath:    filepath.Join(directory, fmt.Sprintf("client-%d.key", index)),
			ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		clients[index] = client
		defer func(index int) {
			if clients[index] != nil {
				_ = clients[index].Close()
			}
		}(index)
	}
	reserve := func(client Transport) error {
		_, err := circuitv2.Reserve(ctx, client.(*libp2pTransport).host, *relayInfo)
		return err
	}
	if err := reserve(clients[0]); err != nil {
		t.Fatalf("first reservation: %v", err)
	}
	if err := reserve(clients[1]); err != nil {
		t.Fatalf("second reservation: %v", err)
	}
	err = reserve(clients[2])
	var reservationErr circuitv2.ReservationError
	if !errors.As(err, &reservationErr) || reservationErr.Status != pbv2.Status_RESERVATION_REFUSED {
		t.Fatalf("third reservation error = %v, want reservation_RESERVATION_REFUSED", err)
	}
	status := relayNode.(*libp2pTransport).RelayStatus()
	if status.ActiveReservations != 2 || status.ReservationsOpenedTotal != 2 || status.ReservationRequestsOK != 2 ||
		status.ReservationRequestsRejected != 1 || status.ReservationRejectionsConstraint != 1 || status.ReservationRejectionsPermission != 0 {
		t.Fatalf("relay status after per-IP rejection = %+v", status)
	}
	if status.Limits.MaxReservationsPerIP != 2 || status.Limits.MaxReservations != 16 {
		t.Fatalf("unexpected configured limits: %+v", status.Limits)
	}

	logs := captureStandardLog(t)
	relayNode.(*libp2pTransport).logRelayHealth()
	line := logs.String()
	if !strings.Contains(line, "LOOM_RELAY_HEALTH event=status") || !strings.Contains(line, "active_reservations=2") ||
		!strings.Contains(line, "reservation_rejections_constraint=1") || !strings.Contains(line, "max_reservations_per_ip=2") ||
		!strings.Contains(line, "max_reservations_per_peer_configured=1") || !strings.Contains(line, "max_reservations_per_peer_effective=1") {
		t.Fatalf("unexpected relay health log: %q", line)
	}
	requireNoPrivateAddressInLog(t, "relay health", line)

	// Closing the first client releases its reservation and its per-IP slot.
	if err := clients[0].Close(); err != nil {
		t.Fatal(err)
	}
	clients[0] = nil
	deadline := time.Now().Add(10 * time.Second)
	for {
		if err := reserve(clients[2]); err == nil {
			break
		} else if time.Now().After(deadline) {
			t.Fatalf("reservation after client disconnect: %v", err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	status = relayNode.(*libp2pTransport).RelayStatus()
	if status.ActiveReservations != 2 || status.ReservationsOpenedTotal != 3 || status.ReservationsClosedTotal < 1 {
		t.Fatalf("relay status after cleanup and re-reservation = %+v", status)
	}
}

// TestRelayReservationTTLExpiry proves the cleanup strategy for stale
// reservations: a reservation expires after the configured TTL and the next
// Reserve call lazily reclaims the per-IP slot even while the old peer stays
// connected.
func TestRelayReservationTTLExpiry(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientIDs := make([]string, 0, 2)
	for index := 0; index < 2; index++ {
		clientIDs = append(clientIDs, identityID(t, filepath.Join(directory, fmt.Sprintf("client-%d.key", index))))
	}
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:              filepath.Join(directory, "relay.key"),
		ListenAddresses:           []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:               true,
		RelayService:              true,
		NATService:                true,
		AllowedPeers:              clientIDs,
		MaxRelayReservations:      8,
		MaxRelayReservationsPerIP: 1,
		RelayReservationTTL:       time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayInfo, err := peer.AddrInfoFromString(relayNode.ListenAddresses()[0])
	if err != nil {
		t.Fatal(err)
	}
	clients := make([]Transport, 2)
	for index := range clients {
		client, err := NewLibp2p(ctx, Config{
			IdentityPath:    filepath.Join(directory, fmt.Sprintf("client-%d.key", index)),
			ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		})
		if err != nil {
			t.Fatal(err)
		}
		clients[index] = client
		defer client.Close()
	}
	reserve := func(client Transport) error {
		_, err := circuitv2.Reserve(ctx, client.(*libp2pTransport).host, *relayInfo)
		return err
	}
	if err := reserve(clients[0]); err != nil {
		t.Fatalf("first reservation: %v", err)
	}
	var reservationErr circuitv2.ReservationError
	if err := reserve(clients[1]); !errors.As(err, &reservationErr) || reservationErr.Status != pbv2.Status_RESERVATION_REFUSED {
		t.Fatalf("reservation before TTL expiry = %v, want reservation_RESERVATION_REFUSED", err)
	}
	time.Sleep(1200 * time.Millisecond)
	if err := reserve(clients[1]); err != nil {
		t.Fatalf("reservation after TTL expiry: %v", err)
	}
	status := relayNode.(*libp2pTransport).RelayStatus()
	if status.ReservationRequestsOK != 2 || status.ReservationRequestsRejected != 1 || status.ReservationRejectionsConstraint != 1 {
		t.Fatalf("relay status after TTL expiry = %+v", status)
	}
	if status.Limits.ReservationTTL != time.Second {
		t.Fatalf("configured reservation ttl = %s, want 1s", status.Limits.ReservationTTL)
	}
}

func TestRelayDualStackListenAddresses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientID := identityID(t, filepath.Join(directory, "client.key"))
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:    filepath.Join(directory, "relay.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1", "/ip4/127.0.0.1/tcp/0"},
		ForcePublic:     true,
		RelayService:    true,
		NATService:      true,
		AllowedPeers:    []string{clientID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	var hasQUIC, hasTCP bool
	for _, address := range relayNode.ListenAddresses() {
		if strings.Contains(address, "/udp/") && strings.Contains(address, "/quic-v1") {
			hasQUIC = true
		}
		if strings.Contains(address, "/tcp/") {
			hasTCP = true
		}
	}
	if !hasQUIC || !hasTCP {
		t.Fatalf("relay listen addresses = %v, want both UDP/QUIC and TCP", relayNode.ListenAddresses())
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		status := relayNode.(*libp2pTransport).RelayStatus()
		if status.Enabled {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("relay status was not enabled: %+v", status)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestRelayLimitWarnings(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientID := identityID(t, filepath.Join(directory, "client.key"))
	logs := captureStandardLog(t)
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:                filepath.Join(directory, "relay.key"),
		ListenAddresses:             []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:                 true,
		RelayService:                true,
		NATService:                  true,
		AllowedPeers:                []string{clientID},
		MaxRelayReservationsPerPeer: 2,
		RelayReservationTTL:         2 * time.Second,
		RelayHealthInterval:         0,
	})
	if err != nil {
		t.Fatal(err)
	}
	output := logs.String()
	if err := relayNode.Close(); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(output, "loom relay warning max_reservations_per_peer_configured=2 exceeds 1") {
		t.Fatalf("missing per-peer warning: %q", output)
	}
	if !strings.Contains(output, "loom relay warning reservation_ttl=2s is shorter than the recommended 3m0s") {
		t.Fatalf("missing short TTL warning: %q", output)
	}
	if !strings.Contains(output, "loom relay limits max_reservations=32 max_reservations_per_ip=8 max_reservations_per_asn=32 max_reservations_per_peer_configured=2 max_reservations_per_peer_effective=1 reservation_ttl=2s") {
		t.Fatalf("missing relay limits startup log: %q", output)
	}
	requireNoPrivateAddressInLog(t, "relay limit warnings", output)
}

func TestRelayPeriodicHealthLogRedaction(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	clientID := identityID(t, filepath.Join(directory, "client.key"))
	logs := captureStandardLog(t)
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:        filepath.Join(directory, "relay.key"),
		ListenAddresses:     []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:         true,
		RelayService:        true,
		NATService:          true,
		AllowedPeers:        []string{clientID},
		RelayHealthInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if err := relayNode.Close(); err != nil {
		t.Fatal(err)
	}
	output := logs.String()
	if !strings.Contains(output, "loom relay limits max_reservations=32 max_reservations_per_ip=8 max_reservations_per_asn=32 max_reservations_per_peer_configured=1 max_reservations_per_peer_effective=1 reservation_ttl=1h0m0s") {
		t.Fatalf("missing relay limits startup log: %q", output)
	}
	if !strings.Contains(output, "LOOM_RELAY_HEALTH event=status enabled=true active_reservations=0") {
		t.Fatalf("missing periodic relay health log: %q", output)
	}
	requireNoPrivateAddressInLog(t, "relay logs", output)
}
