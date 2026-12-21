package main

import (
	"context"
	"encoding/json"
	"flag"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
)

func TestCommonFlagsRetainRepeatedAddresses(t *testing.T) {
	flags := flag.NewFlagSet("test", flag.ContinueOnError)
	common := addCommonFlags(flags)
	err := flags.Parse([]string{
		"--listen", "/ip4/0.0.0.0/udp/44001/quic-v1",
		"--listen", "/ip4/0.0.0.0/tcp/44001",
		"--advertise", "/dns4/relay.example.com/udp/44001/quic-v1",
		"--relay", "/dns4/relay.example.com/udp/44001/quic-v1/p2p/relay-id",
		"--hole-punch",
	})
	if err != nil {
		t.Fatal(err)
	}
	config := common.config()
	if len(config.ListenAddresses) != 2 {
		t.Fatalf("listen addresses were not retained: %v", config.ListenAddresses)
	}
	if len(config.AdvertiseAddresses) != 1 || len(config.StaticRelays) != 1 {
		t.Fatalf("advertise/relay addresses were not retained: %+v", config)
	}
	if !config.EnableHolePunching || !config.ForcePrivate {
		t.Fatalf("flags were not applied: %+v", config)
	}
}

func relayTestPeerID(t *testing.T) string {
	t.Helper()
	key, err := transport.LoadOrCreateIdentity(filepath.Join(t.TempDir(), "peer.key"))
	if err != nil {
		t.Fatal(err)
	}
	id, err := transport.NodeIDFromIdentity(key)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestRelayOptionDefaults(t *testing.T) {
	options, err := parseRelayOptions([]string{"--allow-peer", relayTestPeerID(t)})
	if err != nil {
		t.Fatal(err)
	}
	config := options.config
	if !config.ForcePublic || !config.RelayService || !config.NATService || config.ForcePrivate {
		t.Fatalf("relay reachability flags = %+v", config)
	}
	if config.MaxRelayReservations != 32 || config.MaxRelayReservationsPerIP != 8 || config.MaxRelayReservationsPerASN != 32 ||
		config.MaxRelayReservationsPerPeer != 1 {
		t.Fatalf("default relay limits = total %d per-ip %d per-asn %d per-peer %d; want 32/8/32/1",
			config.MaxRelayReservations, config.MaxRelayReservationsPerIP, config.MaxRelayReservationsPerASN, config.MaxRelayReservationsPerPeer)
	}
	if config.RelayReservationTTL != time.Hour || config.RelayMaxCircuits != 16 || options.healthInterval != time.Minute {
		t.Fatalf("default ttl/circuits/health = %s/%d/%s; want 1h/16/1m",
			config.RelayReservationTTL, config.RelayMaxCircuits, options.healthInterval)
	}
}

func TestRelayOptionsExplicit(t *testing.T) {
	options, err := parseRelayOptions([]string{
		"--allow-peer", relayTestPeerID(t),
		"--relay-reservations", "128",
		"--relay-reservations-per-ip", "64",
		"--relay-reservations-per-asn", "48",
		"--relay-reservations-per-peer", "2",
		"--relay-reservation-ttl", "15m",
		"--relay-max-circuits", "32",
		"--relay-health-interval", "30s",
		"--relay-duration", "24h",
		"--relay-bytes", "8589934592",
	})
	if err != nil {
		t.Fatal(err)
	}
	config := options.config
	if config.MaxRelayReservations != 128 || config.MaxRelayReservationsPerIP != 64 || config.MaxRelayReservationsPerASN != 48 ||
		config.MaxRelayReservationsPerPeer != 2 {
		t.Fatalf("explicit relay limits were not applied: %+v", config)
	}
	if config.RelayReservationTTL != 15*time.Minute || config.RelayMaxCircuits != 32 || config.RelayConnectionDuration != 24*time.Hour ||
		config.RelayConnectionBytes != 8589934592 || options.healthInterval != 30*time.Second {
		t.Fatalf("explicit relay durations were not applied: %+v / health %s", config, options.healthInterval)
	}
}

func TestRelayFlagsRejectInvalidLimits(t *testing.T) {
	directory := t.TempDir()
	keyPath := filepath.Join(directory, "relay.key")
	key, err := transport.LoadOrCreateIdentity(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	nodeID, err := transport.NodeIDFromIdentity(key)
	if err != nil {
		t.Fatal(err)
	}
	base := []string{"relay", "--identity", keyPath, "--listen", "/ip4/127.0.0.1/udp/0/quic-v1", "--allow-peer", nodeID}
	tests := []struct {
		name string
		args []string
		want string
	}{
		{"negative reservations", []string{"--relay-reservations", "-1"}, "max relay reservations"},
		{"negative per ip", []string{"--relay-reservations-per-ip", "-1"}, "per IP"},
		{"negative per asn", []string{"--relay-reservations-per-asn", "-1"}, "per ASN"},
		{"negative per peer", []string{"--relay-reservations-per-peer", "-1"}, "per peer"},
		{"short ttl", []string{"--relay-reservation-ttl", "500ms"}, "at least 1s"},
		{"negative max circuits", []string{"--relay-max-circuits", "-1"}, "max circuits"},
		{"negative health interval", []string{"--relay-health-interval", "-1s"}, "health interval"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			arguments := append(append([]string{}, base...), test.args...)
			err := run(arguments)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("run(%v) error = %v, want substring %q", test.args, err, test.want)
			}
		})
	}
}

func TestRelayStartupOutputReportsEffectiveLimits(t *testing.T) {
	options, err := parseRelayOptions([]string{
		"--allow-peer", relayTestPeerID(t),
		"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		"--relay-reservations", "128",
		"--relay-reservations-per-ip", "64",
		"--relay-reservations-per-asn", "48",
		"--relay-reservations-per-peer", "2",
		"--relay-reservation-ttl", "15m",
		"--relay-health-interval", "30s",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	node, err := transport.NewLibp2p(ctx, options.config)
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	output := relayStartupOutput(node, options.healthInterval)
	if output["role"] != "relay" || output["relay_health_interval"] != "30s" {
		t.Fatalf("unexpected relay startup output: %+v", output)
	}
	encoded, err := json.Marshal(output)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		NodeID          string   `json:"node_id"`
		ListenAddresses []string `json:"listen_addresses"`
		RelayLimits     struct {
			MaxReservations                  int    `json:"max_reservations"`
			MaxReservationsPerIP             int    `json:"max_reservations_per_ip"`
			MaxReservationsPerASN            int    `json:"max_reservations_per_asn"`
			MaxReservationsPerPeerConfigured int    `json:"max_reservations_per_peer_configured"`
			MaxReservationsPerPeerEffective  int    `json:"max_reservations_per_peer_effective"`
			ReservationTTL                   string `json:"reservation_ttl"`
		} `json:"relay_limits"`
	}
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.NodeID == "" || len(decoded.ListenAddresses) != 1 {
		t.Fatalf("relay startup output lacks node identity: %s", encoded)
	}
	limits := decoded.RelayLimits
	if limits.MaxReservations != 128 || limits.MaxReservationsPerIP != 64 || limits.MaxReservationsPerASN != 48 ||
		limits.MaxReservationsPerPeerConfigured != 2 || limits.MaxReservationsPerPeerEffective != 1 ||
		limits.ReservationTTL != "15m0s" {
		t.Fatalf("unexpected relay_limits in startup output: %s", encoded)
	}
	if strings.Contains(string(encoded), "p2p-circuit") {
		t.Fatalf("relay startup output leaked address material beyond listen addresses: %s", encoded)
	}
}
