// Command loom-ingress is the public player TCP entry for B-route failover.
// It forwards each accepted player connection over a Loom libp2p stream to the
// current placement owner's game tunnel; it never parses Minecraft payloads.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/gameingress"
	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/WeaveryMC/loom/internal/transport"
	"github.com/libp2p/go-libp2p/core/peer"
)

type stringList []string

func (values *stringList) String() string { return strings.Join(*values, ",") }

func (values *stringList) Set(value string) error {
	if strings.TrimSpace(value) == "" {
		return errors.New("value cannot be empty")
	}
	*values = append(*values, value)
	return nil
}

type options struct {
	identity               string
	listen                 stringList
	advertise              stringList
	relays                 stringList
	holePunch              bool
	waitForRelay           time.Duration
	routes                 []gameingress.Route
	nodes                  map[string]string
	placementViewFile      string
	readyTTL               time.Duration
	clockSkew              time.Duration
	streamOpenTimeout      time.Duration
	maxConnections         int
	maxConnectionsPerIP    int
	maxConnectionsPerRoute int
	maxConnectionsPerNode  int
}

func parseRoute(value string) (gameingress.Route, error) {
	routeID, listenAddress, found := strings.Cut(value, "=")
	if !found {
		return gameingress.Route{}, fmt.Errorf("route %q must be route_id=listen_address", value)
	}
	routeID = strings.TrimSpace(routeID)
	listenAddress = strings.TrimSpace(listenAddress)
	if !ingress.IsNodeID(routeID) {
		return gameingress.Route{}, fmt.Errorf("invalid route id %q", routeID)
	}
	if listenAddress == "" {
		return gameingress.Route{}, fmt.Errorf("route %q requires a listen address", routeID)
	}
	return gameingress.Route{ID: routeID, ListenAddr: listenAddress}, nil
}

func parseNode(value string) (string, string, error) {
	nodeID, peerID, found := strings.Cut(value, "=")
	if !found {
		return "", "", fmt.Errorf("node %q must be node_id=peer_id", value)
	}
	nodeID = strings.TrimSpace(nodeID)
	peerID = strings.TrimSpace(peerID)
	if !ingress.IsNodeID(nodeID) {
		return "", "", fmt.Errorf("invalid node id %q", nodeID)
	}
	decoded, err := peer.Decode(peerID)
	if err != nil {
		return "", "", fmt.Errorf("node %s has invalid peer id: %w", nodeID, err)
	}
	return nodeID, decoded.String(), nil
}

func parseOptions(arguments []string) (options, error) {
	var parsed options
	parsed.nodes = make(map[string]string)
	flags := flag.NewFlagSet("loom-ingress", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.StringVar(&parsed.identity, "identity", "", "game-tunnel ingress libp2p identity key path (required; use a dedicated key)")
	flags.Var(&parsed.listen, "listen", "ingress libp2p listener multiaddr; repeat for multiple (default loopback ephemeral)")
	flags.Var(&parsed.advertise, "advertise", "public ingress libp2p multiaddr to advertise; repeat for multiple")
	flags.Var(&parsed.relays, "relay", "static Loom relay multiaddr; repeat for multiple")
	flags.BoolVar(&parsed.holePunch, "hole-punch", false, "enable DCUtR hole punching")
	flags.DurationVar(&parsed.waitForRelay, "wait-for-relay", 30*time.Second, "when --relay is set, wait up to this long for a relay address")
	var routeFlags stringList
	var nodeFlags stringList
	flags.Var(&routeFlags, "route", "public game route route_id=listen_address (route_id must equal the placement unit id); repeat for multiple")
	flags.Var(&nodeFlags, "node", "allowlisted node node_id=peer_id; repeat for every authorized node")
	flags.StringVar(&parsed.placementViewFile, "placement-view-file", "", "read-only PlacementView JSON projection file (required; read per new player connection)")
	flags.DurationVar(&parsed.readyTTL, "ready-ttl", gameingress.DefaultReadyTTL, "maximum age of a node registration/heartbeat before it is not routable")
	flags.DurationVar(&parsed.clockSkew, "clock-skew", gameingress.DefaultClockSkew, "maximum future observed_at_ms accepted from a node")
	flags.DurationVar(&parsed.streamOpenTimeout, "stream-open-timeout", gameingress.DefaultStreamOpenTimeout, "timeout for opening one data stream to a node")
	flags.IntVar(&parsed.maxConnections, "max-connections", gameingress.DefaultMaxConnections, "maximum concurrent player connections (0 disables)")
	flags.IntVar(&parsed.maxConnectionsPerIP, "max-connections-per-ip", gameingress.DefaultMaxConnectionsPerIP, "maximum concurrent player connections per remote IP (0 disables)")
	flags.IntVar(&parsed.maxConnectionsPerRoute, "max-connections-per-route", gameingress.DefaultMaxConnectionsPerRoute, "maximum concurrent player connections per route (0 disables)")
	flags.IntVar(&parsed.maxConnectionsPerNode, "max-connections-per-node", gameingress.DefaultMaxConnectionsPerNode, "maximum concurrent player connections per node (0 disables)")
	if err := flags.Parse(arguments); err != nil {
		return options{}, err
	}
	if flags.NArg() != 0 {
		return options{}, errors.New("loom-ingress takes flags only")
	}
	if strings.TrimSpace(parsed.identity) == "" {
		return options{}, errors.New("--identity is required; use a dedicated game-tunnel ingress key")
	}
	if len(parsed.listen) == 0 {
		parsed.listen = stringList{"/ip4/127.0.0.1/tcp/0"}
	}
	for _, value := range routeFlags {
		route, err := parseRoute(value)
		if err != nil {
			return options{}, err
		}
		for _, existing := range parsed.routes {
			if existing.ID == route.ID {
				return options{}, fmt.Errorf("duplicate --route id %q", route.ID)
			}
		}
		parsed.routes = append(parsed.routes, route)
	}
	for _, value := range nodeFlags {
		nodeID, peerIDString, err := parseNode(value)
		if err != nil {
			return options{}, err
		}
		if _, duplicate := parsed.nodes[nodeID]; duplicate {
			return options{}, fmt.Errorf("duplicate --node id %q", nodeID)
		}
		parsed.nodes[nodeID] = peerIDString
	}
	if len(parsed.routes) == 0 {
		return options{}, errors.New("at least one --route is required")
	}
	if len(parsed.nodes) == 0 {
		return options{}, errors.New("at least one --node is required")
	}
	if strings.TrimSpace(parsed.placementViewFile) == "" {
		return options{}, errors.New("--placement-view-file is required")
	}
	if parsed.waitForRelay < 0 {
		return options{}, errors.New("--wait-for-relay cannot be negative")
	}
	if err := gameingress.Validate(gameingress.Options{
		Routes: parsed.routes, Nodes: parsed.nodes, PlacementViewFile: parsed.placementViewFile,
		ReadyTTL: parsed.readyTTL, ClockSkew: parsed.clockSkew, StreamOpenTimeout: parsed.streamOpenTimeout,
		MaxConnections: parsed.maxConnections, MaxConnectionsPerIP: parsed.maxConnectionsPerIP,
		MaxConnectionsPerRoute: parsed.maxConnectionsPerRoute, MaxConnectionsPerNode: parsed.maxConnectionsPerNode,
	}); err != nil {
		return options{}, err
	}
	return parsed, nil
}

func (parsed options) transportConfig() transport.Config {
	return transport.Config{
		IdentityPath:       parsed.identity,
		ListenAddresses:    parsed.listen,
		AdvertiseAddresses: parsed.advertise,
		StaticRelays:       parsed.relays,
		ForcePrivate:       len(parsed.relays) > 0,
		EnableHolePunching: parsed.holePunch,
	}
}

func (parsed options) ingressOptions(logger *log.Logger) gameingress.Options {
	return gameingress.Options{
		Routes: parsed.routes, Nodes: parsed.nodes, PlacementViewFile: parsed.placementViewFile,
		ReadyTTL: parsed.readyTTL, ClockSkew: parsed.clockSkew, StreamOpenTimeout: parsed.streamOpenTimeout,
		MaxConnections: parsed.maxConnections, MaxConnectionsPerIP: parsed.maxConnectionsPerIP,
		MaxConnectionsPerRoute: parsed.maxConnectionsPerRoute, MaxConnectionsPerNode: parsed.maxConnectionsPerNode,
		Logger: logger,
	}
}

type startupOutput struct {
	Role             string                    `json:"role"`
	NodeID           string                    `json:"node_id"`
	ListenAddresses  []string                  `json:"listen_addresses"`
	RelayAddress     string                    `json:"relay_address,omitempty"`
	Routes           []gameingress.RouteStatus `json:"routes"`
	AllowlistedNodes []string                  `json:"allowlisted_nodes"`
}

func run(arguments []string) error {
	parsed, err := parseOptions(arguments)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	node, err := transport.NewLibp2p(ctx, parsed.transportConfig())
	if err != nil {
		return err
	}
	defer func() { _ = node.Close() }()
	relayAddress := ""
	if len(parsed.relays) > 0 && parsed.waitForRelay > 0 {
		waitContext, cancel := context.WithTimeout(ctx, parsed.waitForRelay)
		relayAddress, err = node.WaitForRelayAddress(waitContext)
		cancel()
		if err != nil {
			return fmt.Errorf("wait for relay address: %w", err)
		}
	}
	logger := log.New(os.Stderr, "", log.LstdFlags)
	server, err := gameingress.NewServer(node, parsed.ingressOptions(logger))
	if err != nil {
		return err
	}
	if err := server.Start(ctx); err != nil {
		return err
	}
	defer server.Close()
	nodeNames := make([]string, 0, len(parsed.nodes))
	for nodeID := range parsed.nodes {
		nodeNames = append(nodeNames, nodeID)
	}
	sort.Strings(nodeNames)
	output := startupOutput{
		Role:             "game-ingress",
		NodeID:           node.NodeID(),
		ListenAddresses:  node.ListenAddresses(),
		RelayAddress:     relayAddress,
		Routes:           server.RouteStatuses(),
		AllowlistedNodes: nodeNames,
	}
	encoder := json.NewEncoder(os.Stdout)
	if err := encoder.Encode(output); err != nil {
		return err
	}
	<-ctx.Done()
	server.Close()
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
