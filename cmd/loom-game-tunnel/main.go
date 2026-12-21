package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/gametunnel"
	"github.com/WeaveryMC/loom/internal/transport"
)

type stringList []string

func (values *stringList) String() string         { return strings.Join(*values, ",") }
func (values *stringList) Set(value string) error { *values = append(*values, value); return nil }

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string, out io.Writer) error {
	flags := flag.NewFlagSet("loom-game-tunnel", flag.ContinueOnError)
	identity := flags.String("identity", "", "libp2p identity key path")
	ingressAddress := flags.String("ingress", "", "ingress libp2p peer multiaddr to register with")
	nodeID := flags.String("node-id", "", "logical node ID")
	unit := flags.String("unit", "", "placement unit")
	readyFile := flags.String("ready-file", "", "optional readiness JSON file (temporary input; production should use the SP/agent emitter)")
	readyMaxAgeMS := flags.Int64("ready-max-age-ms", 15000, "maximum readiness file age in milliseconds")
	heartbeat := flags.Duration("heartbeat", 5*time.Second, "control heartbeat interval")
	heartbeatMS := flags.Int64("heartbeat-ms", 0, "deprecated alias for --heartbeat in milliseconds")
	headerTimeoutMS := flags.Int64("header-timeout-ms", 5000, "data stream header timeout in milliseconds")
	dialTimeoutMS := flags.Int64("dial-timeout-ms", 5000, "loopback game backend dial timeout in milliseconds")
	maxConcurrent := flags.Int("max-concurrent", 64, "maximum concurrent player streams")
	waitForRelay := flags.Duration("wait-for-relay", 60*time.Second, "wait this long for a relay address when static relays are configured")
	holePunching := flags.Bool("enable-hole-punching", true, "enable libp2p hole punching")
	var listen stringList
	flags.Var(&listen, "listen", "libp2p listen multiaddr (repeatable; defaults to transport defaults)")
	var relays stringList
	flags.Var(&relays, "static-relay", "static relay multiaddr (repeatable)")
	var routes stringList
	flags.Var(&routes, "route", "route_id=127.0.0.1:port loopback backend (repeatable)")
	var ingressPeers stringList
	flags.Var(&ingressPeers, "allow-ingress", "allowlisted ingress libp2p peer ID (repeatable)")
	var legacyIngressPeers stringList
	flags.Var(&legacyIngressPeers, "allow-ingress-peer", "deprecated alias for --allow-ingress")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	ingressPeers = append(ingressPeers, legacyIngressPeers...)
	if *identity == "" || *ingressAddress == "" || *nodeID == "" || *unit == "" || len(routes) == 0 || len(ingressPeers) == 0 {
		return errors.New("loom-game-tunnel requires --identity --ingress --node-id --unit --route --allow-ingress")
	}
	if *heartbeatMS > 0 {
		*heartbeat = time.Duration(*heartbeatMS) * time.Millisecond
	}
	if *readyMaxAgeMS < 1000 || *heartbeat < 100*time.Millisecond || *headerTimeoutMS < 100 || *dialTimeoutMS < 100 || *maxConcurrent < 1 || *maxConcurrent > 4096 {
		return errors.New("invalid timeout/concurrency values")
	}
	backendRoutes := make(map[string]string, len(routes))
	for _, entry := range routes {
		route, backend, ok := strings.Cut(entry, "=")
		if !ok || strings.TrimSpace(route) == "" || strings.TrimSpace(backend) == "" {
			return fmt.Errorf("invalid --route %q (want route_id=127.0.0.1:port)", entry)
		}
		if _, duplicate := backendRoutes[route]; duplicate {
			return fmt.Errorf("duplicate --route %q", route)
		}
		backendRoutes[route] = backend
	}
	allowedIngress := make(map[string]struct{}, len(ingressPeers))
	for _, peerID := range ingressPeers {
		if strings.TrimSpace(peerID) == "" {
			return errors.New("empty --allow-ingress")
		}
		allowedIngress[peerID] = struct{}{}
	}
	tunnel, err := gametunnel.NewNode(gametunnel.NodeConfig{
		NodeID: *nodeID, Unit: *unit, Routes: backendRoutes, AllowedIngressPeers: allowedIngress,
		MaxConcurrent: *maxConcurrent, HeaderTimeout: time.Duration(*headerTimeoutMS) * time.Millisecond,
		DialTimeout: time.Duration(*dialTimeoutMS) * time.Millisecond,
	})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(listen) == 0 {
		listen = transport.DefaultListenAddresses()
	}
	node, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath: *identity, ListenAddresses: listen, StaticRelays: relays,
		ForcePrivate: len(relays) > 0, EnableHolePunching: *holePunching,
	})
	if err != nil {
		return err
	}
	defer node.Close()
	relayAddress := ""
	if len(relays) > 0 && *waitForRelay > 0 {
		waitCtx, cancel := context.WithTimeout(ctx, *waitForRelay)
		relayAddress, err = node.WaitForRelayAddress(waitCtx)
		cancel()
		if err != nil {
			return fmt.Errorf("wait for relay address: %w", err)
		}
	}
	if err := tunnel.Register(node); err != nil {
		return err
	}
	ready := func() bool {
		if *readyFile == "" {
			return false
		}
		value, _ := gametunnel.ReadReadinessFile(*readyFile, *nodeID, *unit, time.Duration(*readyMaxAgeMS)*time.Millisecond, time.Now())
		return value
	}
	listeners := node.ListenAddresses()
	startup := map[string]any{
		"protocol": gametunnel.DataProtocol, "control_protocol": gametunnel.ControlProtocol,
		"node_id": *nodeID, "unit": *unit, "routes": backendRoutes, "ingress": *ingressAddress,
		"listen_addresses": listeners, "relay_address": relayAddress, "ready_file": *readyFile,
	}
	if raw, err := json.Marshal(startup); err == nil {
		fmt.Fprintln(out, string(raw))
	}
	controlErr := make(chan error, 1)
	go func() {
		controlErr <- gametunnel.RegisterLoop(ctx, node, *ingressAddress, gametunnel.ControlConfig{
			NodeID: *nodeID, Unit: *unit, RouteIDs: keys(backendRoutes), Ready: ready,
			Heartbeat: *heartbeat, Backoff: time.Second,
			Addresses:    func() []string { return append(append([]string(nil), node.ListenAddresses()...), relayAddress) },
			RelayAddress: relayAddress,
		})
	}()
	select {
	case <-ctx.Done():
		return nil
	case err := <-controlErr:
		return err
	}
}

func keys[V any](values map[string]V) []string {
	result := make([]string, 0, len(values))
	for key := range values {
		result = append(result, key)
	}
	return result
}
