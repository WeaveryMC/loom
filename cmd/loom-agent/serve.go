package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/WeaveryMC/loom/internal/standbyagent"
	"github.com/WeaveryMC/loom/internal/transport"
)

type stringList []string

func (values *stringList) String() string { return strings.Join(*values, ",") }

func (values *stringList) Set(value string) error {
	*values = append(*values, value)
	return nil
}

func runServe(arguments []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	identity := flags.String("identity", "", "libp2p identity key path")
	nodeID := flags.String("node-id", "", "logical standby node ID")
	unit := flags.String("unit", "", "standby placement unit")
	activationFile := flags.String("activation-file", "", "activation token path outside the world directory")
	stateDir := flags.String("state-dir", "", "durable command sequence/idempotency state directory")
	worldDirectory := flags.String("world-directory", "", "world directory (required); activation and state files must resolve outside it")
	coordinatorNode := flags.String("coordinator-node-id", "", "expected coordinator node ID")
	trustKey := flags.String("trust-key", "", "base64 raw 32-byte coordinator Ed25519 public key file")
	var coordinatorPeers stringList
	flags.Var(&coordinatorPeers, "coordinator-peer", "allowlisted coordinator libp2p peer ID (repeatable)")
	var listen stringList
	flags.Var(&listen, "listen", "libp2p listen multiaddr (repeatable; defaults to transport defaults)")
	var relays stringList
	flags.Var(&relays, "static-relay", "static relay multiaddr (repeatable)")
	waitForRelay := flags.Duration("wait-for-relay", 0, "wait this long for a relay address before serving")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if *identity == "" || *nodeID == "" || *unit == "" || *activationFile == "" || *stateDir == "" || *coordinatorNode == "" || *trustKey == "" {
		return errors.New("serve requires --identity --node-id --unit --activation-file --state-dir --coordinator-node-id --trust-key")
	}
	if len(coordinatorPeers) == 0 {
		return errors.New("serve requires at least one --coordinator-peer")
	}
	publicKey, err := standbyagent.LoadTrustPublicKey(*trustKey)
	if err != nil {
		return err
	}
	allowed := make(map[string]struct{}, len(coordinatorPeers))
	for _, peerID := range coordinatorPeers {
		if strings.TrimSpace(peerID) == "" {
			return errors.New("empty --coordinator-peer")
		}
		allowed[peerID] = struct{}{}
	}
	agent, err := standbyagent.New(standbyagent.Config{
		NodeID: *nodeID, Unit: *unit, ActivationFile: *activationFile, StateDir: *stateDir,
		WorldDirectory: *worldDirectory, CoordinatorNodeID: *coordinatorNode, TrustedPublicKey: publicKey,
		AllowedCoordinatorPeers: allowed,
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
		ForcePrivate: len(relays) > 0, EnableHolePunching: true,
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
	if err := agent.Register(node); err != nil {
		return err
	}
	startup := map[string]any{
		"protocol": standbyagent.CommandProtocol, "node_id": *nodeID, "unit": *unit,
		"activation_file": *activationFile, "listen_addresses": node.ListenAddresses(),
		"relay_address": relayAddress, "coordinator_node_id": *coordinatorNode,
	}
	if raw, err := json.Marshal(startup); err == nil {
		fmt.Fprintln(os.Stdout, string(raw))
	}
	<-ctx.Done()
	return nil
}
