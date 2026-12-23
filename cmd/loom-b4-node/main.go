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
	flags := flag.NewFlagSet("loom-b4-node", flag.ContinueOnError)
	identity := flags.String("identity", "", "libp2p identity key path")
	nodeID := flags.String("node-id", "", "logical B4 node ID (node-a/node-b)")
	unit := flags.String("unit", "", "unit ID owned by this node (U1/U2)")
	backend := flags.String("backend", "", "approved loopback SP backend address (127.0.0.1:25603)")
	controlURL := flags.String("control-url", "", "B1 mTLS control URL (https://127.0.0.1:18101)")
	caFile := flags.String("ca", "", "lab CA certificate PEM")
	certFile := flags.String("cert", "", "node mTLS client certificate PEM")
	keyFile := flags.String("key", "", "node mTLS client private key (0600)")
	keysetFile := flags.String("keyset", "", "signed B1 keyset JSON or bundle")
	rootPublicFile := flags.String("root-public-key", "", "pinned B1 root Ed25519 public key (base64/hex/PEM or JSON)")
	rootKeyID := flags.String("root-key-id", "", "optional pinned B1 root key ID")
	keysetMinRevision := flags.Uint64("keyset-min-revision", 1, "minimum keyset revision")
	bridgeID := flags.String("bridge-id", "", "optional trusted bridge logical ID (e.g. bridge-1); if set, header.bridge_id must match")
	entryWorld := flags.String("entry-world", "w8-lab", "B4 entry world")
	prAWorld := flags.String("pr-a-world", "w8-lab", "PR A world")
	headerTimeoutMS := flags.Int64("header-timeout-ms", 5000, "M4 v2 header read timeout in milliseconds")
	dialTimeoutMS := flags.Int64("dial-timeout-ms", 5000, "SP backend dial timeout in milliseconds")
	gateTimeoutMS := flags.Int64("gate-timeout-ms", 3000, "B1 NodeGate RPC timeout in milliseconds")
	maxConcurrent := flags.Int("max-concurrent", 32, "maximum concurrent player streams")
	replayStore := flags.String("replay-store", "", "optional durable node grant replay store file (0600)")
	var listen stringList
	flags.Var(&listen, "listen", "libp2p listen multiaddr (repeatable; default /ip4/127.0.0.1/tcp/18300)")
	var allowBridges stringList
	flags.Var(&allowBridges, "allow-bridge", "trusted bridge libp2p peer ID (repeatable)")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if *identity == "" || *nodeID == "" || *unit == "" || *backend == "" || *controlURL == "" || *caFile == "" || *certFile == "" || *keyFile == "" || *keysetFile == "" || *replayStore == "" || len(allowBridges) == 0 {
		return errors.New("loom-b4-node requires --identity --node-id --unit --backend --allow-bridge --control-url --ca --cert --key --keyset --replay-store")
	}
	if *headerTimeoutMS < 100 || *dialTimeoutMS < 100 || *gateTimeoutMS < 100 || *maxConcurrent < 1 || *maxConcurrent > 4096 {
		return errors.New("invalid timeout/concurrency values")
	}
	allowed := make(map[string]struct{}, len(allowBridges))
	for _, peerID := range allowBridges {
		if strings.TrimSpace(peerID) == "" {
			return errors.New("empty --allow-bridge")
		}
		allowed[peerID] = struct{}{}
	}
	verifier, err := gametunnel.LoadB4Verifier(*keysetFile, *rootPublicFile, *rootKeyID, *keysetMinRevision, time.Now())
	if err != nil {
		return err
	}
	gate, err := gametunnel.NewB4GateClient(*controlURL, *caFile, *certFile, *keyFile, time.Duration(*gateTimeoutMS)*time.Millisecond)
	if err != nil {
		return err
	}
	replay, err := gametunnel.NewB4ReplayStore(*replayStore)
	if err != nil {
		return err
	}
	node, err := gametunnel.NewB4Node(gametunnel.B4NodeConfig{
		NodeID: *nodeID, UnitID: *unit, EntryWorld: *entryWorld, PRAWorld: *prAWorld,
		Backend: *backend, BridgeID: *bridgeID, AllowedBridgePeers: allowed, MaxConcurrent: *maxConcurrent,
		HeaderTimeout: time.Duration(*headerTimeoutMS) * time.Millisecond,
		DialTimeout:   time.Duration(*dialTimeoutMS) * time.Millisecond,
		GateTimeout:   time.Duration(*gateTimeoutMS) * time.Millisecond,
		Verifier:      verifier, Gate: gate, ReplayStore: replay,
		Audit: func(event gametunnel.B4AuditEvent) {
			raw, _ := json.Marshal(event)
			_ = raw
			fmt.Fprintf(os.Stderr, "LOOM_B4_NODE %s\n", string(raw))
		},
	})
	if err != nil {
		return err
	}
	listenAddresses := []string(listen)
	if len(listenAddresses) == 0 {
		listenAddresses = []string{"/ip4/127.0.0.1/tcp/18300"}
	}
	for _, address := range listenAddresses {
		if err := gametunnel.ValidateB4ListenAddress(address); err != nil {
			return err
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	transportNode, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: *identity, ListenAddresses: listenAddresses})
	if err != nil {
		return err
	}
	defer transportNode.Close()
	if err := node.Register(transportNode); err != nil {
		return err
	}
	startup := map[string]any{
		"protocol": gametunnel.BDataProtocol, "schema": gametunnel.BHeaderSchema, "protocol_version": gametunnel.BProtocolVersion,
		"logical_node_id": *nodeID, "peer_id": transportNode.NodeID(), "unit_id": *unit,
		"backend": *backend, "control_url": *controlURL, "entry_world": *entryWorld, "pr_a_world": *prAWorld,
		"listen_addresses": transportNode.ListenAddresses(), "keyset_revision": verifier.Revision(),
	}
	raw, _ := json.Marshal(startup)
	fmt.Fprintln(out, string(raw))
	<-ctx.Done()
	return nil
}
