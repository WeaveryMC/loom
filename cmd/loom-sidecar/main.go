package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/checkpoint"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/keepalive"

	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	transportv1 "github.com/WeaveryMC/loom/proto/loom/transport/v1"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
)

type addressFlags []string

func (addresses *addressFlags) String() string { return strings.Join(*addresses, ",") }
func (addresses *addressFlags) Set(value string) error {
	if value == "" {
		return errors.New("address cannot be empty")
	}
	*addresses = append(*addresses, value)
	return nil
}

type workerFlags map[string]string

const minRecommendedAuthorityTimeout = 15 * time.Second

// Authority connections use HTTP/2 keepalive so a silently stalled direct QUIC
// path is detected well before the JVM's 60s parent deadline. Coordinator
// servers configure a matching EnforcementPolicy.
const (
	authorityKeepaliveTime    = 10 * time.Second
	authorityKeepaliveTimeout = 5 * time.Second
)

func authorityConnectionOptions(tracker *authority.PathTracker, keepaliveEnabled bool) []authority.DialOption {
	options := []authority.DialOption{
		authority.WithPathTracker(tracker),
		authority.WithReconnectBackoff(backoff.Config{
			BaseDelay: time.Second, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 15 * time.Second,
		}),
	}
	if keepaliveEnabled {
		options = append(options, authority.WithClientKeepalive(keepalive.ClientParameters{
			Time: authorityKeepaliveTime, Timeout: authorityKeepaliveTimeout, PermitWithoutStream: true,
		}))
	}
	return options
}

// authorityTimeoutWarning warns when the sidecar proxy timeout is shorter than
// the typical JVM rpc-timeout-millis (15s in the M3 acceptance), which would
// reintroduce the t30 5s-vs-15s DEADLINE mismatch.
func authorityTimeoutWarning(timeout time.Duration) string {
	if timeout >= minRecommendedAuthorityTimeout {
		return ""
	}
	return fmt.Sprintf("WARNING: --authority-timeout %s is shorter than the typical JVM rpc-timeout-millis (15s in M3 acceptance); the sidecar may return DEADLINE_EXCEEDED before the JVM deadline", timeout)
}

func (workers workerFlags) String() string { return fmt.Sprint(map[string]string(workers)) }
func (workers workerFlags) Set(value string) error {
	id, peerID, ok := strings.Cut(value, "=")
	if !ok || !authority.ValidNodeID(id) || peerID == "" {
		return errors.New("allowed worker must be node-id=peer-id")
	}
	if _, exists := workers[id]; exists {
		return fmt.Errorf("duplicate allowed worker %q", id)
	}
	workers[id] = peerID
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(arguments []string) error {
	flags := flag.NewFlagSet("loom-sidecar", flag.ContinueOnError)
	identity := flags.String("identity", ".loom/sidecar.key", "identity key path")
	nodeID := flags.String("node-id", "", "stable worker node ID; required with --authority or --region-store")
	regionStore := flags.String("region-store", "", "single-node development region authority directory")
	checkpointStore := flags.String("checkpoint-store", "", "independent checkpoint replica directory")
	sharedAuthority := flags.String("authority", "", "shared Region authority multiaddress, including its Peer ID")
	playerSessions := flags.Bool("player-sessions", false, "enable the experimental player session authority proxy")
	grpcAddress := flags.String("grpc", "127.0.0.1:50051", "local gRPC listen address")
	holePunch := flags.Bool("hole-punch", false, "enable DCUtR hole punching")
	waitForRelay := flags.Duration("wait-for-relay", 30*time.Second, "maximum time to wait for the first relay address when --relay is set; 0 skips waiting")
	authorityTimeout := flags.Duration("authority-timeout", sidecar.DefaultAuthorityTimeout, "maximum time per RPC forwarded to the shared authority/coordinator; keep it >= the JVM rpc-timeout-millis (default 30s; previously fixed at 5s)")
	authorityKeepalive := flags.Bool("authority-keepalive", false, "enable client HTTP/2 keepalive for authority/WorldStore connections; requires the coordinator to be upgraded first with matching EnforcementPolicy (default off for rolling compatibility)")
	var listen addressFlags
	var relays addressFlags
	workers := make(workerFlags)
	flags.Var(workers, "allow-worker", "authorized node-id=peer-id mapping; repeat per worker")
	flags.Var(&listen, "listen", "multiaddress to listen on; repeat for multiple addresses")
	flags.Var(&relays, "relay", "static relay multiaddress; repeat for multiple relays")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("loom-sidecar takes flags only")
	}
	if *sharedAuthority != "" && *regionStore != "" {
		return errors.New("--authority and --region-store are mutually exclusive")
	}
	if *playerSessions && *sharedAuthority == "" {
		return errors.New("--player-sessions requires --authority; no local fallback is available")
	}
	if (*sharedAuthority != "" || *regionStore != "" || *checkpointStore != "") && *nodeID == "" {
		return errors.New("--node-id is required with --authority, --region-store, or --checkpoint-store")
	}
	if len(workers) > 0 && *checkpointStore == "" {
		return errors.New("--allow-worker requires --checkpoint-store")
	}
	if *waitForRelay < 0 {
		return errors.New("--wait-for-relay cannot be negative")
	}
	if *authorityTimeout <= 0 {
		return errors.New("--authority-timeout must be positive")
	}
	if host, _, err := net.SplitHostPort(*grpcAddress); err != nil {
		return fmt.Errorf("parse gRPC address: %w", err)
	} else if host != "127.0.0.1" && host != "::1" && host != "localhost" {
		return errors.New("gRPC must bind to a loopback address in this version")
	}
	if *sharedAuthority != "" {
		if warning := authorityTimeoutWarning(*authorityTimeout); warning != "" {
			fmt.Fprintln(os.Stderr, warning)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	node, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:       *identity,
		ListenAddresses:    listen,
		StaticRelays:       relays,
		ForcePrivate:       len(relays) > 0,
		EnableHolePunching: *holePunch,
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
	service, err := sidecar.NewService(node)
	if err != nil {
		return err
	}
	var authorityObserver, dataObserver *sidecar.UpstreamObserver
	var authorityTracker, dataTracker *authority.PathTracker
	if *sharedAuthority != "" {
		paths := func() []string {
			observed, err := node.ConnectionPaths(*sharedAuthority)
			if err != nil {
				return nil
			}
			return observed
		}
		authorityTracker = authority.NewPathTracker()
		dataTracker = authority.NewPathTracker()
		authorityObserver = sidecar.NewUpstreamObserver(*nodeID, *authorityTimeout, paths, nil)
		authorityObserver.SetSelectedPath(authorityTracker.Path)
		dataObserver = sidecar.NewUpstreamObserver(*nodeID, *authorityTimeout, paths, nil)
		dataObserver.SetSelectedPath(dataTracker.Path)
		keepaliveState := "off (coordinator-first compatibility)"
		if *authorityKeepalive {
			keepaliveState = fmt.Sprintf("on time=%s/%s", authorityKeepaliveTime, authorityKeepaliveTimeout)
		}
		fmt.Fprintf(os.Stderr, "authority timeout: %s; keepalive=%s\n", *authorityTimeout, keepaliveState)
	}
	listener, err := net.Listen("tcp", *grpcAddress)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	defer listener.Close()
	if !listener.Addr().(*net.TCPAddr).IP.IsLoopback() {
		return errors.New("resolved gRPC address is not loopback")
	}
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(checkpoint.MaxPayloadBytes+64<<10),
		grpc.MaxSendMsgSize(checkpoint.MaxPayloadBytes+64<<10),
	)
	defer server.Stop()
	transportv1.RegisterTransportServiceServer(server, service)
	var checkpoints *checkpoint.Store
	var members *authority.Membership
	if *checkpointStore != "" {
		checkpoints, err = checkpoint.NewStore(*checkpointStore)
		if err != nil {
			return err
		}
		defer checkpoints.Close()
		members, err = authority.NewMembership(workers)
		if err != nil {
			return err
		}
		ownPeer, ok := members.PeerID(*nodeID)
		if !ok || ownPeer != node.NodeID() {
			return errors.New("--allow-worker must map this sidecar's node ID to its identity Peer ID")
		}
	}
	if *sharedAuthority != "" {
		connection, err := authority.DialWithOptions(node, *sharedAuthority, authorityConnectionOptions(authorityTracker, *authorityKeepalive)...)
		if err != nil {
			return err
		}
		defer connection.Close()
		proxy, err := sidecar.NewRegionProxy(*nodeID, regionv1.NewRegionServiceClient(connection), checkpoints, members,
			sidecar.WithAuthorityTimeout(*authorityTimeout), sidecar.WithUpstreamObserver(authorityObserver))
		if err != nil {
			return err
		}
		regionv1.RegisterRegionServiceServer(server, proxy)
		if *playerSessions {
			playerProxy, err := sidecar.NewPlayerSessionProxy(*nodeID, playerv1.NewPlayerSessionServiceClient(connection),
				sidecar.WithAuthorityTimeout(*authorityTimeout), sidecar.WithUpstreamObserver(authorityObserver))
			if err != nil {
				return err
			}
			playerv1.RegisterPlayerSessionServiceServer(server, playerProxy)
		}
		dataConnection, err := authority.DialProtocolWithOptions(node, *sharedAuthority, sidecar.WorldStoreProtocol, authorityConnectionOptions(dataTracker, *authorityKeepalive)...)
		if err != nil {
			return err
		}
		defer dataConnection.Close()
		worldStore, err := sidecar.NewWorldStoreProxy(*nodeID, worldstorev1.NewWorldStoreServiceClient(dataConnection),
			sidecar.WithAuthorityTimeout(*authorityTimeout), sidecar.WithUpstreamObserver(dataObserver))
		if err != nil {
			return err
		}
		worldstorev1.RegisterWorldStoreServiceServer(server, worldStore)
		go sidecar.MaintainWorldStorePath(ctx, node, *sharedAuthority, worldStore, dataObserver, dataTracker, dataConnection,
			func() (*grpc.ClientConn, *authority.PathTracker, worldstorev1.WorldStoreServiceClient, error) {
				nextTracker := authority.NewPathTracker()
				next, err := authority.DialProtocolWithOptions(node, *sharedAuthority, sidecar.WorldStoreProtocol, authorityConnectionOptions(nextTracker, *authorityKeepalive)...)
				if err != nil {
					return nil, nil, nil, err
				}
				return next, nextTracker, worldstorev1.NewWorldStoreServiceClient(next), nil
			}, 5*time.Second, 5*time.Second, 60*time.Second, 30*time.Second, nil)
	} else if *regionStore != "" {
		store, err := region.NewFileStore(*regionStore)
		if err != nil {
			return err
		}
		worker, err := region.NewWorker(*nodeID, store)
		if err != nil {
			return err
		}
		regions, err := sidecar.NewRegionService(func(requestNodeID string) (*region.Worker, error) {
			if requestNodeID != *nodeID {
				return nil, fmt.Errorf("node ID does not match this single-node sidecar")
			}
			return worker, nil
		})
		if err != nil {
			return err
		}
		regionv1.RegisterRegionServiceServer(server, regions)
	}
	var checkpointErrors chan error
	if *checkpointStore != "" {
		local, err := sidecar.NewLocalCheckpointService(*nodeID, checkpoints, members, node)
		if err != nil {
			return err
		}
		regionv1.RegisterCheckpointServiceServer(server, local)
		remote, err := sidecar.NewPeerCheckpointService(*nodeID, checkpoints, members, node)
		if err != nil {
			return err
		}
		peerListener, err := authority.NewProtocolListener(node, members, sidecar.CheckpointProtocol)
		if err != nil {
			return err
		}
		defer peerListener.Close()
		peerServer := grpc.NewServer(grpc.ConnectionTimeout(5*time.Second), grpc.MaxConcurrentStreams(16), grpc.MaxRecvMsgSize(64<<10))
		defer peerServer.Stop()
		regionv1.RegisterCheckpointServiceServer(peerServer, remote)
		checkpointErrors = make(chan error, 1)
		go func() {
			if serveErr := peerServer.Serve(peerListener); ctx.Err() == nil && serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
				checkpointErrors <- serveErr
				server.Stop()
			}
		}()
	}
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()
	startup := struct {
		NodeID             string   `json:"node_id"`
		GRPCAddress        string   `json:"grpc_address"`
		ListenAddresses    []string `json:"listen_addresses"`
		RelayAddress       string   `json:"relay_address,omitempty"`
		AuthorityTimeoutMS int64    `json:"authority_timeout_ms,omitempty"`
	}{NodeID: node.NodeID(), GRPCAddress: listener.Addr().String(), ListenAddresses: node.ListenAddresses(), RelayAddress: relayAddress}
	if dataObserver != nil {
		startup.AuthorityTimeoutMS = authorityTimeout.Milliseconds()
	}
	if err := json.NewEncoder(os.Stdout).Encode(startup); err != nil {
		return err
	}
	err = server.Serve(listener)
	if checkpointErrors != nil {
		select {
		case checkpointErr := <-checkpointErrors:
			return checkpointErr
		default:
		}
	}
	if ctx.Err() != nil && errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}
