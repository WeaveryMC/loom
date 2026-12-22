package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/serverobs"
	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	"github.com/WeaveryMC/loom/internal/worldstore"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/keepalive"
)

type multiaddrs []string

func (addresses *multiaddrs) String() string { return strings.Join(*addresses, ",") }
func (addresses *multiaddrs) Set(address string) error {
	if address == "" {
		return errors.New("multiaddress cannot be empty")
	}
	*addresses = append(*addresses, address)
	return nil
}

type metadataPlacementSource struct {
	path string
}

func (source metadataPlacementSource) Placements(_ context.Context) (map[region.ID]authority.Placement, error) {
	metadata, err := coordinator.LoadMetadata(source.path)
	if err != nil {
		return nil, err
	}
	placements := make(map[region.ID]authority.Placement, len(metadata.Placements))
	for _, placement := range metadata.Placements {
		placements[region.ID{World: placement.World, X: placement.X, Z: placement.Z}] = authority.Placement{
			Owner: placement.OwnerNodeID, Generation: placement.Generation, State: string(placement.State),
		}
	}
	return placements, nil
}

// regionSessionAuthorizer authorizes player-data publish and player-session
// takeover/claim only while the caller still holds the active placement and
// live leader lease for the player's Region. It runs the local session/store
// write inside authority.Service.WithLeaderLease, which holds the Region order
// boundary so a ForceHandoff or ownership transition cannot interleave between
// authorization and the write. The coordinator requires --coordinator-metadata
// when player sessions are enabled, so placement enforcement is never skipped.
type regionSessionAuthorizer struct {
	service *authority.Service
}

func (authorizer regionSessionAuthorizer) WithPlayerRegionLease(ctx context.Context, nodeID, _ string, playerRegion region.ID, use func(authority.Lease) error) error {
	return authorizer.service.WithLeaderLease(ctx, nodeID, playerRegion, use)
}

type workerFlags map[string]string

func (workers workerFlags) String() string { return fmt.Sprint(map[string]string(workers)) }
func (workers workerFlags) Set(value string) error {
	id, peer, ok := strings.Cut(value, "=")
	if !ok || !authority.ValidNodeID(id) || peer == "" {
		return errors.New("allowed worker must be node-id=peer-id")
	}
	if _, exists := workers[id]; exists {
		return fmt.Errorf("duplicate allowed worker %q", id)
	}
	workers[id] = peer
	return nil
}

func runRegionAuthority(arguments []string) error {
	flags := flag.NewFlagSet("serve-region-authority", flag.ContinueOnError)
	root := flags.String("store", "", "dedicated local directory for Region lease records")
	playerSessionRoot := flags.String("player-session-store", "", "experimental independent player session bbolt directory")
	playerSessionBackupDir := flags.String("player-session-backup-dir", "", "directory for periodic online backups of the player-session store (requires --player-session-store)")
	playerSessionBackupInterval := flags.Duration("player-session-backup-interval", defaultPlayerSessionBackupInterval, "interval between periodic online player-session backups")
	playerSessionBackupRetention := flags.Int("player-session-backup-retention", defaultPlayerSessionBackupRetention, "number of recent online player-session backups to retain (1..1000)")
	journalRoot := flags.String("world-store", "", "separate local directory for the experimental chunk journal")
	worldDataRetention := flags.Int("world-data-retention", worldstore.DefaultWorldDataRetentionEntries, "retained WorldData metadata entries per (world,name), 1..1024")
	coordinatorMetadata := flags.String("coordinator-metadata", "", "coordinator metadata path used to enforce Region placements (required with --player-session-store)")
	identity := flags.String("identity", ".loom/region-authority.key", "libp2p identity key path")
	holePunch := flags.Bool("hole-punch", false, "enable DCUtR hole punching")
	waitForRelay := flags.Duration("wait-for-relay", 30*time.Second, "maximum time to wait for the first relay address when --relay is set; 0 skips waiting")
	var listen, advertise, relays multiaddrs
	workers := make(workerFlags)
	flags.Var(&listen, "listen", "libp2p listen multiaddress; default is loopback QUIC on an ephemeral port")
	flags.Var(&advertise, "advertise", "libp2p advertised multiaddress; repeat for multiple addresses")
	flags.Var(&relays, "relay", "static relay multiaddress; repeat for multiple relays")
	flags.Var(workers, "allow-worker", "authorized node-id=peer-id mapping; repeat per worker")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("serve-region-authority takes flags only")
	}
	if err := validatePlayerSessionMetadata(*playerSessionRoot, *coordinatorMetadata); err != nil {
		return err
	}
	if *waitForRelay < 0 {
		return errors.New("--wait-for-relay cannot be negative")
	}
	if err := validatePlayerSessionBackupConfig(*playerSessionRoot, *playerSessionBackupDir,
		*playerSessionBackupInterval, *playerSessionBackupRetention); err != nil {
		return err
	}
	if err := worldstore.ValidateWorldDataRetention(*worldDataRetention); err != nil {
		return err
	}
	members, err := authority.NewMembership(workers)
	if err != nil {
		return err
	}
	store, err := authority.NewStore(*root)
	if err != nil {
		return err
	}
	defer store.Close()
	var journal *worldstore.Store
	var journalID [16]byte
	if *journalRoot != "" {
		if err := store.PrepareWorldStoreDirectory(*journalRoot); err != nil {
			return err
		}
		bound, err := store.WorldStoreBound()
		if err != nil {
			return err
		}
		if bound {
			journal, err = worldstore.OpenExistingWithWorldDataRetention(*journalRoot, *worldDataRetention)
		} else {
			journal, err = worldstore.OpenWithWorldDataRetention(*journalRoot, *worldDataRetention)
		}
		if err != nil {
			return err
		}
		defer journal.Close()
		journalID = journal.ID()
	}
	if err := store.BindWorldStore(*journalRoot, journalID); err != nil {
		return err
	}
	service, err := authority.NewService(store)
	if err != nil {
		return err
	}
	if *coordinatorMetadata != "" {
		source := metadataPlacementSource{path: *coordinatorMetadata}
		if _, err := source.Placements(context.Background()); err != nil {
			return fmt.Errorf("load coordinator placements: %w", err)
		}
		service.SetPlacementSource(source)
	}
	bridge, err := sidecar.NewAuthorityService(service, members)
	if err != nil {
		return err
	}
	var playerSessions *session.Store
	if *playerSessionRoot != "" {
		playerSessions, err = session.Open(*playerSessionRoot)
		if err != nil {
			return err
		}
		defer playerSessions.Close()
	}
	if len(listen) == 0 {
		listen = multiaddrs{"/ip4/127.0.0.1/udp/0/quic-v1"}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if playerSessions != nil && *playerSessionBackupDir != "" {
		backupCtx, cancelBackups := context.WithCancel(ctx)
		backupDone := make(chan struct{})
		go func() {
			defer close(backupDone)
			runPlayerSessionBackups(backupCtx, playerSessions, *playerSessionBackupDir,
				*playerSessionBackupInterval, *playerSessionBackupRetention)
		}()
		defer func() {
			cancelBackups()
			<-backupDone
		}()
	}
	node, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath: *identity, ListenAddresses: listen, AdvertiseAddresses: advertise,
		StaticRelays: relays, ForcePrivate: len(relays) > 0, EnableHolePunching: *holePunch,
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
	listener, err := authority.NewListener(node, members)
	if err != nil {
		return err
	}
	defer listener.Close()
	serverOptions := []grpc.ServerOption{
		grpc.ConnectionTimeout(5 * time.Second), grpc.MaxConcurrentStreams(32), grpc.MaxRecvMsgSize(64 << 10),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
	}
	if playerSessions != nil {
		serverOptions = append(serverOptions, grpc.MaxRecvMsgSize(session.MaxSnapshotBytes+64<<10),
			grpc.MaxSendMsgSize(session.MaxSnapshotBytes+64<<10))
	}
	server := grpc.NewServer(serverOptions...)
	defer server.Stop()
	regionv1.RegisterRegionServiceServer(server, bridge)
	if playerSessions != nil {
		playerService, err := sidecar.NewPlayerSessionAuthorityWithAuthorizer(playerSessions, members, regionSessionAuthorizer{service})
		if err != nil {
			return err
		}
		playerv1.RegisterPlayerSessionServiceServer(server, playerService)
	}
	stopServer := context.AfterFunc(ctx, server.Stop)
	defer stopServer()

	var dataServer *grpc.Server
	var dataListener *authority.Listener
	if journal != nil {
		dataService, err := sidecar.NewWorldStoreAuthority(service, members, journal)
		if err != nil {
			return err
		}
		dataListener, err = authority.NewProtocolListener(node, members, sidecar.WorldStoreProtocol)
		if err != nil {
			return err
		}
		defer dataListener.Close()
		dataServer = grpc.NewServer(
			grpc.ConnectionTimeout(5*time.Second), grpc.MaxConcurrentStreams(8),
			grpc.MaxRecvMsgSize(sidecar.WorldStoreMessageLimit), grpc.MaxSendMsgSize(sidecar.WorldStoreMessageLimit),
			grpc.WaitForHandlers(true),
			grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
			grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
			grpc.UnaryInterceptor(serverobs.New("worldstore-data", 5*time.Second, nil).UnaryInterceptor()),
		)
		defer dataServer.Stop()
		worldstorev1.RegisterWorldStoreServiceServer(dataServer, dataService)
	}
	info := struct {
		NodeID          string   `json:"node_id"`
		ListenAddresses []string `json:"listen_addresses"`
		RelayAddress    string   `json:"relay_address,omitempty"`
	}{node.NodeID(), node.ListenAddresses(), relayAddress}
	if err := writeJSON(info); err != nil {
		return err
	}
	dataResult := make(chan error, 1)
	if dataServer != nil {
		go func() {
			dataResult <- dataServer.Serve(dataListener)
			server.Stop()
		}()
	}
	err = server.Serve(listener)
	if dataServer != nil {
		dataServer.Stop()
		if dataErr := <-dataResult; dataErr != nil && !errors.Is(dataErr, grpc.ErrServerStopped) {
			return fmt.Errorf("serve WorldStore: %w", dataErr)
		}
	}
	if ctx.Err() != nil && errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}

// validatePlayerSessionMetadata fails closed at startup when player sessions
// are enabled without a placement source. Without this check a misconfigured
// production coordinator would accept Takeover/Claim/Put authorized only by a
// live lease and silently skip placement ownership.
func validatePlayerSessionMetadata(playerSessionRoot, coordinatorMetadata string) error {
	if playerSessionRoot != "" && coordinatorMetadata == "" {
		return errors.New("--coordinator-metadata is required when --player-session-store is enabled")
	}
	return nil
}
