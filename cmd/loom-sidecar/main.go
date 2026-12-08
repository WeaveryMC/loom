package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	"google.golang.org/grpc"

	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	transportv1 "github.com/WeaveryMC/loom/proto/loom/transport/v1"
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
	sharedAuthority := flags.String("authority", "", "shared Region authority multiaddress, including its Peer ID")
	grpcAddress := flags.String("grpc", "127.0.0.1:50051", "local gRPC listen address")
	holePunch := flags.Bool("hole-punch", false, "enable DCUtR hole punching")
	var listen addressFlags
	var relays addressFlags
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
	if (*sharedAuthority != "" || *regionStore != "") && *nodeID == "" {
		return errors.New("--node-id is required with --authority or --region-store")
	}
	if host, _, err := net.SplitHostPort(*grpcAddress); err != nil {
		return fmt.Errorf("parse gRPC address: %w", err)
	} else if host != "127.0.0.1" && host != "::1" && host != "localhost" {
		return errors.New("gRPC must bind to a loopback address in this version")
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
	service, err := sidecar.NewService(node)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *grpcAddress)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	defer listener.Close()
	if !listener.Addr().(*net.TCPAddr).IP.IsLoopback() {
		return errors.New("resolved gRPC address is not loopback")
	}
	server := grpc.NewServer()
	defer server.Stop()
	transportv1.RegisterTransportServiceServer(server, service)
	if *sharedAuthority != "" {
		connection, err := authority.Dial(node, *sharedAuthority)
		if err != nil {
			return err
		}
		defer connection.Close()
		proxy, err := sidecar.NewRegionProxy(*nodeID, regionv1.NewRegionServiceClient(connection))
		if err != nil {
			return err
		}
		regionv1.RegisterRegionServiceServer(server, proxy)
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
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()
	fmt.Printf("{\"node_id\":%q,\"grpc_address\":%q}\n", node.NodeID(), listener.Addr().String())
	err = server.Serve(listener)
	if ctx.Err() != nil && errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}
