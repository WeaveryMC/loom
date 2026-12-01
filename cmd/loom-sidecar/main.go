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

	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	"google.golang.org/grpc"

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

func run(_ []string) error {
	flags := flag.NewFlagSet("loom-sidecar", flag.ContinueOnError)
	identity := flags.String("identity", ".loom/sidecar.key", "identity key path")
	grpcAddress := flags.String("grpc", "127.0.0.1:50051", "local gRPC listen address")
	holePunch := flags.Bool("hole-punch", false, "enable DCUtR hole punching")
	var listen addressFlags
	var relays addressFlags
	flags.Var(&listen, "listen", "multiaddress to listen on; repeat for multiple addresses")
	flags.Var(&relays, "relay", "static relay multiaddress; repeat for multiple relays")
	if err := flags.Parse(os.Args[1:]); err != nil {
		return err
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
	server := grpc.NewServer()
	transportv1.RegisterTransportServiceServer(server, service)
	go func() {
		<-ctx.Done()
		server.GracefulStop()
	}()
	fmt.Printf("{\"node_id\":%q,\"grpc_address\":%q}\n", node.NodeID(), listener.Addr().String())
	return server.Serve(listener)
}
