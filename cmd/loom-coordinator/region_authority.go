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
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"google.golang.org/grpc"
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
	identity := flags.String("identity", ".loom/region-authority.key", "libp2p identity key path")
	var listen, advertise multiaddrs
	workers := make(workerFlags)
	flags.Var(&listen, "listen", "libp2p listen multiaddress; default is loopback QUIC on an ephemeral port")
	flags.Var(&advertise, "advertise", "libp2p advertised multiaddress; repeat for multiple addresses")
	flags.Var(workers, "allow-worker", "authorized node-id=peer-id mapping; repeat per worker")
	if err := flags.Parse(arguments); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("serve-region-authority takes flags only")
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
	service, err := authority.NewService(store)
	if err != nil {
		return err
	}
	bridge, err := sidecar.NewAuthorityService(service, members)
	if err != nil {
		return err
	}
	if len(listen) == 0 {
		listen = multiaddrs{"/ip4/127.0.0.1/udp/0/quic-v1"}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	node, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath: *identity, ListenAddresses: listen, AdvertiseAddresses: advertise,
	})
	if err != nil {
		return err
	}
	defer node.Close()
	listener, err := authority.NewListener(node, members)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := grpc.NewServer(grpc.ConnectionTimeout(5*time.Second), grpc.MaxConcurrentStreams(32), grpc.MaxRecvMsgSize(64<<10))
	defer server.Stop()
	regionv1.RegisterRegionServiceServer(server, bridge)
	stopServer := context.AfterFunc(ctx, server.Stop)
	defer stopServer()
	info := struct {
		NodeID          string   `json:"node_id"`
		ListenAddresses []string `json:"listen_addresses"`
	}{node.NodeID(), node.ListenAddresses()}
	if err := writeJSON(info); err != nil {
		return err
	}
	err = server.Serve(listener)
	if ctx.Err() != nil && errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	return err
}
