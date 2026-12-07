package sidecar

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	transportv1 "github.com/WeaveryMC/loom/proto/loom/transport/v1"
)

func TestGRPCNodeInfoAndPing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	serverNode, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:    filepath.Join(directory, "server.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer serverNode.Close()
	clientNode, err := transport.NewLibp2p(ctx, transport.Config{
		IdentityPath:    filepath.Join(directory, "client.key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer clientNode.Close()
	service, err := NewService(clientNode)
	if err != nil {
		t.Fatal(err)
	}

	listener := bufconn.Listen(1024 * 1024)
	grpcServer := grpc.NewServer()
	transportv1.RegisterTransportServiceServer(grpcServer, service)
	go func() { _ = grpcServer.Serve(listener) }()
	defer grpcServer.Stop()
	connection, err := grpc.DialContext(ctx, "bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	client := transportv1.NewTransportServiceClient(connection)
	info, err := client.NodeInfo(ctx, &transportv1.NodeInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetNodeId() != clientNode.NodeID() {
		t.Fatalf("unexpected node ID: %s", info.GetNodeId())
	}
	response, err := client.Ping(ctx, &transportv1.PingRequest{
		Peer: serverNode.ListenAddresses()[0], TimeoutMs: 5000,
	})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetRttMs() <= 0 || len(response.GetConnectionPaths()) != 1 || response.GetConnectionPaths()[0] != "direct" {
		t.Fatalf("unexpected ping response: %+v", response)
	}
}
