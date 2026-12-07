package sidecar

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
	transportv1 "github.com/WeaveryMC/loom/proto/loom/transport/v1"
)

type fakeTransport struct{}

func (fakeTransport) NodeID() string                        { return "node-a" }
func (fakeTransport) ListenAddresses() []string             { return []string{"/ip4/127.0.0.1/udp/1234/quic-v1"} }
func (fakeTransport) Connect(context.Context, string) error { return nil }
func (fakeTransport) Ping(context.Context, string) (time.Duration, error) {
	return 12 * time.Millisecond, nil
}
func (fakeTransport) ConnectionPaths(string) ([]string, error)            { return []string{"direct"}, nil }
func (fakeTransport) WaitForRelayAddress(context.Context) (string, error) { return "", nil }
func (fakeTransport) OpenStream(context.Context, string, string) (transport.Stream, error) {
	return nil, errors.New("not implemented")
}
func (fakeTransport) SetStreamHandler(string, func(transport.Stream)) {}
func (fakeTransport) Close() error                                    { return nil }

type failingTransport struct{ fakeTransport }

func (failingTransport) Ping(context.Context, string) (time.Duration, error) {
	return 0, errors.New("private address and token")
}

func TestNodeInfoAndPing(t *testing.T) {
	service, err := NewService(fakeTransport{})
	if err != nil {
		t.Fatal(err)
	}
	info, err := service.NodeInfo(context.Background(), &transportv1.NodeInfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if info.GetNodeId() != "node-a" || len(info.GetListenAddresses()) != 1 {
		t.Fatalf("unexpected node info: %+v", info)
	}
	response, err := service.Ping(context.Background(), &transportv1.PingRequest{Peer: "peer", TimeoutMs: 1000})
	if err != nil {
		t.Fatal(err)
	}
	if response.GetRttMs() != 12 || len(response.GetConnectionPaths()) != 1 || response.GetConnectionPaths()[0] != "direct" {
		t.Fatalf("unexpected ping response: %+v", response)
	}
}

func TestPingValidationAndSanitizedError(t *testing.T) {
	service, err := NewService(fakeTransport{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.Ping(context.Background(), &transportv1.PingRequest{TimeoutMs: 1000}); err == nil {
		t.Fatal("expected missing peer error")
	}
	if _, err := service.Ping(context.Background(), &transportv1.PingRequest{Peer: "peer", TimeoutMs: 0}); err == nil {
		t.Fatal("expected invalid timeout error")
	}
	if _, err := service.Ping(context.Background(), &transportv1.PingRequest{Peer: "peer", TimeoutMs: 300001}); err == nil {
		t.Fatal("expected excessive timeout error")
	}
}

func TestPingErrorDoesNotLeakDetails(t *testing.T) {
	service, err := NewService(failingTransport{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = service.Ping(context.Background(), &transportv1.PingRequest{Peer: "peer", TimeoutMs: 1000})
	if err == nil {
		t.Fatal("expected ping error")
	}
	if strings.Contains(err.Error(), "private address") || strings.Contains(err.Error(), "token") {
		t.Fatalf("error leaked details: %v", err)
	}
}
