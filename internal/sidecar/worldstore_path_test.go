package sidecar

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/transport"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fakePathTransport struct {
	transport.Transport
	paths []string
}

func (transport *fakePathTransport) ConnectionPaths(string) ([]string, error) {
	return transport.paths, nil
}

func newTestClientConn(t *testing.T, dialer func(context.Context, string) (net.Conn, error)) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///candidate", grpc.WithContextDialer(dialer), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func TestMaintainWorldStorePathRetriesAfterFailedCandidateWithoutPoisoningTracker(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	badConn := newTestClientConn(t, func(context.Context, string) (net.Conn, error) { return nil, errors.New("blocked") })
	readyConn := newTestClientConn(t, func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
	})
	defer badConn.Close()
	defer readyConn.Close()
	initialConn := newTestClientConn(t, func(context.Context, string) (net.Conn, error) { return nil, errors.New("initial") })
	defer initialConn.Close()
	initialTracker := authority.NewPathTracker()
	initialTracker.Set("relay")
	initialClient := worldstorev1.NewWorldStoreServiceClient(initialConn)
	readyClient := worldstorev1.NewWorldStoreServiceClient(readyConn)
	proxy, err := NewWorldStoreProxy("node-a", initialClient, WithAuthorityTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	observer := NewUpstreamObserver("node-a", time.Second, nil, func(string, ...any) {})
	observer.SetSelectedPath(initialTracker.Path)
	var attempts atomic.Int32
	dial := func() (*grpc.ClientConn, *authority.PathTracker, worldstorev1.WorldStoreServiceClient, error) {
		nextTracker := authority.NewPathTracker()
		nextTracker.Set("direct")
		if attempts.Add(1) == 1 {
			return badConn, nextTracker, worldstorev1.NewWorldStoreServiceClient(badConn), nil
		}
		return readyConn, nextTracker, readyClient, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go MaintainWorldStorePath(ctx, &fakePathTransport{paths: []string{"direct", "relay"}}, "/ip4/127.0.0.1/udp/1/quic-v1/p2p/x", proxy, observer, initialTracker, initialConn, dial, 10*time.Millisecond, 50*time.Millisecond, 100*time.Millisecond, 20*time.Millisecond, func(string, ...any) {})
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if proxy.upstreamClient() == readyClient {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if proxy.upstreamClient() != readyClient {
		t.Fatalf("failed candidate poisoned path state: upstream not swapped after %d attempts", attempts.Load())
	}
	if attempts.Load() < 2 {
		t.Fatalf("dial attempts = %d, want at least 2 (first candidate must be declined)", attempts.Load())
	}
	if got := observer.selectedPathText(); got != "direct" {
		t.Fatalf("observer selected path = %q, want direct", got)
	}
}
