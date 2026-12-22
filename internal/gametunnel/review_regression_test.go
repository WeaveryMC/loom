package gametunnel

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
)

func TestProxyStreamAbortsOnStreamResetAndReleasesSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	ingress := newTestTransport(t, ctx, directory, "ingress")
	nodeTransport := newTestTransport(t, ctx, directory, "node-b")
	backend, _ := startEchoBackend(t)
	node, err := NewNode(NodeConfig{NodeID: "node-b", Unit: "main-region", Routes: map[string]string{"main-region": backend},
		AllowedIngressPeers: map[string]struct{}{ingress.NodeID(): {}}, MaxConcurrent: 1, HeaderTimeout: 3 * time.Second, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Register(nodeTransport); err != nil {
		t.Fatal(err)
	}
	address := nodeTransport.ListenAddresses()[0]
	header := func(connection string) DataHeader {
		return DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: connection, ObservedAtMillis: time.Now().UnixMilli()}
	}
	first, err := OpenDataStream(ctx, ingress, address, header("conn-reset"))
	if err != nil {
		t.Fatal(err)
	}
	setStreamDeadline(first, time.Now().Add(5*time.Second))
	waitFor(t, 5*time.Second, "first stream slot acquired", func() bool { return len(node.sem) == 1 })
	_ = first.Reset()
	waitFor(t, 5*time.Second, "slot released after stream reset", func() bool { return len(node.sem) == 0 })

	second, err := OpenDataStream(ctx, ingress, address, header("conn-after-reset"))
	if err != nil {
		t.Fatal(err)
	}
	setStreamDeadline(second, time.Now().Add(5*time.Second))
	if _, err := second.Write([]byte("still-alive")); err != nil {
		t.Fatal(err)
	}
	if err := second.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	echoed, err := io.ReadAll(second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(echoed, []byte("still-alive")) {
		t.Fatalf("second stream echo = %q", echoed)
	}
	_ = second.Close()
}

func startResetFirstBackend(t *testing.T) (string, *int32) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var accepted int32
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			count := atomic.AddInt32(&accepted, 1)
			if count == 1 {
				if tcp, ok := connection.(*net.TCPConn); ok {
					_ = tcp.SetLinger(0)
				}
				_ = connection.Close()
				continue
			}
			go func(connection net.Conn) {
				defer connection.Close()
				_, _ = io.Copy(connection, connection)
			}(connection)
		}
	}()
	t.Cleanup(func() { _ = listener.Close() })
	return listener.Addr().String(), &accepted
}

func TestProxyStreamAbortsOnBackendResetAndReleasesSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	ingress := newTestTransport(t, ctx, directory, "ingress")
	nodeTransport := newTestTransport(t, ctx, directory, "node-b")
	backend, accepted := startResetFirstBackend(t)
	node, err := NewNode(NodeConfig{NodeID: "node-b", Unit: "main-region", Routes: map[string]string{"main-region": backend},
		AllowedIngressPeers: map[string]struct{}{ingress.NodeID(): {}}, MaxConcurrent: 1, HeaderTimeout: 3 * time.Second, DialTimeout: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if err := node.Register(nodeTransport); err != nil {
		t.Fatal(err)
	}
	address := nodeTransport.ListenAddresses()[0]
	header := func(connection string) DataHeader {
		return DataHeader{ProtocolVersion: 1, RouteID: "main-region", NodeID: "node-b", ConnectionID: connection, ObservedAtMillis: time.Now().UnixMilli()}
	}
	first, err := OpenDataStream(ctx, ingress, address, header("conn-backend-reset"))
	if err != nil {
		t.Fatal(err)
	}
	setStreamDeadline(first, time.Now().Add(5*time.Second))
	waitFor(t, 5*time.Second, "backend first connection accepted", func() bool { return atomic.LoadInt32(accepted) >= 1 })
	waitFor(t, 5*time.Second, "slot released after backend reset", func() bool { return len(node.sem) == 0 })
	_ = first.Close()

	second, err := OpenDataStream(ctx, ingress, address, header("conn-after-backend-reset"))
	if err != nil {
		t.Fatal(err)
	}
	setStreamDeadline(second, time.Now().Add(5*time.Second))
	if _, err := second.Write([]byte("after-backend-reset")); err != nil {
		t.Fatal(err)
	}
	if err := second.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	echoed, err := io.ReadAll(second)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(echoed, []byte("after-backend-reset")) {
		t.Fatalf("second stream echo = %q", echoed)
	}
	_ = second.Close()
}

func TestServeControlUnauthorizedNewStreamCannotResetState(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	server := newTestTransport(t, ctx, directory, "control-server")
	authorized := newTestTransport(t, ctx, directory, "node-a")
	unauthorized := newTestTransport(t, ctx, directory, "unauthorized")
	registry, err := NewRegistry(RegistryConfig{Nodes: map[string]NodePolicy{
		"node-a": {PeerID: authorized.NodeID(), Unit: "main-region", Routes: []string{"main-region"}},
	}, TTL: 15 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	registration := Registration{ProtocolVersion: ProtocolVersion, NodeID: "node-a", Unit: "main-region",
		RouteIDs: []string{"main-region"}, Ready: true, Sequence: 5, ObservedAtMillis: time.Now().UnixMilli(),
		ListenAddresses: authorized.ListenAddresses()}
	if ack := registry.HandleRegister(authorized.NodeID(), registration); !ack.OK {
		t.Fatalf("seed registration rejected: %+v", ack)
	}
	go func() { _ = ServeControl(ctx, server, registry) }()
	time.Sleep(150 * time.Millisecond)

	send := func(sender transport.Transport, sequence uint64) RegistrationAck {
		t.Helper()
		stream, err := sender.OpenStream(ctx, server.ListenAddresses()[0], ControlProtocol)
		if err != nil {
			t.Fatalf("open control stream: %v", err)
		}
		defer stream.Close()
		if err := WriteRegistration(stream, Registration{ProtocolVersion: ProtocolVersion, NodeID: "node-a", Unit: "main-region",
			RouteIDs: []string{"main-region"}, Ready: true, Sequence: sequence, ObservedAtMillis: time.Now().UnixMilli(),
			ListenAddresses: authorized.ListenAddresses()}); err != nil {
			t.Fatalf("write registration: %v", err)
		}
		ack, err := ReadRegistrationAck(bufio.NewReader(stream))
		if err != nil {
			t.Fatalf("read registration ack: %v", err)
		}
		return ack
	}
	if ack := send(unauthorized, 1); ack.OK {
		t.Fatalf("unauthorized peer registration accepted: %+v", ack)
	}
	state, ok := registry.Node("node-a")
	if !ok || state.Sequence != 5 {
		t.Fatalf("unauthorized new stream changed state: %+v, ok=%v", state, ok)
	}
	if ack := send(authorized, 1); !ack.OK {
		t.Fatalf("authorized new stream sequence reset rejected: %+v", ack)
	}
	state, ok = registry.Node("node-a")
	if !ok || state.Sequence != 1 {
		t.Fatalf("authorized new stream did not reset sequence: %+v, ok=%v", state, ok)
	}
}
