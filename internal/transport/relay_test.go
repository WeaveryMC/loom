package transport

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
	circuitclient "github.com/libp2p/go-libp2p/p2p/protocol/circuitv2/client"
	ma "github.com/multiformats/go-multiaddr"
)

func TestRelayRequiresAllowlist(t *testing.T) {
	_, err := NewLibp2p(context.Background(), Config{
		IdentityPath: filepath.Join(t.TempDir(), "relay.key"),
		RelayService: true,
		ForcePublic:  true,
	})
	if err == nil {
		t.Fatal("expected non-empty allowlist error")
	}
}

func TestRelayedPingAndACL(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	directory := t.TempDir()
	relayKey := filepath.Join(directory, "relay.key")
	serverKey := filepath.Join(directory, "server.key")
	clientKey := filepath.Join(directory, "client.key")
	unauthorizedKey := filepath.Join(directory, "unauthorized.key")
	serverID := identityID(t, serverKey)
	clientID := identityID(t, clientKey)

	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:             relayKey,
		ListenAddresses:          []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:              true,
		RelayService:             true,
		NATService:               true,
		AllowedPeers:             []string{serverID, clientID},
		reservationAddressFilter: func(ma.Multiaddr) bool { return true },
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayAddress := relayNode.ListenAddresses()[0]
	t.Logf("relay address: %s", relayAddress)

	server, err := NewLibp2p(ctx, Config{
		IdentityPath:    serverKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	relayInfo, err := peer.AddrInfoFromString(relayAddress)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := circuitclient.Reserve(ctx, server.(*libp2pTransport).host, *relayInfo); err != nil {
		t.Fatal(err)
	}
	serverRelayAddress := relayAddress + "/p2p-circuit/p2p/" + server.NodeID()

	client, err := NewLibp2p(ctx, Config{
		IdentityPath:    clientKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Ping(ctx, serverRelayAddress); err != nil {
		t.Fatal(err)
	}
	paths, err := client.ConnectionPaths(serverRelayAddress)
	if err != nil {
		t.Fatal(err)
	}
	if !containsString(paths, "relay") {
		t.Fatalf("expected relay path, got %v", paths)
	}

	unauthorized, err := NewLibp2p(ctx, Config{
		IdentityPath:    unauthorizedKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer unauthorized.Close()
	pingCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	defer stop()
	if _, err := unauthorized.Ping(pingCtx, serverRelayAddress); err == nil {
		t.Fatal("expected unauthorized relay connection to fail")
	}
}

func identityID(t *testing.T, path string) string {
	t.Helper()
	key, err := LoadOrCreateIdentity(path)
	if err != nil {
		t.Fatal(err)
	}
	id, err := NodeIDFromIdentity(key)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func TestStaticPrivateRelayAutoReservationAndRelayPath(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	directory := t.TempDir()
	relayKey := filepath.Join(directory, "relay.key")
	serverKey := filepath.Join(directory, "server.key")
	clientKey := filepath.Join(directory, "client.key")
	serverID := identityID(t, serverKey)
	clientID := identityID(t, clientKey)
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:    relayKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		NATService:      true,
		AllowedPeers:    []string{serverID, clientID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayAddress := relayNode.ListenAddresses()[0]
	server, err := NewLibp2p(ctx, Config{
		IdentityPath:       serverKey,
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:       []string{relayAddress},
		ForcePrivate:       true,
		EnableHolePunching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	server.SetStreamHandler("/loom/relay-poc/1.0.0", func(stream Stream) {
		_, _ = io.Copy(stream, stream)
		_ = stream.Close()
	})
	waitCtx, waitCancel := context.WithTimeout(ctx, 5*time.Second)
	serverRelayAddress, err := server.WaitForRelayAddress(waitCtx)
	waitCancel()
	if err != nil {
		t.Fatalf("WaitForRelayAddress for a private static relay: %v", err)
	}
	if !containsString(server.ListenAddresses(), serverRelayAddress) {
		t.Fatalf("relay address %q is not in listen addresses %v", serverRelayAddress, server.ListenAddresses())
	}
	if serverRelayAddress != relayAddress+"/p2p-circuit/p2p/"+server.NodeID() {
		t.Fatalf("relay address = %q, want %q", serverRelayAddress, relayAddress+"/p2p-circuit/p2p/"+server.NodeID())
	}
	client, err := NewLibp2p(ctx, Config{
		IdentityPath:       clientKey,
		ListenAddresses:    []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		EnableHolePunching: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.Ping(ctx, serverRelayAddress); err != nil {
		t.Fatalf("relayed ping through private static relay: %v", err)
	}
	paths, err := client.ConnectionPaths(serverRelayAddress)
	if err != nil {
		t.Fatal(err)
	}
	if !containsString(paths, "relay") {
		t.Fatalf("expected a relay connection path, got %v", paths)
	}
	for _, path := range paths {
		if path != "direct" && path != "relay" {
			t.Fatalf("ConnectionPaths exposed a non-classified path %q", path)
		}
	}
	stream, err := client.OpenStream(ctx, serverRelayAddress, "/loom/relay-poc/1.0.0")
	if err != nil {
		t.Fatalf("OpenStream over a limited relay connection: %v", err)
	}
	defer stream.Close()
	if _, err := stream.Write([]byte("relay")); err != nil {
		t.Fatal(err)
	}
	reply := make([]byte, 5)
	if _, err := io.ReadFull(stream, reply); err != nil || string(reply) != "relay" {
		t.Fatalf("relayed stream reply = %q, %v", reply, err)
	}
}

func TestStaticPrivateRelayReservationRequiresACL(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	directory := t.TempDir()
	relayKey := filepath.Join(directory, "relay.key")
	allowedKey := filepath.Join(directory, "allowed.key")
	deniedKey := filepath.Join(directory, "denied.key")
	allowedID := identityID(t, allowedKey)
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:    relayKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		AllowedPeers:    []string{allowedID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayAddress := relayNode.ListenAddresses()[0]
	denied, err := NewLibp2p(ctx, Config{
		IdentityPath:    deniedKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:    []string{relayAddress},
		ForcePrivate:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer denied.Close()
	waitCtx, waitCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer waitCancel()
	if address, err := denied.WaitForRelayAddress(waitCtx); err == nil {
		t.Fatalf("unauthorized peer obtained relay address %q", address)
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unauthorized relay wait error = %v, want DeadlineExceeded", err)
	}
}

// syncLogBuffer is a goroutine-safe writer for capturing standard log output
// in tests: background relay goroutines log while the test reads the buffer.
type syncLogBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (logBuffer *syncLogBuffer) Write(p []byte) (int, error) {
	logBuffer.mutex.Lock()
	defer logBuffer.mutex.Unlock()
	return logBuffer.buffer.Write(p)
}

func (logBuffer *syncLogBuffer) String() string {
	logBuffer.mutex.Lock()
	defer logBuffer.mutex.Unlock()
	return logBuffer.buffer.String()
}

func (logBuffer *syncLogBuffer) Reset() {
	logBuffer.mutex.Lock()
	defer logBuffer.mutex.Unlock()
	logBuffer.buffer.Reset()
}

func captureStandardLog(t *testing.T) *syncLogBuffer {
	t.Helper()
	buffer := &syncLogBuffer{}
	previous := log.Writer()
	log.SetOutput(buffer)
	t.Cleanup(func() { log.SetOutput(previous) })
	return buffer
}

func requireNoPrivateAddressInLog(t *testing.T, label, text string) {
	t.Helper()
	for _, value := range []string{"/ip4/", "/ip6/", "/udp/", "/tcp/", "/dns4/", "/dns6/", "p2p-circuit"} {
		if strings.Contains(text, value) {
			t.Fatalf("%s log leaked multiaddr component %q: %q", label, value, text)
		}
	}
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`\b10\.\d+\.\d+\.\d+\b`),
		regexp.MustCompile(`\b192\.168\.\d+\.\d+\b`),
		regexp.MustCompile(`\b172\.(1[6-9]|2[0-9]|3[01])\.\d+\.\d+\b`),
		regexp.MustCompile(`\b127\.\d+\.\d+\.\d+\b`),
	}
	for _, pattern := range patterns {
		if pattern.MatchString(text) {
			t.Fatalf("%s log leaked private/loopback IPv4 (%s): %q", label, pattern.String(), text)
		}
	}
}

func TestPrivateRelayLogsRedactAddresses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping local relay integration test in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	logs := captureStandardLog(t)
	directory := t.TempDir()
	relayKey := filepath.Join(directory, "relay.key")
	serverKey := filepath.Join(directory, "server.key")
	serverID := identityID(t, serverKey)
	relayNode, err := NewLibp2p(ctx, Config{
		IdentityPath:    relayKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		ForcePublic:     true,
		RelayService:    true,
		AllowedPeers:    []string{serverID},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer relayNode.Close()
	relayAddress := relayNode.ListenAddresses()[0]
	server, err := NewLibp2p(ctx, Config{
		IdentityPath:    serverKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:    []string{relayAddress},
		ForcePrivate:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	waitCtx, waitCancel := context.WithTimeout(ctx, 3*time.Second)
	if _, err := server.WaitForRelayAddress(waitCtx); err != nil {
		waitCancel()
		t.Fatalf("WaitForRelayAddress: %v", err)
	}
	waitCancel()
	successLog := logs.String()
	if !strings.Contains(successLog, "loom relay reservation established relay="+relayNode.NodeID()) {
		t.Fatalf("missing redacted success log: %q", successLog)
	}
	if strings.Contains(successLog, relayAddress) || strings.Contains(successLog, "circuit=") {
		t.Fatalf("success log leaked relay multiaddr/circuit: %q", successLog)
	}
	requireNoPrivateAddressInLog(t, "success", successLog)

	// Failure path: a node not in the relay ACL can never reserve.
	logs.Reset()
	deniedKey := filepath.Join(directory, "denied.key")
	denied, err := NewLibp2p(ctx, Config{
		IdentityPath:    deniedKey,
		ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"},
		StaticRelays:    []string{relayAddress},
		ForcePrivate:    true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer denied.Close()
	failCtx, failCancel := context.WithTimeout(ctx, 2*time.Second)
	address, waitErr := denied.WaitForRelayAddress(failCtx)
	failCancel()
	if waitErr == nil {
		t.Fatalf("denied peer obtained relay address %q", address)
	}
	if !errors.Is(waitErr, context.DeadlineExceeded) {
		t.Fatalf("denied relay wait error = %v, want DeadlineExceeded", waitErr)
	}
	if !strings.Contains(waitErr.Error(), "last reservation failure=reservation_PERMISSION_DENIED") {
		t.Fatalf("denied relay wait error lacks failure category: %v", waitErr)
	}
	requireNoPrivateAddressInLog(t, "wait error", waitErr.Error())
	failLog := logs.String()
	if !strings.Contains(failLog, "loom relay reservation failed relay="+relayNode.NodeID()) {
		t.Fatalf("missing redacted failure log: %q", failLog)
	}
	if !strings.Contains(failLog, "category=") || strings.Contains(failLog, "err=") {
		t.Fatalf("failure log is not category-redacted: %q", failLog)
	}
	requireNoPrivateAddressInLog(t, "failure", failLog)
	if err := denied.Close(); err != nil {
		t.Fatal(err)
	}

	raw := errors.New("dial /ip4/10.11.12.13/udp/44001/quic-v1 failed")
	if category := relayFailureCategory(raw); category != "connect_failed" || strings.Contains(category, "10.") {
		t.Fatalf("relayFailureCategory leaked or misclassified: %q", category)
	}
	if category := relayFailureCategory(context.DeadlineExceeded); category != "timeout" {
		t.Fatalf("deadline category = %q, want timeout", category)
	}
}
