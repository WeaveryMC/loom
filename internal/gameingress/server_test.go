package gameingress

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/gametunnel"
	"github.com/WeaveryMC/loom/internal/ingress"
	"github.com/WeaveryMC/loom/internal/transport"
	ma "github.com/multiformats/go-multiaddr"
)

type testHarness struct {
	t             *testing.T
	dir           string
	server        *Server
	ingress       transport.Transport
	nodes         map[string]transport.Transport
	placementPath string
	routeAddr     string
	ingressAddr   string
	ingressPeerID string
}

func newTestTransport(t *testing.T, dir, name string) transport.Transport {
	t.Helper()
	node, err := transport.NewLibp2p(context.Background(), transport.Config{
		IdentityPath:    filepath.Join(dir, name+".key"),
		ListenAddresses: []string{"/ip4/127.0.0.1/tcp/0"},
	})
	if err != nil {
		t.Fatalf("new test transport %s: %v", name, err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func peerAddress(t *testing.T, node transport.Transport) string {
	t.Helper()
	for _, raw := range node.ListenAddresses() {
		if !strings.Contains(raw, "/tcp/") {
			continue
		}
		address, err := ma.NewMultiaddr(raw)
		if err != nil {
			continue
		}
		parts := ma.Split(address)
		if len(parts) > 0 && parts[len(parts)-1].Protocol().Name == "p2p" {
			return address.String()
		}
		return address.Encapsulate(ma.StringCast("/p2p/" + node.NodeID())).String()
	}
	t.Fatalf("no TCP listen address in %v", node.ListenAddresses())
	return ""
}

func writePlacementView(t *testing.T, path, owner string, observedAt time.Time, staleMillis int64) {
	t.Helper()
	view := ingress.PlacementView{
		SchemaVersion:    ingress.PlacementViewSchemaVersion,
		Revision:         fmt.Sprintf("rev-%s-%d", owner, time.Now().UnixNano()),
		ObservedAtMillis: observedAt.UnixMilli(),
		StaleMillis:      staleMillis,
		Units: []ingress.UnitFootprint{{
			Unit: "main-region", World: "minecraft:overworld", MainX: 100, MainZ: 100,
		}},
	}
	for dx := -1; dx <= 1; dx++ {
		for dz := -1; dz <= 1; dz++ {
			view.Placements = append(view.Placements, ingress.PlacementRecord{
				World: "minecraft:overworld", X: 100 + dx, Z: 100 + dz,
				OwnerNodeID: owner, Generation: 1, State: "active",
			})
		}
	}
	encoded, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal placement view: %v", err)
	}
	if err := os.WriteFile(path, encoded, 0o600); err != nil {
		t.Fatalf("write placement view: %v", err)
	}
}

func newHarness(t *testing.T, nodeNames []string, mutate func(*Options)) *testHarness {
	t.Helper()
	dir := t.TempDir()
	nodes := make(map[string]transport.Transport, len(nodeNames))
	for _, name := range nodeNames {
		nodes[name] = newTestTransport(t, dir, name)
	}
	ingressNode := newTestTransport(t, dir, "ingress")
	placementPath := filepath.Join(dir, "placement.json")
	writePlacementView(t, placementPath, nodeNames[0], time.Now(), 3600*1000)
	options := Options{
		Routes:            []Route{{ID: "main-region", ListenAddr: "127.0.0.1:0"}},
		Nodes:             make(map[string]string, len(nodes)),
		PlacementViewFile: placementPath,
		Logger:            log.New(io.Discard, "", 0),
	}
	for name, node := range nodes {
		options.Nodes[name] = node.NodeID()
	}
	if mutate != nil {
		mutate(&options)
	}
	server, err := NewServer(ingressNode, options)
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := server.Start(ctx); err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		server.Close()
	})
	statuses := server.RouteStatuses()
	if len(statuses) != 1 {
		t.Fatalf("route statuses: %+v", statuses)
	}
	return &testHarness{
		t: t, dir: dir, server: server, ingress: ingressNode, nodes: nodes,
		placementPath: placementPath, routeAddr: statuses[0].ListenAddress,
		ingressAddr: peerAddress(t, ingressNode), ingressPeerID: ingressNode.NodeID(),
	}
}

type testControl struct {
	t        *testing.T
	stream   transport.Stream
	reader   *bufio.Reader
	nodeID   string
	sequence uint64
	harness  *testHarness
}

func (harness *testHarness) openControl(nodeID string) *testControl {
	harness.t.Helper()
	node := harness.nodes[nodeID]
	stream, err := node.OpenStream(context.Background(), harness.ingressAddr, gametunnel.ControlProtocol)
	if err != nil {
		harness.t.Fatalf("open control stream: %v", err)
	}
	control := &testControl{t: harness.t, stream: stream, reader: bufio.NewReader(stream), nodeID: nodeID, harness: harness}
	harness.t.Cleanup(func() { _ = stream.Close() })
	return control
}

func (control *testControl) send(ready bool, routes []string, overrideNodeID string) gametunnel.RegistrationAck {
	control.t.Helper()
	control.sequence++
	node := control.harness.nodes[control.nodeID]
	nodeID := control.nodeID
	if overrideNodeID != "" {
		nodeID = overrideNodeID
	}
	registration := gametunnel.Registration{
		ProtocolVersion:  gametunnel.ProtocolVersion,
		NodeID:           nodeID,
		Unit:             "main-region",
		RouteIDs:         routes,
		Ready:            ready,
		Sequence:         control.sequence,
		ObservedAtMillis: time.Now().UnixMilli(),
		ListenAddresses:  node.ListenAddresses(),
	}
	if err := gametunnel.WriteJSONLine(control.stream, registration, gametunnel.MaxControlLineBytes); err != nil {
		control.t.Fatalf("write registration: %v", err)
	}
	var ack gametunnel.RegistrationAck
	if err := gametunnel.ReadJSONLine(control.reader, &ack, gametunnel.MaxControlLineBytes); err != nil {
		control.t.Fatalf("read registration ack: %v", err)
	}
	return ack
}

func startEchoBackend(t *testing.T, prefix, afterEOF string) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo backend: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			go func(connection net.Conn) {
				defer connection.Close()
				if prefix != "" {
					_, _ = io.WriteString(connection, prefix)
				}
				_, _ = io.Copy(connection, connection)
				if afterEOF != "" {
					_, _ = io.WriteString(connection, afterEOF)
				}
			}(connection)
		}
	}()
	return listener.Addr().String()
}

func bridgeTestNode(reader *bufio.Reader, stream transport.Stream, backend net.Conn) {
	var once sync.Once
	abort := func() {
		once.Do(func() {
			_ = backend.Close()
			_ = stream.Reset()
		})
	}
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		_, err := io.Copy(backend, reader)
		if err == nil {
			if closeWriter, ok := backend.(interface{ CloseWrite() error }); ok {
				err = closeWriter.CloseWrite()
			}
		}
		if err != nil {
			abort()
		}
	}()
	go func() {
		defer wait.Done()
		_, err := io.Copy(stream, backend)
		if err == nil {
			err = stream.CloseWrite()
		}
		if err != nil {
			abort()
		}
	}()
	wait.Wait()
}

func installTestNodeHandler(t *testing.T, harness *testHarness, nodeID, backendAddr, routeID string, headers *[]gametunnel.DataHeader, headersMu *sync.Mutex) {
	t.Helper()
	node := harness.nodes[nodeID]
	node.SetStreamHandler(gametunnel.DataProtocol, func(stream transport.Stream) {
		defer func() { _ = stream.Close() }()
		peerStream, ok := stream.(transport.PeerStream)
		if !ok || peerStream.RemotePeerID() != harness.ingressPeerID {
			return
		}
		reader := bufio.NewReader(stream)
		var header gametunnel.DataHeader
		if err := gametunnel.ReadJSONLine(reader, &header, gametunnel.MaxDataHeaderBytes); err != nil {
			return
		}
		if headers != nil {
			headersMu.Lock()
			*headers = append(*headers, header)
			headersMu.Unlock()
		}
		if header.ProtocolVersion != gametunnel.ProtocolVersion || header.NodeID != nodeID || header.RouteID != routeID {
			return
		}
		backend, err := net.DialTimeout("tcp", backendAddr, 2*time.Second)
		if err != nil {
			return
		}
		defer backend.Close()
		bridgeTestNode(reader, stream, backend)
	})
}

func dialRoute(t *testing.T, harness *testHarness) net.Conn {
	t.Helper()
	connection, err := net.DialTimeout("tcp", harness.routeAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial route: %v", err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return connection
}

func readN(t *testing.T, connection net.Conn, count int) string {
	t.Helper()
	_ = connection.SetReadDeadline(time.Now().Add(3 * time.Second))
	buffer := make([]byte, count)
	if _, err := io.ReadFull(connection, buffer); err != nil {
		t.Fatalf("read %d bytes: %v", count, err)
	}
	return string(buffer)
}

func assertClosed(t *testing.T, connection net.Conn) {
	t.Helper()
	_ = connection.SetReadDeadline(time.Now().Add(3 * time.Second))
	buffer := make([]byte, 1)
	count, err := connection.Read(buffer)
	if count != 0 || err == nil {
		t.Fatalf("expected closed connection, read count=%d err=%v", count, err)
	}
	if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
		t.Fatalf("connection stayed open until read deadline")
	}
}

func TestIngressForwardsPlayerTraffic(t *testing.T) {
	harness := newHarness(t, []string{"node-a"}, nil)
	backend := startEchoBackend(t, "", "")
	var headers []gametunnel.DataHeader
	var headersMu sync.Mutex
	installTestNodeHandler(t, harness, "node-a", backend, "main-region", &headers, &headersMu)
	control := harness.openControl("node-a")
	ack := control.send(true, []string{"main-region"}, "")
	if !ack.OK || len(ack.AcceptedRouteIDs) != 1 || ack.AcceptedRouteIDs[0] != "main-region" {
		t.Fatalf("unexpected registration ack: %+v", ack)
	}
	client := dialRoute(t, harness)
	if _, err := io.WriteString(client, "hello"); err != nil {
		t.Fatalf("write player bytes: %v", err)
	}
	if got := readN(t, client, 5); got != "hello" {
		t.Fatalf("echo mismatch: %q", got)
	}
	headersMu.Lock()
	defer headersMu.Unlock()
	if len(headers) != 1 {
		t.Fatalf("headers: %+v", headers)
	}
	header := headers[0]
	if header.ProtocolVersion != gametunnel.ProtocolVersion || header.RouteID != "main-region" || header.NodeID != "node-a" || header.ConnectionID == "" || header.ObservedAtMillis <= 0 {
		t.Fatalf("unexpected data header: %+v", header)
	}
}

func TestOwnerSwitchRoutesNewConnectionsToStandby(t *testing.T) {
	harness := newHarness(t, []string{"node-a", "node-b"}, nil)
	backendA := startEchoBackend(t, "A", "")
	backendB := startEchoBackend(t, "B", "")
	var headers []gametunnel.DataHeader
	var headersMu sync.Mutex
	installTestNodeHandler(t, harness, "node-a", backendA, "main-region", &headers, &headersMu)
	installTestNodeHandler(t, harness, "node-b", backendB, "main-region", &headers, &headersMu)
	controlA := harness.openControl("node-a")
	controlA.send(true, []string{"main-region"}, "")
	controlB := harness.openControl("node-b")
	controlB.send(true, []string{"main-region"}, "")
	clientA := dialRoute(t, harness)
	if got := readN(t, clientA, 1); got != "A" {
		t.Fatalf("initial owner prefix: %q", got)
	}
	writePlacementView(t, harness.placementPath, "node-b", time.Now(), 3600*1000)
	clientB := dialRoute(t, harness)
	if got := readN(t, clientB, 1); got != "B" {
		t.Fatalf("standby prefix: %q", got)
	}
	if _, err := io.WriteString(clientA, "z"); err != nil {
		t.Fatalf("old connection write: %v", err)
	}
	if got := readN(t, clientA, 1); got != "z" {
		t.Fatalf("old connection echo: %q", got)
	}
	headersMu.Lock()
	defer headersMu.Unlock()
	if len(headers) != 2 || headers[0].NodeID != "node-a" || headers[1].NodeID != "node-b" {
		t.Fatalf("unexpected headers: %+v", headers)
	}
}

func TestFailClosedWithoutReadyOrFreshTarget(t *testing.T) {
	harness := newHarness(t, []string{"node-a"}, nil)
	backend := startEchoBackend(t, "", "")
	installTestNodeHandler(t, harness, "node-a", backend, "main-region", nil, nil)
	client := dialRoute(t, harness)
	assertClosed(t, client)
	control := harness.openControl("node-a")
	if ack := control.send(false, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("ready=false registration should be accepted for tracking: %+v", ack)
	}
	client = dialRoute(t, harness)
	assertClosed(t, client)
	if ack := control.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("ready registration rejected: %+v", ack)
	}
	client = dialRoute(t, harness)
	if _, err := io.WriteString(client, "ok"); err != nil {
		t.Fatalf("write ready client: %v", err)
	}
	if got := readN(t, client, 2); got != "ok" {
		t.Fatalf("ready client echo: %q", got)
	}
	_ = client.Close()
	writePlacementView(t, harness.placementPath, "node-a", time.Now().Add(-10*time.Second), 1000)
	client = dialRoute(t, harness)
	assertClosed(t, client)
}

func TestRegistrationTTLExpiryAndHeartbeatRecovery(t *testing.T) {
	harness := newHarness(t, []string{"node-a"}, func(options *Options) {
		options.ReadyTTL = 300 * time.Millisecond
	})
	backend := startEchoBackend(t, "", "")
	installTestNodeHandler(t, harness, "node-a", backend, "main-region", nil, nil)
	control := harness.openControl("node-a")
	if ack := control.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("registration rejected: %+v", ack)
	}
	client := dialRoute(t, harness)
	if _, err := io.WriteString(client, "ok"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if got := readN(t, client, 2); got != "ok" {
		t.Fatalf("echo: %q", got)
	}
	_ = client.Close()
	time.Sleep(500 * time.Millisecond)
	client = dialRoute(t, harness)
	assertClosed(t, client)
	if ack := control.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("heartbeat rejected: %+v", ack)
	}
	client = dialRoute(t, harness)
	if _, err := io.WriteString(client, "up"); err != nil {
		t.Fatalf("write after heartbeat: %v", err)
	}
	if got := readN(t, client, 2); got != "up" {
		t.Fatalf("echo after heartbeat: %q", got)
	}
}

func TestAllowlistRejectsUnknownPeerAndMismatchedNode(t *testing.T) {
	harness := newHarness(t, []string{"node-a"}, nil)
	unknown := newTestTransport(t, harness.dir, "unknown")
	stream, err := unknown.OpenStream(context.Background(), harness.ingressAddr, gametunnel.ControlProtocol)
	if err != nil {
		t.Fatalf("open unknown control stream: %v", err)
	}
	defer stream.Close()
	registration := gametunnel.Registration{
		ProtocolVersion: gametunnel.ProtocolVersion, NodeID: "node-a", Unit: "main-region",
		RouteIDs: []string{"main-region"}, Ready: true, Sequence: 1,
		ObservedAtMillis: time.Now().UnixMilli(), ListenAddresses: harness.nodes["node-a"].ListenAddresses(),
	}
	if err := gametunnel.WriteJSONLine(stream, registration, gametunnel.MaxControlLineBytes); err != nil {
		t.Fatalf("write unknown registration: %v", err)
	}
	if peerStream, ok := stream.(transport.PeerStream); ok {
		_ = peerStream.SetReadDeadline(time.Now().Add(2 * time.Second))
	}
	var ack gametunnel.RegistrationAck
	if err := gametunnel.ReadJSONLine(bufio.NewReader(stream), &ack, gametunnel.MaxControlLineBytes); err == nil {
		t.Fatalf("unknown peer unexpectedly got ack: %+v", ack)
	}
	control := harness.openControl("node-a")
	if ack := control.send(false, []string{"main-region"}, "node-b"); ack.OK || ack.Reason != "node_id_mismatch" {
		t.Fatalf("mismatched node id ack: %+v", ack)
	}
}

func TestHalfCloseAfterPlayerEOF(t *testing.T) {
	harness := newHarness(t, []string{"node-a"}, nil)
	backend := startEchoBackend(t, "", "DONE")
	installTestNodeHandler(t, harness, "node-a", backend, "main-region", nil, nil)
	control := harness.openControl("node-a")
	if ack := control.send(true, []string{"main-region"}, ""); !ack.OK {
		t.Fatalf("registration rejected: %+v", ack)
	}
	client := dialRoute(t, harness)
	tcpClient, ok := client.(*net.TCPConn)
	if !ok {
		t.Fatalf("client is not TCP")
	}
	if _, err := io.WriteString(client, "ping"); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := tcpClient.CloseWrite(); err != nil {
		t.Fatalf("client CloseWrite: %v", err)
	}
	_ = client.SetReadDeadline(time.Now().Add(3 * time.Second))
	response, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("read half-close response: %v", err)
	}
	if string(response) != "pingDONE" {
		t.Fatalf("half-close response: %q", response)
	}
}

func TestReserveLimits(t *testing.T) {
	cases := []struct {
		name    string
		options Options
		want    string
	}{
		{name: "global", options: Options{MaxConnections: 1}, want: "max_connections"},
		{name: "per_ip", options: Options{MaxConnectionsPerIP: 1}, want: "max_connections_per_ip"},
		{name: "per_route", options: Options{MaxConnectionsPerRoute: 1}, want: "max_connections_per_route"},
		{name: "per_node", options: Options{MaxConnectionsPerNode: 1}, want: "max_connections_per_node"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			server := &Server{
				options:       testCase.options,
				activeByIP:    make(map[string]int),
				activeByRoute: make(map[string]int),
				activeByNode:  make(map[string]int),
			}
			first, reason := server.reserve("main-region", "127.0.0.1", "node-a")
			if reason != "" || first == nil {
				t.Fatalf("first reservation failed: %s", reason)
			}
			second, reason := server.reserve("main-region", "127.0.0.1", "node-a")
			if second != nil || reason != testCase.want {
				t.Fatalf("second reservation: reservation=%v reason=%q want=%q", second != nil, reason, testCase.want)
			}
			first.release()
			third, reason := server.reserve("main-region", "127.0.0.1", "node-a")
			if third == nil || reason != "" {
				t.Fatalf("reservation after release failed: %s", reason)
			}
			third.release()
		})
	}
}
