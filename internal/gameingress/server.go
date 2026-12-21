package gameingress

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/gametunnel"
	"github.com/WeaveryMC/loom/internal/placementpublish"
	"github.com/WeaveryMC/loom/internal/transport"
)

// Server is a read-only route consumer and raw TCP forwarding ingress. It owns
// no authority, player-session or world state and never parses Minecraft
// payloads.
type Server struct {
	node       transport.Transport
	options    Options
	logger     *log.Logger
	routes     []Route
	routeByID  map[string]Route
	nodes      map[string]string
	peerToNode map[string]string
	placement  PlacementSource
	resident   *residentPlacement
	now        func() time.Time

	ctx    context.Context
	cancel context.CancelFunc

	started   bool
	closeOnce sync.Once

	mu             sync.Mutex
	listeners      map[string]net.Listener
	routeAddresses map[string]string
	registrations  map[string]*nodeRegistration
	activeConns    map[uint64]net.Conn
	nextConn       uint64
	nextControl    uint64
	activeTotal    int
	activeByIP     map[string]int
	activeByRoute  map[string]int
	activeByNode   map[string]int
}

// registration is the ingress's view of one node's latest control heartbeat.
type nodeRegistration struct {
	nodeID           string
	peerID           string
	ready            bool
	sequence         uint64
	observedAtMillis int64
	receivedAt       time.Time
	routeIDs         map[string]struct{}
	addresses        []string
	controlID        uint64
}

// NewServer validates options and returns an ingress bound to an already
// constructed Loom transport. Call Start to bind listeners.
func NewServer(node transport.Transport, options Options) (*Server, error) {
	if node == nil {
		return nil, errors.New("transport is required")
	}
	normalized, nodes, peerToNode, err := options.normalized()
	if err != nil {
		return nil, err
	}
	var placement PlacementSource
	var resident *residentPlacement
	if normalized.ResidentPeer != "" {
		resident, err = newResidentPlacement(normalized.ResidentPeer, normalized.ResidentKeys, normalized.ResidentRequireSignature, normalized.ResidentStateDir, normalized.Logger)
		if err != nil {
			return nil, err
		}
		placement = resident
	} else {
		placement = normalized.PlacementSource
		if placement == nil {
			placement = FilePlacementSource{Path: normalized.PlacementViewFile}
		}
	}
	routeByID := make(map[string]Route, len(normalized.Routes))
	for _, route := range normalized.Routes {
		routeByID[route.ID] = route
	}
	server := &Server{
		node:           node,
		options:        normalized,
		logger:         normalized.Logger,
		routes:         normalized.Routes,
		routeByID:      routeByID,
		nodes:          nodes,
		peerToNode:     peerToNode,
		placement:      placement,
		resident:       resident,
		now:            time.Now,
		listeners:      make(map[string]net.Listener),
		routeAddresses: make(map[string]string),
		registrations:  make(map[string]*nodeRegistration),
		activeConns:    make(map[uint64]net.Conn),
		activeByIP:     make(map[string]int),
		activeByRoute:  make(map[string]int),
		activeByNode:   make(map[string]int),
	}
	if resident != nil {
		resident.now = func() time.Time { return server.now() }
	}
	return server, nil
}

func (server *Server) logf(format string, arguments ...any) {
	server.logger.Printf(format, arguments...)
}

// NodeID returns the ingress libp2p Peer ID (public identity for node allowlists).
func (server *Server) NodeID() string {
	return server.node.NodeID()
}

// ListenAddresses returns the ingress libp2p listen addresses.
func (server *Server) ListenAddresses() []string {
	return server.node.ListenAddresses()
}

// RouteStatuses returns the actual public TCP listener addresses for each route.
func (server *Server) RouteStatuses() []RouteStatus {
	server.mu.Lock()
	defer server.mu.Unlock()
	statuses := make([]RouteStatus, 0, len(server.routes))
	for _, route := range server.routes {
		address := server.routeAddresses[route.ID]
		if address == "" {
			address = route.ListenAddr
		}
		statuses = append(statuses, RouteStatus{RouteID: route.ID, ListenAddress: address})
	}
	return statuses
}

// Start registers the control stream handler and binds every public route
// listener. It is non-blocking; the caller waits for its context and calls Close.
func (server *Server) Start(ctx context.Context) error {
	server.mu.Lock()
	if server.started {
		server.mu.Unlock()
		return errors.New("ingress already started")
	}
	server.started = true
	server.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	server.ctx, server.cancel = context.WithCancel(ctx)
	server.node.SetStreamHandler(gametunnel.ControlProtocol, server.handleControlStream)
	if server.resident != nil {
		server.node.SetStreamHandler(placementpublish.Protocol, server.resident.handleStream)
	}
	for _, route := range server.routes {
		listener, err := net.Listen("tcp", route.ListenAddr)
		if err != nil {
			server.Close()
			return fmt.Errorf("listen route %s on %s: %w", route.ID, route.ListenAddr, err)
		}
		server.mu.Lock()
		server.listeners[route.ID] = listener
		server.routeAddresses[route.ID] = listener.Addr().String()
		server.mu.Unlock()
		go server.acceptLoop(route.ID, listener)
	}
	go func() {
		<-server.ctx.Done()
		server.Close()
	}()
	server.logf("LOOM_GAME_INGRESS event=start node_id=%s routes=%d nodes=%d ready_ttl=%s stream_open_timeout=%s max_connections=%d max_per_ip=%d max_per_route=%d max_per_node=%d",
		server.node.NodeID(), len(server.routes), len(server.nodes), server.options.ReadyTTL, server.options.StreamOpenTimeout,
		server.options.MaxConnections, server.options.MaxConnectionsPerIP, server.options.MaxConnectionsPerRoute, server.options.MaxConnectionsPerNode)
	return nil
}

// Close closes all listeners and active player connections. It is idempotent.
func (server *Server) Close() {
	server.closeOnce.Do(func() {
		if server.cancel != nil {
			server.cancel()
		}
		server.mu.Lock()
		listeners := make([]net.Listener, 0, len(server.listeners))
		for _, listener := range server.listeners {
			listeners = append(listeners, listener)
		}
		connections := make([]net.Conn, 0, len(server.activeConns))
		for _, connection := range server.activeConns {
			connections = append(connections, connection)
		}
		server.listeners = make(map[string]net.Listener)
		server.activeConns = make(map[uint64]net.Conn)
		server.mu.Unlock()
		for _, listener := range listeners {
			_ = listener.Close()
		}
		for _, connection := range connections {
			_ = connection.Close()
		}
	})
}

func newConnectionID() string {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return fmt.Sprintf("conn-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(raw[:])
}
