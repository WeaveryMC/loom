// Package gametunnel implements the authenticated Loom game-stream tunnel: a node registers
// outbound to a public ingress peer, reports readiness, and accepts data streams only from
// allowlisted ingress peers. The ingress side is responsible for public TCP listeners and
// choosing the current placement owner; this package never authorizes placement or routes
// to an arbitrary local port.
package gametunnel

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/transport"
	"github.com/libp2p/go-libp2p/core/peer"
)

var (
	nodeIDPattern       = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	routePattern        = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	connectionIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
)

// NodePolicy is the ingress allowlist entry for one node.
type NodePolicy struct {
	PeerID string
	Unit   string
	Routes []string
}

// RegistryConfig configures the ingress-side registration/readiness projection.
type RegistryConfig struct {
	Nodes map[string]NodePolicy
	TTL   time.Duration
	Now   func() time.Time
}

// NodeState is the latest fresh registration projection for a node. It is a readiness/health
// projection only: placement ownership and fencing remain authoritative elsewhere.
type NodeState struct {
	NodeID           string
	Unit             string
	PeerID           string
	RouteIDs         []string
	Ready            bool
	Sequence         uint64
	ObservedAtMillis int64
	ReceivedAtMS     int64
	ListenAddresses  []string
	RelayAddress     string
}

// Registry validates controller heartbeats and exposes fresh, ready nodes per route.
type Registry struct {
	mu       sync.Mutex
	policies map[string]NodePolicy
	byPeer   map[string]string
	states   map[string]NodeState
	ttl      time.Duration
	now      func() time.Time
}

// NewRegistry validates policies and builds a registration registry.
func NewRegistry(config RegistryConfig) (*Registry, error) {
	if len(config.Nodes) == 0 {
		return nil, errors.New("game tunnel registry requires at least one node policy")
	}
	if config.TTL <= 0 {
		return nil, errors.New("game tunnel registry TTL must be positive")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	registry := &Registry{policies: make(map[string]NodePolicy, len(config.Nodes)), byPeer: make(map[string]string), states: make(map[string]NodeState), ttl: config.TTL, now: config.Now}
	for nodeID, policy := range config.Nodes {
		if !nodeIDPattern.MatchString(nodeID) {
			return nil, fmt.Errorf("invalid game tunnel node_id %q", nodeID)
		}
		if _, err := peer.Decode(policy.PeerID); err != nil {
			return nil, fmt.Errorf("invalid peer ID for node %q: %w", nodeID, err)
		}
		if previous, exists := registry.byPeer[policy.PeerID]; exists {
			return nil, fmt.Errorf("peer %s is already mapped to node %s", policy.PeerID, previous)
		}
		if len(policy.Routes) == 0 {
			return nil, fmt.Errorf("node %q requires at least one allowed route", nodeID)
		}
		allowed := make([]string, 0, len(policy.Routes))
		seen := map[string]struct{}{}
		for _, route := range policy.Routes {
			if !routePattern.MatchString(route) {
				return nil, fmt.Errorf("invalid route %q for node %q", route, nodeID)
			}
			if _, duplicate := seen[route]; duplicate {
				continue
			}
			seen[route] = struct{}{}
			allowed = append(allowed, route)
		}
		policy.Routes = allowed
		registry.policies[nodeID] = policy
		registry.byPeer[policy.PeerID] = nodeID
	}
	return registry, nil
}

// HandleRegister validates one heartbeat and updates the projection. Stale sequence numbers
// are rejected while the previous state is fresh; an expired registration accepts a new
// sequence (node restart).
func (registry *Registry) HandleRegister(peerID string, request Registration) RegistrationAck {
	return registry.handleRegister(peerID, request, false)
}

// HandleRegisterNewStream validates and accepts the first registration on a new
// authenticated control stream. It permits a lower sequence because a new stream
// may represent a node restart, but state is replaced only after all policy,
// route and field validation succeeds.
func (registry *Registry) HandleRegisterNewStream(peerID string, request Registration) RegistrationAck {
	return registry.handleRegister(peerID, request, true)
}

func (registry *Registry) handleRegister(peerID string, request Registration, allowSequenceReset bool) RegistrationAck {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	now := registry.now().UTC()
	ack := RegistrationAck{ProtocolVersion: ProtocolVersion}
	if request.ProtocolVersion != ProtocolVersion {
		ack.Reason = "protocol_version"
		return ack
	}
	policy, exists := registry.policies[request.NodeID]
	if !exists {
		ack.Reason = "unknown_node"
		return ack
	}
	if policy.PeerID != peerID {
		ack.Reason = "node_peer_mismatch"
		return ack
	}
	if policy.Unit != "" && request.Unit != "" && policy.Unit != request.Unit {
		ack.Reason = "unit_mismatch"
		return ack
	}
	allowed := make(map[string]struct{}, len(policy.Routes))
	for _, route := range policy.Routes {
		allowed[route] = struct{}{}
	}
	accepted := make([]string, 0, len(request.RouteIDs))
	seen := map[string]struct{}{}
	for _, route := range request.RouteIDs {
		if _, ok := allowed[route]; !ok {
			continue
		}
		if _, duplicate := seen[route]; duplicate {
			continue
		}
		seen[route] = struct{}{}
		accepted = append(accepted, route)
	}
	sort.Strings(accepted)
	if len(accepted) == 0 {
		ack.Reason = "no_allowed_routes"
		return ack
	}
	if !allowSequenceReset {
		if previous, ok := registry.states[request.NodeID]; ok && registry.freshLocked(previous, now) && request.Sequence <= previous.Sequence {
			ack.Reason = "stale_sequence"
			return ack
		}
	}
	state := NodeState{
		NodeID: request.NodeID, Unit: request.Unit, PeerID: peerID, RouteIDs: accepted,
		Ready: request.Ready, Sequence: request.Sequence, ObservedAtMillis: request.ObservedAtMillis,
		ReceivedAtMS: now.UnixMilli(), ListenAddresses: append([]string(nil), request.ListenAddresses...),
		RelayAddress: request.RelayAddress,
	}
	registry.states[request.NodeID] = state
	ack.OK = true
	ack.AcceptedRouteIDs = accepted
	return ack
}

// ResetNode forgets the current registration (used by an ingress when a new authenticated
// control stream starts; the node may restart its sequence on a new stream).
func (registry *Registry) ResetNode(nodeID string) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	delete(registry.states, nodeID)
}

func (registry *Registry) freshLocked(state NodeState, now time.Time) bool {
	return now.Sub(time.UnixMilli(state.ReceivedAtMS)) <= registry.ttl
}

// ReadyNodes returns fresh, ready nodes accepting the route, ordered by node ID. Callers must
// still intersect this health projection with the authoritative placement owner.
func (registry *Registry) ReadyNodes(routeID string) []NodeState {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	now := registry.now().UTC()
	result := make([]NodeState, 0)
	for _, state := range registry.states {
		if !state.Ready || !registry.freshLocked(state, now) {
			continue
		}
		for _, route := range state.RouteIDs {
			if route == routeID {
				result = append(result, cloneState(state))
				break
			}
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].NodeID < result[j].NodeID })
	return result
}

// ReadyNode returns the first ready node for a route, if any.
func (registry *Registry) ReadyNode(routeID string) (NodeState, bool) {
	nodes := registry.ReadyNodes(routeID)
	if len(nodes) == 0 {
		return NodeState{}, false
	}
	return nodes[0], true
}

// Node returns the fresh state for a node (including a not-ready state), if any.
func (registry *Registry) Node(nodeID string) (NodeState, bool) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	state, ok := registry.states[nodeID]
	if !ok || !registry.freshLocked(state, registry.now().UTC()) {
		return NodeState{}, false
	}
	return cloneState(state), true
}

func cloneState(state NodeState) NodeState {
	state.RouteIDs = append([]string(nil), state.RouteIDs...)
	state.ListenAddresses = append([]string(nil), state.ListenAddresses...)
	return state
}

// WriteRegistration writes one newline-delimited registration line.
func WriteRegistration(writer io.Writer, registration Registration) error {
	return WriteJSONLine(writer, registration, MaxControlLineBytes)
}

// ReadRegistration reads one newline-delimited registration line with a size bound.
func ReadRegistration(reader *bufio.Reader) (Registration, error) {
	var registration Registration
	if err := ReadJSONLine(reader, &registration, MaxControlLineBytes); err != nil {
		return Registration{}, err
	}
	return registration, nil
}

// WriteRegistrationAck writes one newline-delimited ACK line.
func WriteRegistrationAck(writer io.Writer, ack RegistrationAck) error {
	return WriteJSONLine(writer, ack, MaxControlLineBytes)
}

// ReadRegistrationAck reads one newline-delimited ACK line with a size bound.
func ReadRegistrationAck(reader *bufio.Reader) (RegistrationAck, error) {
	var ack RegistrationAck
	if err := ReadJSONLine(reader, &ack, MaxControlLineBytes); err != nil {
		return RegistrationAck{}, err
	}
	return ack, nil
}

// WriteDataHeader writes the binding header as one newline-delimited JSON line.
func WriteDataHeader(writer io.Writer, header DataHeader) error {
	return WriteJSONLine(writer, header, MaxDataHeaderBytes)
}

// ReadDataHeader reads the binding header line with the protocol size bound. The supplied
// buffered reader must be reused for subsequent payload bytes so no prefetched data is lost.
func ReadDataHeader(reader *bufio.Reader) (DataHeader, error) {
	var header DataHeader
	if err := ReadJSONLine(reader, &header, MaxDataHeaderBytes); err != nil {
		return DataHeader{}, err
	}
	return header, nil
}

// ServeControl installs the control heartbeat handler and blocks until ctx ends. The handler
// accepts newline-delimited JSON registration lines on one control stream and writes one ACK
// line per registration; a new authenticated stream resets the node sequence for that node.
func ServeControl(ctx context.Context, node transport.Transport, registry *Registry) error {
	if node == nil || registry == nil {
		return errors.New("game tunnel control requires transport and registry")
	}
	node.SetStreamHandler(ControlProtocol, func(stream transport.Stream) {
		peerStream, ok := stream.(transport.PeerStream)
		if !ok {
			_ = stream.Reset()
			return
		}
		reader := bufio.NewReaderSize(stream, MaxControlLineBytes)
		first := true
		defer stream.Close()
		for {
			_ = peerStream.SetReadDeadline(time.Now().Add(15 * time.Second))
			request, err := ReadRegistration(reader)
			if err != nil {
				if !errors.Is(err, io.EOF) {
					_ = stream.Reset()
				}
				return
			}
			var ack RegistrationAck
			if first {
				// Sequence reset is allowed only if full validation succeeds.
				ack = registry.HandleRegisterNewStream(peerStream.RemotePeerID(), request)
				if ack.OK {
					first = false
				}
			} else {
				ack = registry.HandleRegister(peerStream.RemotePeerID(), request)
			}
			if err := WriteRegistrationAck(stream, ack); err != nil {
				_ = stream.Reset()
				return
			}
		}
	})
	<-ctx.Done()
	return nil
}

// ControlConfig configures the node outbound registration loop. Ready is evaluated for every
// heartbeat; a false or stale readiness source must never report ready.
type ControlConfig struct {
	NodeID       string
	Unit         string
	RouteIDs     []string
	Ready        func() bool
	Heartbeat    time.Duration
	Backoff      time.Duration
	Addresses    func() []string
	RelayAddress string
	Now          func() time.Time
	Logf         func(format string, args ...any)
}

// RegisterLoop keeps one control stream open to the ingress peer, sends newline-delimited
// registration heartbeats with a monotonically increasing sequence, and reconnects after
// failures until ctx ends. A new control stream may reset the server-side sequence.
func RegisterLoop(ctx context.Context, node transport.Transport, ingressAddress string, config ControlConfig) error {
	if node == nil || ingressAddress == "" {
		return errors.New("game tunnel registration requires transport and ingress address")
	}
	if !nodeIDPattern.MatchString(config.NodeID) {
		return errors.New("invalid game tunnel node_id")
	}
	if len(config.RouteIDs) == 0 {
		return errors.New("game tunnel registration requires at least one route")
	}
	if config.Heartbeat <= 0 {
		config.Heartbeat = 5 * time.Second
	}
	if config.Backoff <= 0 {
		config.Backoff = time.Second
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.Ready == nil {
		config.Ready = func() bool { return false }
	}
	if config.Addresses == nil {
		config.Addresses = node.ListenAddresses
	}
	logf := config.Logf
	if logf == nil {
		logf = log.Printf
	}
	var sequence uint64
	for {
		if ctx.Err() != nil {
			return nil
		}
		stream, err := node.OpenStream(ctx, ingressAddress, ControlProtocol)
		if err != nil {
			logf("LOOM_GAME_TUNNEL_CONTROL_ERROR node=%s error=%v", config.NodeID, err)
			if !sleepContext(ctx, config.Backoff) {
				return nil
			}
			continue
		}
		peerStream, hasPeer := stream.(transport.PeerStream)
		reader := bufio.NewReaderSize(stream, MaxControlLineBytes)
		for {
			if ctx.Err() != nil {
				_ = stream.Close()
				return nil
			}
			sequence++
			request := Registration{
				ProtocolVersion: ProtocolVersion, NodeID: config.NodeID, Unit: config.Unit,
				RouteIDs: append([]string(nil), config.RouteIDs...), Ready: config.Ready(),
				Sequence: sequence, ObservedAtMillis: config.Now().UTC().UnixMilli(),
				ListenAddresses: append([]string(nil), config.Addresses()...), RelayAddress: config.RelayAddress,
			}
			if hasPeer {
				_ = peerStream.SetDeadline(time.Now().Add(15 * time.Second))
			}
			if err := WriteRegistration(stream, request); err != nil {
				logf("LOOM_GAME_TUNNEL_CONTROL_ERROR node=%s error=%v", config.NodeID, err)
				break
			}
			ack, err := ReadRegistrationAck(reader)
			if err != nil {
				logf("LOOM_GAME_TUNNEL_CONTROL_ERROR node=%s error=%v", config.NodeID, err)
				break
			}
			logf("LOOM_GAME_TUNNEL_CONTROL node=%s sequence=%d ready=%t ok=%t reason=%s routes=%v",
				config.NodeID, sequence, request.Ready, ack.OK, ack.Reason, ack.AcceptedRouteIDs)
			if !sleepContext(ctx, config.Heartbeat) {
				_ = stream.Close()
				return nil
			}
		}
		_ = stream.Close()
		if ctx.Err() != nil {
			return nil
		}
		if !sleepContext(ctx, config.Backoff) {
			return nil
		}
	}
}

// AuditEvent is an address-free/no-payload audit record for one tunnel stream.
type AuditEvent struct {
	Phase                string `json:"phase"`
	NodeID               string `json:"node_id"`
	RouteID              string `json:"route_id,omitempty"`
	ConnectionID         string `json:"connection_id,omitempty"`
	PeerID               string `json:"peer_id,omitempty"`
	BytesClientToBackend int64  `json:"bytes_client_to_backend,omitempty"`
	BytesBackendToClient int64  `json:"bytes_backend_to_client,omitempty"`
	DurationMS           int64  `json:"duration_ms,omitempty"`
	Error                string `json:"error,omitempty"`
}

// NodeConfig configures the node-side data-stream handler.
type NodeConfig struct {
	NodeID              string
	Unit                string
	Routes              map[string]string
	AllowedIngressPeers map[string]struct{}
	MaxConcurrent       int
	HeaderTimeout       time.Duration
	DialTimeout         time.Duration
	Audit               func(AuditEvent)
}

// Node accepts data streams from allowlisted ingress peers and proxies them only to configured
// loopback game backends.
type Node struct {
	config NodeConfig
	sem    chan struct{}
}

// NewNode validates configuration and creates a node tunnel handler.
func NewNode(config NodeConfig) (*Node, error) {
	if !nodeIDPattern.MatchString(config.NodeID) {
		return nil, errors.New("invalid game tunnel node_id")
	}
	if !nodeIDPattern.MatchString(config.Unit) {
		return nil, errors.New("invalid game tunnel unit")
	}
	if len(config.AllowedIngressPeers) == 0 {
		return nil, errors.New("at least one ingress peer must be allowlisted")
	}
	for peerID := range config.AllowedIngressPeers {
		if _, err := peer.Decode(peerID); err != nil {
			return nil, fmt.Errorf("invalid ingress peer ID %q: %w", peerID, err)
		}
	}
	if len(config.Routes) == 0 {
		return nil, errors.New("at least one route backend is required")
	}
	for route, backend := range config.Routes {
		if !routePattern.MatchString(route) {
			return nil, fmt.Errorf("invalid route ID %q", route)
		}
		if err := validateLoopbackBackend(backend); err != nil {
			return nil, fmt.Errorf("route %q backend: %w", route, err)
		}
	}
	if config.MaxConcurrent <= 0 {
		config.MaxConcurrent = 64
	}
	if config.HeaderTimeout <= 0 {
		config.HeaderTimeout = 5 * time.Second
	}
	if config.DialTimeout <= 0 {
		config.DialTimeout = 5 * time.Second
	}
	if config.Audit == nil {
		config.Audit = func(event AuditEvent) {
			log.Printf("LOOM_GAME_TUNNEL phase=%s node=%s route=%s connection=%s peer=%s up=%d down=%d duration_ms=%d error=%s",
				event.Phase, event.NodeID, event.RouteID, event.ConnectionID, event.PeerID,
				event.BytesClientToBackend, event.BytesBackendToClient, event.DurationMS, event.Error)
		}
	}
	return &Node{config: config, sem: make(chan struct{}, config.MaxConcurrent)}, nil
}

func validateLoopbackBackend(backend string) error {
	host, port, err := net.SplitHostPort(backend)
	if err != nil {
		return fmt.Errorf("invalid host:port: %w", err)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("backend %q must be a literal loopback address", backend)
	}
	if port == "" || port == "0" {
		return errors.New("backend port is required")
	}
	return nil
}

// Register installs the data-stream handler on the node transport.
func (tunnel *Node) Register(node transport.Transport) error {
	if node == nil {
		return errors.New("game tunnel node transport is required")
	}
	node.SetStreamHandler(DataProtocol, tunnel.handle)
	return nil
}

func (tunnel *Node) audit(event AuditEvent) {
	if tunnel.config.Audit != nil {
		tunnel.config.Audit(event)
	}
}

func (tunnel *Node) handle(stream transport.Stream) {
	start := time.Now()
	peerStream, ok := stream.(transport.PeerStream)
	if !ok {
		_ = stream.Reset()
		return
	}
	peerID := peerStream.RemotePeerID()
	if _, allowed := tunnel.config.AllowedIngressPeers[peerID]; !allowed {
		tunnel.audit(AuditEvent{Phase: "rejected_peer", NodeID: tunnel.config.NodeID, PeerID: peerID})
		_ = stream.Reset()
		return
	}
	select {
	case tunnel.sem <- struct{}{}:
		defer func() { <-tunnel.sem }()
	default:
		tunnel.audit(AuditEvent{Phase: "rejected_concurrency", NodeID: tunnel.config.NodeID, PeerID: peerID})
		_ = stream.Reset()
		return
	}
	_ = peerStream.SetDeadline(time.Now().Add(tunnel.config.HeaderTimeout))
	reader := bufio.NewReaderSize(stream, MaxDataHeaderBytes)
	header, err := ReadDataHeader(reader)
	if err != nil {
		tunnel.audit(AuditEvent{Phase: "rejected_header", NodeID: tunnel.config.NodeID, PeerID: peerID, Error: "header_read_failed"})
		_ = stream.Reset()
		return
	}
	if header.ProtocolVersion != ProtocolVersion || header.NodeID != tunnel.config.NodeID {
		tunnel.audit(AuditEvent{Phase: "rejected_header", NodeID: tunnel.config.NodeID, RouteID: header.RouteID, ConnectionID: header.ConnectionID, PeerID: peerID, Error: "header_binding"})
		_ = stream.Reset()
		return
	}
	if !connectionIDPattern.MatchString(header.ConnectionID) || !routePattern.MatchString(header.RouteID) {
		tunnel.audit(AuditEvent{Phase: "rejected_header", NodeID: tunnel.config.NodeID, RouteID: header.RouteID, ConnectionID: header.ConnectionID, PeerID: peerID, Error: "header_fields"})
		_ = stream.Reset()
		return
	}
	nowMillis := time.Now().UnixMilli()
	if header.ObservedAtMillis <= 0 || header.ObservedAtMillis > nowMillis+5000 || header.ObservedAtMillis < nowMillis-(5*60*1000) {
		tunnel.audit(AuditEvent{Phase: "rejected_header", NodeID: tunnel.config.NodeID, RouteID: header.RouteID, ConnectionID: header.ConnectionID, PeerID: peerID, Error: "header_observed_at"})
		_ = stream.Reset()
		return
	}
	backendAddr, allowed := tunnel.config.Routes[header.RouteID]
	if !allowed {
		tunnel.audit(AuditEvent{Phase: "rejected_route", NodeID: tunnel.config.NodeID, RouteID: header.RouteID, ConnectionID: header.ConnectionID, PeerID: peerID})
		_ = stream.Reset()
		return
	}
	backend, err := net.DialTimeout("tcp", backendAddr, tunnel.config.DialTimeout)
	if err != nil {
		tunnel.audit(AuditEvent{Phase: "dial_failed", NodeID: tunnel.config.NodeID, RouteID: header.RouteID, ConnectionID: header.ConnectionID, PeerID: peerID, Error: err.Error()})
		_ = stream.Reset()
		return
	}
	defer backend.Close()
	_ = peerStream.SetDeadline(time.Time{})
	tunnel.audit(AuditEvent{Phase: "open", NodeID: tunnel.config.NodeID, RouteID: header.RouteID, ConnectionID: header.ConnectionID, PeerID: peerID})
	upstream, downstream, proxyErr := proxyStream(stream, reader, backend)
	errorText := ""
	if proxyErr != nil {
		errorText = proxyErr.Error()
	}
	tunnel.audit(AuditEvent{Phase: "close", NodeID: tunnel.config.NodeID, RouteID: header.RouteID, ConnectionID: header.ConnectionID, PeerID: peerID, BytesClientToBackend: upstream, BytesBackendToClient: downstream, DurationMS: time.Since(start).Milliseconds(), Error: errorText})
}

func proxyStream(stream transport.Stream, clientReader io.Reader, backend net.Conn) (int64, int64, error) {
	type result struct {
		direction int
		bytes     int64
		err       error
	}
	results := make(chan result, 2)
	var abortOnce sync.Once
	abort := func() {
		abortOnce.Do(func() {
			_ = backend.Close()
			_ = stream.Reset()
		})
	}
	go func() {
		n, err := io.Copy(backend, clientReader)
		if tcp, ok := backend.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		results <- result{direction: 1, bytes: n, err: err}
	}()
	go func() {
		n, err := io.Copy(stream, backend)
		if closer, ok := stream.(interface{ CloseWrite() error }); ok {
			_ = closer.CloseWrite()
		}
		results <- result{direction: 2, bytes: n, err: err}
	}()
	var upstream, downstream int64
	var firstErr error
	for index := 0; index < 2; index++ {
		outcome := <-results
		if outcome.direction == 1 {
			upstream = outcome.bytes
		} else {
			downstream = outcome.bytes
		}
		if outcome.err != nil {
			if firstErr == nil && !isClosedProxyError(outcome.err) {
				firstErr = outcome.err
			}
			// Any copy error (player/ingress reset, backend reset, stream error)
			// aborts both directions so backend and the node concurrency slot are
			// released. Clean EOF/CloseWrite above keeps normal half-close intact.
			abort()
		}
	}
	_ = stream.Close()
	return upstream, downstream, firstErr
}

func isClosedProxyError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	text := err.Error()
	return strings.Contains(text, "use of closed network connection") || strings.Contains(text, "stream reset") || strings.Contains(text, "closed pipe")
}

// OpenDataStream opens an authenticated data stream to a node and writes the binding header.
// The ingress chooses the node address (prefer its registered relay address for NAT nodes).
func OpenDataStream(ctx context.Context, ingressNode transport.Transport, nodeAddress string, header DataHeader) (transport.Stream, error) {
	if ingressNode == nil || nodeAddress == "" {
		return nil, errors.New("game tunnel data stream requires ingress transport and node address")
	}
	if header.ProtocolVersion != ProtocolVersion || !routePattern.MatchString(header.RouteID) || !nodeIDPattern.MatchString(header.NodeID) || !connectionIDPattern.MatchString(header.ConnectionID) {
		return nil, errors.New("invalid game tunnel data header")
	}
	stream, err := ingressNode.OpenStream(ctx, nodeAddress, DataProtocol)
	if err != nil {
		return nil, err
	}
	if err := WriteDataHeader(stream, header); err != nil {
		_ = stream.Close()
		return nil, err
	}
	return stream, nil
}

// ReadinessFile is the temporary node readiness input. Production should replace it with the
// SP readiness emitter or the t21 agent; it is read locally by the node tunnel process.
type ReadinessFile struct {
	Ready            bool   `json:"ready"`
	NodeID           string `json:"node_id,omitempty"`
	Unit             string `json:"unit,omitempty"`
	ObservedAtMillis int64  `json:"observed_at_ms,omitempty"`
}

// ReadReadinessFile reads a readiness file fail-closed: missing, malformed, mismatched,
// unobserved or stale files all return not ready.
func ReadReadinessFile(path, nodeID, unit string, maxAge time.Duration, now time.Time) (bool, int64) {
	if path == "" || nodeID == "" || unit == "" || maxAge <= 0 {
		return false, 0
	}
	raw, err := readFileLimited(path, 16<<10)
	if err != nil {
		return false, 0
	}
	var file ReadinessFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return false, 0
	}
	if !file.Ready || file.ObservedAtMillis <= 0 || file.ObservedAtMillis > now.Add(5*time.Second).UnixMilli() {
		return false, 0
	}
	if now.Sub(time.UnixMilli(file.ObservedAtMillis)) > maxAge {
		return false, 0
	}
	if file.NodeID != nodeID {
		return false, 0
	}
	if file.Unit != unit {
		return false, 0
	}
	return true, file.ObservedAtMillis
}

func readFileLimited(path string, limit int64) ([]byte, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Size() > limit {
		return nil, errors.New("file exceeds limit")
	}
	return os.ReadFile(path)
}

func sleepContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
