package gametunnel

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	ma "github.com/multiformats/go-multiaddr"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/transport"
)

var (
	ErrB4GateUnavailable = errors.New("B4_NODE_GATE_UNAVAILABLE")
	ErrB4GateRejected    = errors.New("B4_NODE_GATE_REJECTED")
	ErrB4Replay          = errors.New("B4_GRANT_REPLAY")
	ErrB4PeerDenied      = errors.New("B4_PEER_DENIED")
	ErrB4BackendDenied   = errors.New("B4_BACKEND_DENIED")
	ErrB4NodeGatePayload = errors.New("B4_NODE_GATE_PAYLOAD")
)

// B4GateClient is a strict mTLS TLS1.3 + ALPN h2 client for B1 /v1/entry/node-gate.
type B4GateClient struct {
	endpoint string
	client   *http.Client
}

// NewB4GateClient loads CA/client cert and builds an HTTP/2-only mTLS client.
// The control URL must be a literal loopback HTTPS endpoint (never 25565).
func NewB4GateClient(controlURL, caFile, certFile, keyFile string, timeout time.Duration) (*B4GateClient, error) {
	u, err := url.Parse(strings.TrimSpace(controlURL))
	if err != nil || u.Scheme != "https" || u.Host == "" || u.RawQuery != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("B4 control URL must be https://loopback:port without path/query")
	}
	host, port, err := net.SplitHostPort(u.Host)
	if err != nil {
		return nil, errors.New("B4 control URL requires explicit loopback host:port")
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() || port == "" || port == "25565" {
		return nil, errors.New("B4 control URL must bind a literal loopback address and not 25565")
	}
	caBytes, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read B4 CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caBytes) {
		return nil, errors.New("B4 CA has no certificate PEM")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("load B4 node client cert/key: %w", err)
	}
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: pool, Certificates: []tls.Certificate{cert},
		NextProtos: []string{"h2"},
	}
	tr := &http.Transport{TLSClientConfig: cfg, ForceAttemptHTTP2: true, Proxy: nil}
	return &B4GateClient{endpoint: strings.TrimRight(controlURL, "/") + "/v1/entry/node-gate", client: &http.Client{Transport: tr, Timeout: timeout}}, nil
}

func (client *B4GateClient) NodeGate(ctx context.Context, req bentry.NodeGateRequest) (bentry.NodeGateResponse, error) {
	if client == nil || client.client == nil {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: nil client", ErrB4GateUnavailable)
	}
	body, err := json.Marshal(req)
	if err != nil {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: request: %v", ErrB4GateRejected, err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, client.endpoint, bytes.NewReader(body))
	if err != nil {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: %v", ErrB4GateUnavailable, err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	resp, err := client.client.Do(httpReq)
	if err != nil {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: %v", ErrB4GateUnavailable, err)
	}
	defer resp.Body.Close()
	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, 64*1024+1))
	if readErr != nil || len(raw) > 64*1024 {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: body", ErrB4GateUnavailable)
	}
	if resp.ProtoMajor != 2 {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: HTTP/2 required (got %s)", ErrB4GateUnavailable, resp.Proto)
	}
	if resp.StatusCode != http.StatusOK {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: HTTP %d", ErrB4GateRejected, resp.StatusCode)
	}
	var out bentry.NodeGateResponse
	if err := bentry.DecodeStrictJSON(raw, &out); err != nil {
		return bentry.NodeGateResponse{}, fmt.Errorf("%w: response json: %v", ErrB4GateRejected, err)
	}
	return out, nil
}

// B4NodeConfig configures the B4 node data plane. The backend is the local
// approved loopback SP backend; NodeGate.BackendServer is the bridge entry and
// is never dialed by the node.
type B4NodeConfig struct {
	NodeID             string
	UnitID             string
	EntryWorld         string
	PRAWorld           string
	Backend            string
	BridgeID           string
	AllowedBridgePeers map[string]struct{}
	MaxConcurrent      int
	HeaderTimeout      time.Duration
	SafetyMargin       time.Duration
	DialTimeout        time.Duration
	GateTimeout        time.Duration
	Now                func() time.Time
	Audit              func(B4AuditEvent)
	Verifier           *bentry.Verifier
	Gate               *B4GateClient
	ReplayStore        *B4ReplayStore
}

// B4AuditEvent contains identifiers only; signed payloads and raw headers are never logged.
type B4AuditEvent struct {
	Phase                string `json:"phase"`
	NodeID               string `json:"node_id,omitempty"`
	BridgeID             string `json:"bridge_id,omitempty"`
	ConnectionID         string `json:"connection_id,omitempty"`
	GrantID              string `json:"grant_id,omitempty"`
	GateID               string `json:"gate_id,omitempty"`
	UnitID               string `json:"unit_id,omitempty"`
	OwnerNode            string `json:"owner_node,omitempty"`
	Backend              string `json:"backend,omitempty"`
	PeerID               string `json:"peer_id,omitempty"`
	RouteVersion         uint64 `json:"route_version,omitempty"`
	OwnershipEpoch       uint64 `json:"ownership_epoch,omitempty"`
	AuthorityVersion     uint64 `json:"authority_version,omitempty"`
	ControlEpoch         string `json:"control_epoch,omitempty"`
	GateRevision         uint64 `json:"gate_revision,omitempty"`
	BytesClientToBackend int64  `json:"bytes_client_to_backend,omitempty"`
	BytesBackendToClient int64  `json:"bytes_backend_to_client,omitempty"`
	Reason               string `json:"reason,omitempty"`
	Error                string `json:"error,omitempty"`
	DurationMS           int64  `json:"duration_ms,omitempty"`
}

// B4ReplayStore consumes one grant/connection id exactly once. If a path is
// set, entries are persisted atomically with 0600 and a persistence failure
// fails closed.
type B4ReplayStore struct {
	mu      sync.Mutex
	path    string
	entries map[string]int64
}

func NewB4ReplayStore(path string) (*B4ReplayStore, error) {
	s := &B4ReplayStore{path: path, entries: map[string]int64{}}
	if path == "" {
		return s, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read B4 replay store: %w", err)
	}
	if info, statErr := os.Stat(path); statErr == nil && info.Mode().Perm()&0o077 != 0 {
		return nil, errors.New("B4 replay store must be mode 0600")
	}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &s.entries); err != nil {
			return nil, fmt.Errorf("decode B4 replay store: %w", err)
		}
	}
	return s, nil
}

// Seen reports whether any supplied key is already consumed and unexpired.
func (s *B4ReplayStore) Seen(keys []string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		if expires, ok := s.entries[key]; ok && expires > now.UnixMilli() {
			return true
		}
	}
	return false
}

// Consume atomically records all keys; if any key is already live it rejects as replay.
func (s *B4ReplayStore) Consume(keys []string, expiresAtMS int64, now time.Time) error {
	if s == nil {
		return errors.New("nil B4 replay store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, key := range keys {
		if expires, ok := s.entries[key]; ok && expires > now.UnixMilli() {
			return ErrB4Replay
		}
	}
	for key, expires := range s.entries {
		if expires <= now.UnixMilli() {
			delete(s.entries, key)
		}
	}
	for _, key := range keys {
		s.entries[key] = expiresAtMS
	}
	if s.path != "" {
		raw, err := json.Marshal(s.entries)
		if err != nil {
			return err
		}
		tmp := s.path + ".tmp"
		f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return err
		}
		if _, err := f.Write(raw); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(tmp)
			return err
		}
		if err := f.Close(); err != nil {
			_ = os.Remove(tmp)
			return err
		}
		if err := os.Rename(tmp, s.path); err != nil {
			_ = os.Remove(tmp)
			return err
		}
	}
	return nil
}

// B4Node validates M4 v2 headers/grants/NodeGate and proxies only to the configured
// loopback SP backend. Legacy v1 headers are never accepted on this handler.
type B4Node struct {
	config B4NodeConfig
	sem    chan struct{}
}

func NewB4Node(config B4NodeConfig) (*B4Node, error) {
	if !nodeIDPattern.MatchString(config.NodeID) {
		return nil, errors.New("invalid B4 node_id")
	}
	if !nodeIDPattern.MatchString(config.UnitID) {
		return nil, errors.New("invalid B4 unit_id")
	}
	if !bentry.ValidWorldName(config.EntryWorld) || !bentry.ValidWorldName(config.PRAWorld) {
		return nil, errors.New("invalid B4 world")
	}
	if err := validateB4Backend(config.Backend); err != nil {
		return nil, fmt.Errorf("B4 backend: %w", err)
	}
	if config.BridgeID != "" && !bentry.ValidControlID(config.BridgeID) {
		return nil, errors.New("invalid B4 bridge id")
	}
	if len(config.AllowedBridgePeers) == 0 {
		return nil, errors.New("B4 requires at least one trusted bridge peer")
	}
	for peerID := range config.AllowedBridgePeers {
		if peerID == "" {
			return nil, errors.New("empty B4 bridge peer")
		}
	}
	if config.Verifier == nil || config.Gate == nil {
		return nil, errors.New("B4 requires verifier and gate client")
	}
	if config.MaxConcurrent <= 0 {
		config.MaxConcurrent = 32
	}
	if config.HeaderTimeout <= 0 {
		config.HeaderTimeout = 5 * time.Second
	}
	if config.SafetyMargin <= 0 {
		config.SafetyMargin = 250 * time.Millisecond
	}
	if config.DialTimeout <= 0 {
		config.DialTimeout = 5 * time.Second
	}
	if config.GateTimeout <= 0 {
		config.GateTimeout = 3 * time.Second
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.ReplayStore == nil {
		config.ReplayStore, _ = NewB4ReplayStore("")
	}
	if config.Audit == nil {
		config.Audit = func(event B4AuditEvent) { _ = event }
	}
	return &B4Node{config: config, sem: make(chan struct{}, config.MaxConcurrent)}, nil
}

func (node *B4Node) audit(event B4AuditEvent) {
	if node.config.Audit != nil {
		node.config.Audit(event)
	}
}

// Register installs the B-only M4 v2 stream handler; it never registers v1.
func (node *B4Node) Register(transportNode transport.Transport) error {
	if transportNode == nil {
		return errors.New("B4 node transport is required")
	}
	transportNode.SetStreamHandler(BDataProtocol, node.handle)
	return nil
}

func (node *B4Node) reject(stream transport.Stream, event B4AuditEvent, err error, start time.Time) {
	event.DurationMS = time.Since(start).Milliseconds()
	if event.Error == "" {
		event.Error = err.Error()
	}
	node.audit(event)
	_ = stream.Reset()
}

func (node *B4Node) handle(stream transport.Stream) {
	start := time.Now()
	peerStream, ok := stream.(transport.PeerStream)
	if !ok {
		_ = stream.Reset()
		return
	}
	peerID := peerStream.RemotePeerID()
	if _, allowed := node.config.AllowedBridgePeers[peerID]; !allowed {
		node.audit(B4AuditEvent{Phase: "rejected_peer", NodeID: node.config.NodeID, PeerID: peerID})
		_ = stream.Reset()
		return
	}
	select {
	case node.sem <- struct{}{}:
		defer func() { <-node.sem }()
	default:
		node.audit(B4AuditEvent{Phase: "rejected_concurrency", NodeID: node.config.NodeID, PeerID: peerID})
		_ = stream.Reset()
		return
	}
	_ = peerStream.SetDeadline(time.Now().Add(node.config.HeaderTimeout))
	reader := bufio.NewReaderSize(stream, MaxBDataHeaderBytes)
	header, err := ReadBDataHeader(reader)
	if err != nil {
		node.reject(stream, B4AuditEvent{Phase: "rejected_header", NodeID: node.config.NodeID, PeerID: peerID}, err, start)
		return
	}
	if header.NodeID != node.config.NodeID || header.UnitID != node.config.UnitID || header.EntryWorld != node.config.EntryWorld || header.PRAWorld != node.config.PRAWorld || (node.config.BridgeID != "" && header.BridgeID != node.config.BridgeID) {
		node.reject(stream, B4AuditEvent{Phase: "rejected_header", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, UnitID: header.UnitID, PeerID: peerID}, errors.New("header_node_unit_world_binding"), start)
		return
	}
	now := node.config.Now()
	if header.ObservedAtMs <= 0 || header.ObservedAtMs > now.Add(5*time.Second).UnixMilli() || header.ObservedAtMs < now.Add(-5*time.Minute).UnixMilli() {
		node.reject(stream, B4AuditEvent{Phase: "rejected_header", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, PeerID: peerID}, errors.New("header_observed_at"), start)
		return
	}
	grant, gate, err := node.authorize(context.Background(), header, now)
	if err != nil {
		node.reject(stream, B4AuditEvent{Phase: "rejected_node_gate", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, UnitID: header.UnitID, PeerID: peerID}, err, start)
		return
	}
	freshNow := node.config.Now()
	if err := validateB4Timing(grant, gate, freshNow, node.config.SafetyMargin); err != nil {
		node.reject(stream, B4AuditEvent{Phase: "rejected_expiry", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, GrantID: gate.GrantID, GateID: gate.GateID, UnitID: gate.UnitID, OwnerNode: gate.OwnerNode, RouteVersion: gate.RouteVersion, PeerID: peerID}, err, start)
		return
	}
	keys := []string{"grant:" + gate.GrantID, "connection:" + header.ConnectionID}
	if err := node.config.ReplayStore.Consume(keys, gate.ExpiresAtMs, freshNow); err != nil {
		node.reject(stream, B4AuditEvent{Phase: "rejected_replay", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, GrantID: gate.GrantID, PeerID: peerID}, err, start)
		return
	}
	backend, err := net.DialTimeout("tcp", node.config.Backend, node.config.DialTimeout)
	if err != nil {
		node.reject(stream, B4AuditEvent{Phase: "dial_failed", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, GrantID: gate.GrantID, GateID: gate.GateID, UnitID: gate.UnitID, OwnerNode: grant.OwnerNode, Backend: node.config.Backend, PeerID: peerID}, fmt.Errorf("%w: %v", ErrBBackendUnavailable, err), start)
		return
	}
	defer backend.Close()
	_ = peerStream.SetDeadline(time.Time{})
	node.audit(B4AuditEvent{Phase: "open", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, GrantID: gate.GrantID, GateID: gate.GateID, UnitID: gate.UnitID, OwnerNode: gate.OwnerNode, Backend: node.config.Backend, PeerID: peerID})
	upstream, downstream, proxyErr := proxyStream(stream, reader, backend)
	errorText := ""
	if proxyErr != nil {
		errorText = proxyErr.Error()
	}
	node.audit(B4AuditEvent{Phase: "close", NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID, GrantID: gate.GrantID, GateID: gate.GateID, UnitID: gate.UnitID, OwnerNode: gate.OwnerNode, Backend: node.config.Backend, PeerID: peerID, DurationMS: time.Since(start).Milliseconds(), Error: errorText})
	_ = upstream
	_ = downstream
}

// authorize verifies the grant signature/bindings, calls B1 NodeGate, verifies
// the signed NodeGate and returns the approved grant+gate. No backend dial occurs here.
func (node *B4Node) authorize(ctx context.Context, header BDataHeader, now time.Time) (bentry.GrantPayload, bentry.NodeGatePayload, error) {
	if err := ValidateBDataHeader(header); err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, err
	}
	if header.Mode != bentry.ModeUnitized {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, ErrBModeInvalid
	}
	grantRaw, err := node.config.Verifier.VerifyEnvelope(header.Grant, bentry.SchemaSelectionGrant, bentry.DomainSelection)
	if err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: grant signature: %v", ErrBGrantSignature, err)
	}
	var gp bentry.GrantPayload
	if err := bentry.DecodeStrictJSON(grantRaw, &gp); err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: grant payload: %v", ErrBGrantMalformed, err)
	}
	if gp.ExpiresAtMs <= now.UnixMilli() || gp.ExpiresAtMs <= gp.IssuedAtMs || gp.ExpiresAtMs > gp.GlobalAnchor.LeaseExpiresAtMs {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, ErrBGrantExpired
	}
	if gp.IssuedAtMs > now.Add(bentry.MaxClockSkew).UnixMilli() {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: grant issued in future", ErrBGrantMalformed)
	}
	if gp.ExpiresAtMs-gp.IssuedAtMs > bentry.MaxGrantTTL.Milliseconds() {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: grant ttl", ErrBGrantMalformed)
	}
	if gp.OwnerNode != node.config.NodeID || gp.UnitID != node.config.UnitID || gp.EntryWorld != node.config.EntryWorld || gp.PRAWorld != node.config.PRAWorld || gp.Mode != bentry.ModeUnitized || gp.OwnershipEpoch == 0 || gp.AuthorityVersion == 0 || gp.RouteVersion == 0 || gp.MappingRevision == 0 || gp.ControlEpoch == "" || gp.GrantID == "" || gp.Nonce == "" {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: grant bindings", ErrBGrantMismatch)
	}
	if gp.GlobalAnchor.OwnerNode == "" || gp.GlobalAnchor.OwnerEpoch == 0 || gp.GlobalAnchor.LeaseTerm == 0 || gp.GlobalAnchor.LeaseExpiresAtMs <= now.UnixMilli() {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: grant global anchor", ErrBGrantMismatch)
	}
	requestID, err := randomB4Hex(16)
	if err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: request id", ErrB4GateUnavailable)
	}
	ctx, cancel := context.WithTimeout(ctx, node.config.GateTimeout)
	defer cancel()
	resp, err := node.config.Gate.NodeGate(ctx, bentry.NodeGateRequest{
		RequestID: requestID, NodeID: node.config.NodeID, BridgeID: header.BridgeID, ConnectionID: header.ConnectionID,
		TunnelProtocol: bentry.TunnelProtocolB, Grant: header.Grant, ObservedAtMs: now.UnixMilli(),
	})
	if err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, err
	}
	if !resp.OK {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: %s", ErrB4GateRejected, resp.Reason)
	}
	if resp.NodeGate == nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: missing node_gate", ErrB4GateRejected)
	}
	gateRaw, err := node.config.Verifier.VerifyEnvelope(*resp.NodeGate, bentry.SchemaNodeGate, bentry.DomainNodeGate)
	if err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: node_gate signature: %v", ErrB4GateRejected, err)
	}
	var ng bentry.NodeGatePayload
	if err := bentry.DecodeStrictJSON(gateRaw, &ng); err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, fmt.Errorf("%w: node_gate json: %v", ErrB4NodeGatePayload, err)
	}
	freshNow := node.config.Now()
	if err := validateB4NodeGate(ng, header, gp, node.config, freshNow); err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, err
	}
	if err := validateB4Timing(gp, ng, freshNow, node.config.SafetyMargin); err != nil {
		return bentry.GrantPayload{}, bentry.NodeGatePayload{}, err
	}
	return gp, ng, nil
}

func validateB4NodeGate(ng bentry.NodeGatePayload, header BDataHeader, gp bentry.GrantPayload, cfg B4NodeConfig, now time.Time) error {
	nowMS := now.UnixMilli()
	if ng.NodeID != cfg.NodeID || ng.OwnerNode != cfg.NodeID || ng.UnitID != cfg.UnitID || ng.BridgeID != header.BridgeID || ng.ConnectionID != header.ConnectionID || ng.RouteVersion != header.RouteVersion || ng.EntryWorld != cfg.EntryWorld || ng.PRAWorld != cfg.PRAWorld || ng.Mode != bentry.ModeUnitized {
		return fmt.Errorf("%w: gate bindings", ErrB4NodeGatePayload)
	}
	if ng.GrantID != gp.GrantID || ng.GrantNonceHash != bentry.GrantNonceHash(gp.Nonce) || ng.PlayerUUID != gp.PlayerUUID || ng.ControlEpoch != gp.ControlEpoch || ng.OwnershipEpoch != gp.OwnershipEpoch || ng.AuthorityVersion != gp.AuthorityVersion || ng.SessionEpoch != gp.SessionEpoch || ng.MappingRevision != gp.MappingRevision {
		return fmt.Errorf("%w: gate grant binding", ErrB4NodeGatePayload)
	}
	if ng.Revision <= gp.Revision || ng.Revision == 0 || ng.GateID == "" {
		return fmt.Errorf("%w: gate revision/gate id", ErrB4NodeGatePayload)
	}
	if !ng.NodeReady || !ng.PRAReady || ng.SessionState != "ACTIVE" || ng.SessionOwnerNode != cfg.NodeID {
		return fmt.Errorf("%w: gate readiness/session", ErrB4NodeGatePayload)
	}
	if ng.ExpiresAtMs <= nowMS || ng.IssuedAtMs > nowMS+bentry.MaxClockSkew.Milliseconds() || ng.ExpiresAtMs-ng.IssuedAtMs > bentry.MaxGrantTTL.Milliseconds() {
		return fmt.Errorf("%w: gate ttl", ErrB4NodeGatePayload)
	}
	if ng.PRAObservedAtMs <= 0 || ng.PRAObservedAtMs > nowMS+bentry.MaxClockSkew.Milliseconds() || ng.PRALastSuccessMs <= 0 || ng.PRALastSuccessMs > nowMS+bentry.MaxClockSkew.Milliseconds() || nowMS-ng.PRALastSuccessMs > bentry.MaxLastSuccessAge.Milliseconds() {
		return fmt.Errorf("%w: gate PR A freshness", ErrB4NodeGatePayload)
	}
	if ng.BackendServer == "" || validateB4Backend(ng.BackendServer) != nil {
		return fmt.Errorf("%w: gate backend", ErrB4NodeGatePayload)
	}
	if ng.GlobalAnchor.OwnerNode == "" || ng.GlobalAnchor.OwnerEpoch == 0 || ng.GlobalAnchor.LeaseTerm == 0 || ng.GlobalAnchor.LeaseExpiresAtMs <= nowMS {
		return fmt.Errorf("%w: gate global anchor", ErrB4NodeGatePayload)
	}
	if ng.GlobalAnchor.OwnerNode != gp.GlobalAnchor.OwnerNode || ng.GlobalAnchor.OwnerEpoch != gp.GlobalAnchor.OwnerEpoch || ng.GlobalAnchor.LeaseTerm != gp.GlobalAnchor.LeaseTerm || ng.GlobalAnchor.LeaseExpiresAtMs < gp.GlobalAnchor.LeaseExpiresAtMs {
		return fmt.Errorf("%w: gate/grant anchor mismatch", ErrB4NodeGatePayload)
	}
	if ng.ExpiresAtMs > gp.ExpiresAtMs {
		return fmt.Errorf("%w: gate expiry beyond grant", ErrB4NodeGatePayload)
	}
	if gp.ExpiresAtMs > gp.GlobalAnchor.LeaseExpiresAtMs || gp.ExpiresAtMs <= gp.IssuedAtMs {
		return fmt.Errorf("%w: grant/anchor expiry", ErrB4NodeGatePayload)
	}
	return nil
}

func validateB4Timing(gp bentry.GrantPayload, ng bentry.NodeGatePayload, now time.Time, margin time.Duration) error {
	if margin < 0 {
		margin = 0
	}
	nowMS := now.Add(margin).UnixMilli()
	if gp.ExpiresAtMs <= nowMS || gp.ExpiresAtMs <= gp.IssuedAtMs || gp.ExpiresAtMs > gp.GlobalAnchor.LeaseExpiresAtMs {
		return fmt.Errorf("%w: grant expired or out of margin", ErrB4NodeGatePayload)
	}
	if ng.ExpiresAtMs <= nowMS || ng.ExpiresAtMs > gp.ExpiresAtMs {
		return fmt.Errorf("%w: gate expired or beyond grant", ErrB4NodeGatePayload)
	}
	if ng.GlobalAnchor.LeaseExpiresAtMs <= nowMS {
		return fmt.Errorf("%w: global anchor expired", ErrB4NodeGatePayload)
	}
	return nil
}

func validateB4Backend(value string) error {
	if err := bentry.ValidateLoopbackBackend(value); err != nil {
		return err
	}
	_, port, err := net.SplitHostPort(value)
	if err != nil {
		return err
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 || n == 25565 || strconv.Itoa(n) != port {
		return errors.New("backend must be a numeric loopback port and not 25565")
	}
	return nil
}

// ValidateB4ListenAddress requires a literal loopback IP and a numeric, non-25565 transport port.
func ValidateB4ListenAddress(raw string) error {
	address, err := ma.NewMultiaddr(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("invalid B4 listen multiaddr: %w", err)
	}
	parts := ma.Split(address)
	if len(parts) == 0 {
		return errors.New("empty B4 listen multiaddr")
	}
	loopback := false
	port := ""
	transportOK := false
	for _, part := range parts {
		switch part.Protocol().Name {
		case "ip4", "ip6":
			ip := net.ParseIP(part.Value())
			if ip == nil || !ip.IsLoopback() {
				return errors.New("B4 listen address must use a literal loopback IP")
			}
			loopback = true
		case "tcp", "udp":
			port = part.Value()
			transportOK = true
		case "quic-v1":
			transportOK = true
		default:
			return fmt.Errorf("B4 listen protocol %q is not allowed", part.Protocol().Name)
		}
	}
	if !loopback || !transportOK || port == "" {
		return errors.New("B4 listen address requires loopback IP and transport port")
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 || n == 25565 || strconv.Itoa(n) != port {
		return errors.New("B4 listen port must be numeric 1..65535 and not 25565")
	}
	return nil
}

func randomB4Hex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

// LoadB4Verifier loads a signed keyset and pinned root public key.
// Accepted root formats: raw base64/hex/public PEM, or JSON with root_public_key_b64/root_key_id.
// Accepted keyset formats: raw SignedKeyset, or bundle {signed_keyset|keyset, root_public_key_b64, root_key_id, min_revision}.
func LoadB4Verifier(keysetPath, rootPublicPath, rootKeyID string, minRevision uint64, now time.Time) (*bentry.Verifier, error) {
	rawKeyset, err := os.ReadFile(keysetPath)
	if err != nil {
		return nil, fmt.Errorf("read B4 keyset: %w", err)
	}
	var signed bentry.SignedKeyset
	var bundle struct {
		SignedKeyset     *bentry.SignedKeyset `json:"signed_keyset"`
		Keyset           *bentry.SignedKeyset `json:"keyset"`
		RootPublicKeyB64 string               `json:"root_public_key_b64"`
		RootPublicKeyHex string               `json:"root_public_key_hex"`
		RootKeyID        string               `json:"root_key_id"`
		MinRevision      uint64               `json:"min_revision"`
	}
	if err := json.Unmarshal(rawKeyset, &bundle); err != nil {
		return nil, fmt.Errorf("decode B4 keyset: %w", err)
	}
	if bundle.SignedKeyset != nil {
		signed = *bundle.SignedKeyset
	} else if bundle.Keyset != nil {
		signed = *bundle.Keyset
	} else if err := json.Unmarshal(rawKeyset, &signed); err != nil {
		return nil, fmt.Errorf("decode B4 signed keyset: %w", err)
	}
	if rootKeyID == "" {
		rootKeyID = bundle.RootKeyID
	}
	if bundle.MinRevision > minRevision {
		minRevision = bundle.MinRevision
	}
	if minRevision == 0 {
		minRevision = 1
	}
	var pubRaw []byte
	if rootPublicPath != "" {
		pubRaw, err = os.ReadFile(rootPublicPath)
		if err != nil {
			return nil, fmt.Errorf("read B4 root public key: %w", err)
		}
	} else if bundle.RootPublicKeyB64 != "" {
		pubRaw = []byte(bundle.RootPublicKeyB64)
	} else if bundle.RootPublicKeyHex != "" {
		pubRaw = []byte(bundle.RootPublicKeyHex)
	} else {
		return nil, errors.New("B4 root public key is required")
	}
	pub, err := parseB4PublicKey(pubRaw)
	if err != nil {
		return nil, err
	}
	if rootKeyID == "" {
		rootKeyID = bentry.KeyID(pub)
	}
	if rootKeyID != bentry.KeyID(pub) {
		return nil, errors.New("B4 root key id mismatch")
	}
	trust := bentry.TrustRoot{RootKeyID: rootKeyID, RootPublicKey: pub, MinRevision: minRevision}
	return bentry.NewVerifier(trust, signed, now.UnixMilli())
}

func parseB4PublicKey(raw []byte) (ed25519.PublicKey, error) {
	trim := strings.TrimSpace(string(raw))
	if strings.HasPrefix(trim, "{") {
		var obj struct {
			RootPublicKeyB64 string `json:"root_public_key_b64"`
			RootPublicKeyHex string `json:"root_public_key_hex"`
			PublicKeyB64     string `json:"public_key_b64"`
		}
		if err := json.Unmarshal([]byte(trim), &obj); err != nil {
			return nil, err
		}
		if obj.RootPublicKeyB64 != "" {
			trim = obj.RootPublicKeyB64
		} else if obj.RootPublicKeyHex != "" {
			trim = obj.RootPublicKeyHex
		} else {
			trim = obj.PublicKeyB64
		}
	}
	if strings.HasPrefix(trim, "-----BEGIN") {
		block, _ := pem.Decode([]byte(trim))
		if block == nil {
			return nil, errors.New("B4 root public PEM invalid")
		}
		parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
		if err != nil {
			return nil, err
		}
		pub, ok := parsed.(ed25519.PublicKey)
		if !ok {
			return nil, errors.New("B4 root public PEM is not Ed25519")
		}
		return pub, nil
	}
	if b, err := hex.DecodeString(trim); err == nil && len(b) == 32 {
		return ed25519.PublicKey(b), nil
	}
	if b, err := base64.StdEncoding.DecodeString(trim); err == nil && len(b) == 32 {
		return ed25519.PublicKey(b), nil
	}
	return nil, errors.New("B4 root public key must be 32-byte base64/hex or Ed25519 PEM")
}
