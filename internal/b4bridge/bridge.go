package b4bridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"golang.org/x/net/http2"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/gametunnel"
	"github.com/WeaveryMC/loom/internal/transport"
)

const (
	RegisterRequestSchema  = "loom.entry.b.bridge.register.request/v1"
	RegisterResponseSchema = "loom.entry.b.bridge.register.response/v1"
	maxRegisterBodyBytes   = 8 * 1024
)

type registerRequest struct {
	Schema       string          `json:"schema"`
	RequestID    string          `json:"request_id"`
	FrontID      string          `json:"front_id"`
	BridgeID     string          `json:"bridge_id"`
	NodeID       string          `json:"node_id"`
	PlayerUUID   string          `json:"player_uuid"`
	SessionEpoch uint64          `json:"session_epoch"`
	PeerIP       string          `json:"peer_ip"`
	Grant        bentry.Envelope `json:"grant"`
	ObservedAtMs int64           `json:"observed_at_ms"`
}

type registerResponse struct {
	Schema       string `json:"schema"`
	RequestID    string `json:"request_id"`
	OK           bool   `json:"ok"`
	Reason       string `json:"reason"`
	BridgeID     string `json:"bridge_id,omitempty"`
	NodeID       string `json:"node_id,omitempty"`
	ConnectionID string `json:"connection_id,omitempty"`
	GrantID      string `json:"grant_id,omitempty"`
	Endpoint     string `json:"endpoint,omitempty"`
	ExpiresAtMs  int64  `json:"expires_at_ms,omitempty"`
}

type ReadyInfo struct {
	Status        string            `json:"status"`
	APIURL        string            `json:"api_url"`
	BridgeID      string            `json:"bridge_id"`
	PeerID        string            `json:"peer_id"`
	Fronts        []string          `json:"fronts"`
	NodeIDs       []string          `json:"node_ids"`
	NodeAddresses map[string]string `json:"node_addresses"`
	EndpointTTLMS int64             `json:"endpoint_ttl_ms"`
	ReplayStore   string            `json:"replay_store"`
	TrustFile     string            `json:"trust_file"`
	AuditFile     string            `json:"audit_file,omitempty"`
}

type auditEvent struct {
	TS                int64  `json:"ts_ms"`
	Phase             string `json:"phase"`
	BridgeID          string `json:"bridge_id,omitempty"`
	FrontID           string `json:"front_id,omitempty"`
	NodeID            string `json:"node_id,omitempty"`
	ConnectionID      string `json:"connection_id,omitempty"`
	GrantID           string `json:"grant_id,omitempty"`
	UnitID            string `json:"unit_id,omitempty"`
	OwnerNode         string `json:"owner_node,omitempty"`
	Reason            string `json:"reason,omitempty"`
	Error             string `json:"error,omitempty"`
	BytesClientToNode int64  `json:"bytes_client_to_node,omitempty"`
	BytesNodeToClient int64  `json:"bytes_node_to_client,omitempty"`
	DurationMS        int64  `json:"duration_ms,omitempty"`
}

type auditWriter struct {
	mu  sync.Mutex
	f   *os.File
	err error
}

func openAudit(path string) (*auditWriter, error) {
	if path == "" {
		return &auditWriter{}, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			return nil, fmt.Errorf("b4bridge: audit_file must be regular 0600 non-symlink: %s", path)
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o600); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &auditWriter{f: f}, nil
}

func (w *auditWriter) write(event auditEvent) {
	if w == nil || w.f == nil {
		return
	}
	event.TS = time.Now().UTC().UnixMilli()
	raw, err := json.Marshal(event)
	if err != nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, err := w.f.Write(append(raw, '\n')); err != nil {
		w.err = errors.Join(w.err, err)
		fmt.Fprintf(os.Stderr, "LOOM_B1_BRIDGE_AUDIT_ERROR %q\n", err.Error())
	}
	fmt.Fprintf(os.Stderr, "LOOM_B1_BRIDGE %s\n", raw)
}

func (w *auditWriter) Close() error {
	if w == nil || w.f == nil {
		if w != nil {
			return w.err
		}
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	err := w.f.Close()
	w.f = nil
	return errors.Join(err, w.err)
}

type controlClient struct {
	endpoint string
	client   *http.Client
}

func newRevalidateClient(controlURL, caFile, certFile, keyFile string, timeout time.Duration) (*controlClient, error) {
	caRaw, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caRaw) {
		return nil, errors.New("b4bridge: CA has no certificate PEM")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("b4bridge: bridge client cert: %w", err)
	}
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: pool, Certificates: []tls.Certificate{cert}, NextProtos: []string{"h2"}}
	tr := &http.Transport{TLSClientConfig: cfg, ForceAttemptHTTP2: true, Proxy: nil}
	return &controlClient{endpoint: strings.TrimRight(controlURL, "/") + "/v1/entry/revalidate", client: &http.Client{Transport: tr, Timeout: timeout, CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (c *controlClient) Revalidate(ctx context.Context, req bentry.RevalidateRequest) (bentry.RevalidateResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return bentry.RevalidateResponse{}, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return bentry.RevalidateResponse{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	resp, err := c.client.Do(httpReq)
	if err != nil {
		return bentry.RevalidateResponse{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024+1))
	if err != nil || len(raw) > 64*1024 {
		return bentry.RevalidateResponse{}, errors.New("b4bridge: revalidate response body")
	}
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusOK {
		return bentry.RevalidateResponse{}, fmt.Errorf("b4bridge: revalidate HTTP %s %d", resp.Proto, resp.StatusCode)
	}
	var out bentry.RevalidateResponse
	if err := bentry.DecodeStrictJSON(raw, &out); err != nil {
		return bentry.RevalidateResponse{}, fmt.Errorf("b4bridge: revalidate decode: %w", err)
	}
	return out, nil
}

type Bridge struct {
	cfg        *Config
	verifier   *bentry.Verifier
	revalidate *controlClient
	gates      map[string]*gametunnel.B4GateClient
	nodeAddrs  map[string]string
	frontByFP  map[string]string
	replay     *gametunnel.B4ReplayStore
	transport  transport.Transport
	peerID     string
	server     *http.Server
	listener   net.Listener
	audit      *auditWriter
	pendingMu  sync.Mutex
	pending    map[string]net.Listener
	serveErr   chan error
	closeOnce  sync.Once
	closeErr   error
	ready      ReadyInfo
}

// LoadPeerID loads/creates the bridge libp2p identity and returns its peer ID.
func LoadPeerID(identityPath string) (string, error) {
	key, err := transport.LoadOrCreateIdentity(identityPath)
	if err != nil {
		return "", err
	}
	return transport.NodeIDFromIdentity(key)
}

func randomHex128() (string, error) {
	buf := make([]byte, 16)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func newServerTLSConfig(caFile, certFile, keyFile string) (*tls.Config, error) {
	caRaw, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caRaw) {
		return nil, errors.New("b4bridge: CA has no certificate PEM")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}, Certificates: []tls.Certificate{cert}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert}, nil
}

// Start loads control/keyset/certs, starts the bridge mTLS API, the bridge
// libp2p identity and the durable replay store. It returns only after the API
// listener is accepting.
func Start(cfg *Config) (*Bridge, error) {
	if cfg == nil {
		return nil, errors.New("b4bridge: nil config")
	}
	verifier, err := gametunnel.LoadB4Verifier(cfg.TrustFile, "", "", 1, time.Now())
	if err != nil {
		return nil, fmt.Errorf("b4bridge: verifier: %w", err)
	}
	revalidate, err := newRevalidateClient(cfg.ControlURL, cfg.CAFile, cfg.BridgeCertFile, cfg.BridgeKeyFile, time.Duration(cfg.RevalidateTimeoutMS)*time.Millisecond)
	if err != nil {
		return nil, err
	}
	gates := map[string]*gametunnel.B4GateClient{}
	nodeAddrs := map[string]string{}
	for _, node := range cfg.Nodes {
		gate, err := gametunnel.NewB4GateClient(cfg.ControlURL, cfg.CAFile, node.CertFile, node.KeyFile, time.Duration(cfg.NodeGateTimeoutMS)*time.Millisecond)
		if err != nil {
			return nil, fmt.Errorf("b4bridge: node %s gate client: %w", node.NodeID, err)
		}
		gates[node.NodeID] = gate
		addr := strings.TrimRight(node.ListenAddress, "/")
		if !strings.Contains(addr, "/p2p/") {
			addr += "/p2p/" + node.PeerID
		}
		nodeAddrs[node.NodeID] = addr
	}
	frontByFP := map[string]string{}
	frontIDs := make([]string, 0, len(cfg.Fronts))
	for _, front := range cfg.Fronts {
		fp, err := certFingerprintFile(front.CertFile)
		if err != nil {
			return nil, fmt.Errorf("b4bridge: front %s: %w", front.ID, err)
		}
		frontByFP[fp] = front.ID
		frontIDs = append(frontIDs, front.ID)
	}
	if err := os.MkdirAll(filepath.Dir(cfg.ReplayStore), 0o700); err != nil {
		return nil, err
	}
	replay, err := gametunnel.NewB4ReplayStore(cfg.ReplayStore)
	if err != nil {
		return nil, err
	}
	transportNode, err := transport.NewLibp2p(context.Background(), transport.Config{IdentityPath: cfg.IdentityFile, ListenAddresses: []string{"/ip4/127.0.0.1/tcp/0"}})
	if err != nil {
		return nil, fmt.Errorf("b4bridge: bridge libp2p: %w", err)
	}
	cleanupTransport := true
	defer func() {
		if cleanupTransport {
			_ = transportNode.Close()
		}
	}()
	tlsCfg, err := newServerTLSConfig(cfg.CAFile, cfg.ServerCert, cfg.ServerKey)
	if err != nil {
		return nil, err
	}
	rawListener, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("b4bridge: listen: %w", err)
	}
	tlsListener := tls.NewListener(rawListener, tlsCfg)
	audit, err := openAudit(cfg.AuditFile)
	if err != nil {
		_ = rawListener.Close()
		return nil, err
	}
	b := &Bridge{cfg: cfg, verifier: verifier, revalidate: revalidate, gates: gates, nodeAddrs: nodeAddrs, frontByFP: frontByFP, replay: replay, transport: transportNode, peerID: transportNode.NodeID(), listener: tlsListener, audit: audit, pending: map[string]net.Listener{}, serveErr: make(chan error, 1)}
	b.server = &http.Server{Handler: b, TLSConfig: tlsCfg}
	if err := http2.ConfigureServer(b.server, &http2.Server{MaxConcurrentStreams: 64}); err != nil {
		_ = audit.Close()
		_ = rawListener.Close()
		return nil, fmt.Errorf("b4bridge: http2: %w", err)
	}
	nodeIDs := make([]string, 0, len(cfg.Nodes))
	for _, node := range cfg.Nodes {
		nodeIDs = append(nodeIDs, node.NodeID)
	}
	b.ready = ReadyInfo{Status: "ready", APIURL: "https://" + rawListener.Addr().String(), BridgeID: cfg.BridgeID, PeerID: b.peerID, Fronts: frontIDs, NodeIDs: nodeIDs, NodeAddresses: nodeAddrs, EndpointTTLMS: cfg.EndpointTTLMS, ReplayStore: cfg.ReplayStore, TrustFile: cfg.TrustFile, AuditFile: cfg.AuditFile}
	if cfg.ReadyFile != "" {
		raw, _ := json.MarshalIndent(b.ready, "", "  ")
		if err := writeAtomic0600(cfg.ReadyFile, raw); err != nil {
			_ = audit.Close()
			_ = rawListener.Close()
			return nil, err
		}
	}
	go func() {
		err := b.server.Serve(tlsListener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			b.serveErr <- err
		}
	}()
	cleanupTransport = false
	return b, nil
}

func (b *Bridge) Ready() ReadyInfo         { return b.ready }
func (b *Bridge) ServeError() <-chan error { return b.serveErr }

func (b *Bridge) Close() error {
	if b == nil {
		return nil
	}
	b.closeOnce.Do(func() {
		var errs []error
		if b.server != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := b.server.Shutdown(ctx); err != nil {
				errs = append(errs, err)
			}
			cancel()
		}
		b.pendingMu.Lock()
		for id, l := range b.pending {
			_ = l.Close()
			delete(b.pending, id)
		}
		b.pendingMu.Unlock()
		if b.transport != nil {
			if err := b.transport.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if b.audit != nil {
			if err := b.audit.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if b.cfg != nil && b.cfg.ReadyFile != "" {
			_ = os.Remove(b.cfg.ReadyFile)
		}
		b.closeErr = errors.Join(errs...)
	})
	return b.closeErr
}

func writeAtomic0600(path string, data []byte) error {
	if path == "" {
		return errors.New("b4bridge: empty atomic write path")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("b4bridge: %s must be regular non-symlink", path)
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	var suffix [8]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		return err
	}
	tmp := filepath.Join(dir, "."+filepath.Base(path)+".tmp-"+hex.EncodeToString(suffix[:]))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}
	if err := f.Chmod(0o600); err != nil {
		cleanup()
		return err
	}
	if _, err := f.Write(data); err != nil {
		cleanup()
		return err
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

func controlError(w http.ResponseWriter, status int, reason string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": reason})
}

func writeRegisterResponse(w http.ResponseWriter, resp registerResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

// ServeHTTP implements the local bridge front handoff API.
func (b *Bridge) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/v1/bridge/register" {
		controlError(w, http.StatusNotFound, "not_found")
		return
	}
	if r.ProtoMajor != 2 {
		controlError(w, http.StatusBadRequest, "http2_required")
		return
	}
	if r.Method != http.MethodPost {
		controlError(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return
	}
	if r.URL.RawQuery != "" {
		controlError(w, http.StatusBadRequest, "query_not_allowed")
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		controlError(w, http.StatusUnsupportedMediaType, "json_content_type_required")
		return
	}
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		controlError(w, http.StatusForbidden, "forbidden")
		return
	}
	fpSum := sha256.Sum256(r.TLS.PeerCertificates[0].Raw)
	frontID, ok := b.frontByFP[hex.EncodeToString(fpSum[:])]
	if !ok {
		controlError(w, http.StatusForbidden, "forbidden")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, maxRegisterBodyBytes+1)
	raw, err := io.ReadAll(r.Body)
	if err != nil || len(raw) > maxRegisterBodyBytes {
		controlError(w, http.StatusRequestEntityTooLarge, "request_too_large")
		return
	}
	var req registerRequest
	if err := bentry.DecodeStrictJSON(raw, &req); err != nil || req.Schema != RegisterRequestSchema {
		controlError(w, http.StatusBadRequest, "invalid_request")
		return
	}
	if !bentry.ValidControlID(req.RequestID) || !bentry.ValidControlID(req.BridgeID) || !bentry.ValidControlID(req.NodeID) || req.FrontID != frontID || req.BridgeID != b.cfg.BridgeID || req.ObservedAtMs <= 0 || net.ParseIP(req.PeerIP) == nil || !isCanonicalUUID(req.PlayerUUID) {
		controlError(w, http.StatusBadRequest, "invalid_request")
		return
	}
	resp := b.register(r.Context(), frontID, req)
	writeRegisterResponse(w, resp)
}

func isCanonicalUUID(value string) bool {
	if value == "" || value != strings.ToLower(value) || len(value) != 36 {
		return false
	}
	for i, c := range value {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
			continue
		}
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func (b *Bridge) fail(frontID string, req registerRequest, reason string) registerResponse {
	b.audit.write(auditEvent{Phase: "register", BridgeID: b.cfg.BridgeID, FrontID: frontID, NodeID: req.NodeID, Reason: reason})
	return registerResponse{Schema: RegisterResponseSchema, RequestID: req.RequestID, OK: false, Reason: reason}
}

func anchorConsistent(granted, fresh bentry.GlobalAnchor) bool {
	return fresh.OwnerNode == granted.OwnerNode && fresh.OwnerEpoch == granted.OwnerEpoch && fresh.LeaseTerm == granted.LeaseTerm && fresh.LeaseExpiresAtMs >= granted.LeaseExpiresAtMs
}

func praFresh(observedAtMs, lastSuccessMs, nowMs int64) bool {
	skew := bentry.MaxClockSkew.Milliseconds()
	return observedAtMs > 0 && lastSuccessMs > 0 && observedAtMs <= nowMs+skew && lastSuccessMs <= nowMs+skew && nowMs-lastSuccessMs <= bentry.MaxLastSuccessAge.Milliseconds()
}

func validBridgeGrant(grant bentry.GrantPayload, nowMs int64) bool {
	if grant.IssuedAtMs <= 0 || grant.ExpiresAtMs <= grant.IssuedAtMs || grant.ExpiresAtMs-grant.IssuedAtMs > bentry.MaxGrantTTL.Milliseconds() {
		return false
	}
	if grant.ExpiresAtMs <= nowMs || grant.GlobalAnchor.LeaseExpiresAtMs <= nowMs || grant.ExpiresAtMs > grant.GlobalAnchor.LeaseExpiresAtMs {
		return false
	}
	if grant.IssuedAtMs > nowMs+bentry.MaxClockSkew.Milliseconds() {
		return false
	}
	return true
}

func validBridgeRoute(grant bentry.GrantPayload, rv bentry.RouteViewPayload, nowMs int64) bool {
	routeExpires := rv.ObservedAtMs + rv.TTLMs
	if !rv.NodeReady || !rv.PRAReady || rv.Mode != bentry.ModeUnitized || rv.EntryWorld != grant.EntryWorld || rv.PRAWorld != grant.PRAWorld || rv.MappingRevision != grant.MappingRevision || rv.ControlEpoch != grant.ControlEpoch || rv.UnitID != grant.UnitID || rv.OwnershipEpoch != grant.OwnershipEpoch || rv.AuthorityVersion != grant.AuthorityVersion || rv.RouteVersion != grant.RouteVersion || rv.SessionEpoch != grant.SessionEpoch || rv.BackendServer != grant.BackendServer || !anchorConsistent(grant.GlobalAnchor, rv.GlobalAnchor) || rv.PlayerUUID != grant.PlayerUUID || rv.Revision <= grant.Revision || rv.TTLMs <= 0 || routeExpires <= nowMs {
		return false
	}
	if !praFresh(rv.PRAObservedAtMs, rv.PRALastSuccessMs, nowMs) {
		return false
	}
	if rv.SessionState != "ACTIVE" || rv.SessionOwnerNode != rv.OwnerNode {
		return false
	}
	return true
}

func validBridgeGate(grant bentry.GrantPayload, rv bentry.RouteViewPayload, ng bentry.NodeGatePayload, nowMs int64) bool {
	if ng.NodeID != grant.OwnerNode || ng.BridgeID == "" || ng.ConnectionID == "" || ng.GrantID != grant.GrantID || ng.GrantNonceHash != bentry.GrantNonceHash(grant.Nonce) || ng.PlayerUUID != grant.PlayerUUID || ng.Mode != bentry.ModeUnitized || ng.EntryWorld != grant.EntryWorld || ng.PRAWorld != grant.PRAWorld || ng.MappingRevision != grant.MappingRevision || ng.ControlEpoch != grant.ControlEpoch || ng.OwnershipEpoch != grant.OwnershipEpoch || ng.AuthorityVersion != grant.AuthorityVersion || ng.RouteVersion != grant.RouteVersion || ng.SessionEpoch != grant.SessionEpoch || ng.BackendServer != grant.BackendServer || ng.OwnerNode != grant.OwnerNode || ng.UnitID != grant.UnitID || !anchorConsistent(grant.GlobalAnchor, ng.GlobalAnchor) || !ng.NodeReady || !ng.PRAReady {
		return false
	}
	if ng.Revision <= grant.Revision || ng.Revision == 0 || ng.GateID == "" {
		return false
	}
	if ng.SessionState != "ACTIVE" || ng.SessionOwnerNode != ng.OwnerNode || ng.SessionOwnerNode != rv.SessionOwnerNode {
		return false
	}
	if ng.IssuedAtMs > nowMs+bentry.MaxClockSkew.Milliseconds() || ng.ExpiresAtMs <= nowMs || ng.ExpiresAtMs > grant.ExpiresAtMs || ng.GlobalAnchor.LeaseExpiresAtMs <= nowMs {
		return false
	}
	if !praFresh(ng.PRAObservedAtMs, ng.PRALastSuccessMs, nowMs) {
		return false
	}
	return true
}

func (b *Bridge) register(ctx context.Context, frontID string, req registerRequest) registerResponse {
	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	grantRaw, err := b.verifier.VerifyEnvelope(req.Grant, bentry.SchemaSelectionGrant, bentry.DomainSelection)
	if err != nil {
		return b.fail(frontID, req, "grant_signature")
	}
	var grant bentry.GrantPayload
	if err := bentry.DecodeStrictJSON(grantRaw, &grant); err != nil {
		return b.fail(frontID, req, "grant_invalid")
	}
	if grant.ExpiresAtMs <= nowMs || grant.GlobalAnchor.LeaseExpiresAtMs <= nowMs {
		return b.fail(frontID, req, "grant_expired")
	}
	if !validBridgeGrant(grant, nowMs) {
		return b.fail(frontID, req, "grant_mismatch")
	}
	if grant.Mode != bentry.ModeUnitized || grant.EntryWorld != b.cfg.EntryWorld || grant.PRAWorld != b.cfg.PRAWorld || grant.BackendServer != b.cfg.Listen || grant.IngressEndpointID != frontID || grant.PlayerUUID != req.PlayerUUID || grant.SessionEpoch != req.SessionEpoch || grant.OwnerNode != req.NodeID {
		return b.fail(frontID, req, "grant_mismatch")
	}
	if _, ok := b.gates[req.NodeID]; !ok {
		return b.fail(frontID, req, "node_unavailable")
	}
	connectionID, err := randomHex128()
	if err != nil {
		return b.fail(frontID, req, "endpoint_unavailable")
	}
	observedAt := now.UnixMilli()
	revalCtx, cancel := context.WithTimeout(ctx, time.Duration(b.cfg.RevalidateTimeoutMS)*time.Millisecond)
	revalResp, err := b.revalidate.Revalidate(revalCtx, bentry.RevalidateRequest{RequestID: req.RequestID, BridgeID: b.cfg.BridgeID, Grant: req.Grant, NodeID: req.NodeID, ConnectionID: connectionID, ObservedAtMs: observedAt})
	cancel()
	if err != nil || !revalResp.OK || revalResp.RouteView == nil || revalResp.RequestID != req.RequestID || revalResp.ExpiresAtMs <= nowMs {
		return b.fail(frontID, req, "revalidate_failed")
	}
	rvRaw, err := b.verifier.VerifyEnvelope(*revalResp.RouteView, bentry.SchemaRouteView, bentry.DomainRouteView)
	if err != nil {
		return b.fail(frontID, req, "route_mismatch")
	}
	var rv bentry.RouteViewPayload
	if err := bentry.DecodeStrictJSON(rvRaw, &rv); err != nil {
		return b.fail(frontID, req, "route_mismatch")
	}
	routeExpires := rv.ObservedAtMs + rv.TTLMs
	if rv.OwnerNode != req.NodeID || !validBridgeRoute(grant, rv, nowMs) {
		return b.fail(frontID, req, "route_mismatch")
	}
	gateCtx, cancel := context.WithTimeout(ctx, time.Duration(b.cfg.NodeGateTimeoutMS)*time.Millisecond)
	gateResp, err := b.gates[req.NodeID].NodeGate(gateCtx, bentry.NodeGateRequest{RequestID: req.RequestID, NodeID: req.NodeID, BridgeID: b.cfg.BridgeID, ConnectionID: connectionID, TunnelProtocol: bentry.TunnelProtocolB, Grant: req.Grant, ObservedAtMs: observedAt})
	cancel()
	if err != nil || !gateResp.OK || gateResp.NodeGate == nil || gateResp.RequestID != req.RequestID || gateResp.ExpiresAtMs <= nowMs {
		return b.fail(frontID, req, "node_gate_failed")
	}
	ngRaw, err := b.verifier.VerifyEnvelope(*gateResp.NodeGate, bentry.SchemaNodeGate, bentry.DomainNodeGate)
	if err != nil {
		return b.fail(frontID, req, "node_gate_failed")
	}
	var ng bentry.NodeGatePayload
	if err := bentry.DecodeStrictJSON(ngRaw, &ng); err != nil {
		return b.fail(frontID, req, "node_gate_failed")
	}
	if ng.NodeID != req.NodeID || ng.BridgeID != b.cfg.BridgeID || ng.ConnectionID != connectionID || !validBridgeGate(grant, rv, ng, nowMs) {
		return b.fail(frontID, req, "node_gate_failed")
	}
	// Re-read the clock after up to 2s+3s of control calls. The endpoint,
	// replay retention, and all expiry checks use this fresh time; a grant that
	// expired during the control calls is never handed an endpoint.
	freshNow := time.Now().UTC()
	freshMs := freshNow.UnixMilli()
	if freshMs >= grant.ExpiresAtMs || freshMs >= routeExpires || freshMs >= ng.ExpiresAtMs {
		return b.fail(frontID, req, "grant_expired")
	}
	if !validBridgeGrant(grant, freshMs) || !validBridgeRoute(grant, rv, freshMs) {
		return b.fail(frontID, req, "grant_expired")
	}
	if !validBridgeGate(grant, rv, ng, freshMs) || freshMs >= ng.ExpiresAtMs {
		return b.fail(frontID, req, "node_gate_failed")
	}
	// Durable one-time consume happens only after Revalidate + NodeGate succeeded.
	consumeUntil := grant.ExpiresAtMs + 30_000
	if routeExpires+30_000 > consumeUntil {
		consumeUntil = routeExpires + 30_000
	}
	keys := []string{"grant:" + grant.GrantID, "nonce:" + grant.Nonce, "bridge-connection:" + connectionID}
	if err := b.replay.Consume(keys, consumeUntil, freshNow); err != nil {
		if errors.Is(err, gametunnel.ErrB4Replay) {
			return b.fail(frontID, req, "grant_replay")
		}
		return b.fail(frontID, req, "replay_store_unavailable")
	}
	ttl := endpointTTL(b.cfg, freshNow, grant.ExpiresAtMs, routeExpires, ng.ExpiresAtMs)
	if ttl <= 0 {
		return b.fail(frontID, req, "grant_expired")
	}
	endpointListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return b.fail(frontID, req, "endpoint_unavailable")
	}
	endpoint := endpointListener.Addr().String()
	deadline := time.Now().UTC().Add(ttl)
	if deadline.UnixMilli() <= time.Now().UTC().UnixMilli() {
		_ = endpointListener.Close()
		return b.fail(frontID, req, "grant_expired")
	}
	expiresAt := deadline.UnixMilli()
	ticket := &endpointTicket{frontID: frontID, nodeID: req.NodeID, bridgeID: b.cfg.BridgeID, connectionID: connectionID, unitID: rv.UnitID, ownerNode: rv.OwnerNode, grantID: grant.GrantID, grantEnvelope: req.Grant, grant: grant, rv: rv, ng: ng, deadline: deadline}
	b.pendingMu.Lock()
	b.pending[connectionID] = endpointListener
	b.pendingMu.Unlock()
	b.audit.write(auditEvent{Phase: "register", BridgeID: b.cfg.BridgeID, FrontID: frontID, NodeID: req.NodeID, ConnectionID: connectionID, GrantID: grant.GrantID, UnitID: rv.UnitID, OwnerNode: rv.OwnerNode, Reason: "ok"})
	go b.acceptOne(endpointListener, ticket)
	return registerResponse{Schema: RegisterResponseSchema, RequestID: req.RequestID, OK: true, Reason: "active", BridgeID: b.cfg.BridgeID, NodeID: req.NodeID, ConnectionID: connectionID, GrantID: grant.GrantID, Endpoint: endpoint, ExpiresAtMs: expiresAt}
}

type endpointTicket struct {
	frontID       string
	nodeID        string
	bridgeID      string
	connectionID  string
	unitID        string
	ownerNode     string
	grantID       string
	grantEnvelope bentry.Envelope
	grant         bentry.GrantPayload
	rv            bentry.RouteViewPayload
	ng            bentry.NodeGatePayload
	deadline      time.Time
}

func (b *Bridge) acceptOne(listener net.Listener, ticket *endpointTicket) {
	tcpListener, ok := listener.(*net.TCPListener)
	if !ok {
		_ = listener.Close()
		return
	}
	_ = tcpListener.SetDeadline(ticket.deadline)
	conn, err := tcpListener.Accept()
	_ = tcpListener.Close()
	b.pendingMu.Lock()
	delete(b.pending, ticket.connectionID)
	b.pendingMu.Unlock()
	if err != nil {
		b.audit.write(auditEvent{Phase: "endpoint_expired", BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, GrantID: ticket.grantID, UnitID: ticket.unitID, OwnerNode: ticket.ownerNode, Reason: "expired"})
		return
	}
	if time.Now().After(ticket.deadline) {
		_ = conn.Close()
		b.audit.write(auditEvent{Phase: "endpoint_expired", BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, GrantID: ticket.grantID, UnitID: ticket.unitID, OwnerNode: ticket.ownerNode, Reason: "late_accept"})
		return
	}
	b.serveTunnel(conn, ticket)
}

func (b *Bridge) serveTunnel(conn net.Conn, ticket *endpointTicket) {
	start := time.Now()
	defer conn.Close()
	observedAt := time.Now().UTC().UnixMilli()
	if observedAt > ticket.deadline.UnixMilli() || observedAt >= ticket.grant.ExpiresAtMs || observedAt >= ticket.ng.ExpiresAtMs {
		b.audit.write(auditEvent{Phase: "close", BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, GrantID: ticket.grantID, UnitID: ticket.unitID, OwnerNode: ticket.ownerNode, Reason: "expired_before_tunnel"})
		return
	}
	grantSHA, _, err := bentry.GrantSHA256(ticket.grantEnvelope.PayloadB64)
	if err != nil {
		b.audit.write(auditEvent{Phase: "close", BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, GrantID: ticket.grantID, Reason: "grant_hash", Error: err.Error()})
		return
	}
	header := gametunnel.BDataHeader{Schema: gametunnel.BHeaderSchema, ProtocolVersion: gametunnel.BProtocolVersion, BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, UnitID: ticket.rv.UnitID, RouteVersion: ticket.rv.RouteVersion, EntryWorld: ticket.rv.EntryWorld, PRAWorld: ticket.rv.PRAWorld, Mode: ticket.rv.Mode, Grant: ticket.grantEnvelope, GrantSHA256: grantSHA, ObservedAtMs: observedAt}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(b.cfg.TunnelOpenTimeoutMS)*time.Millisecond)
	stream, err := gametunnel.OpenBDataStream(ctx, b.transport, b.nodeAddrs[ticket.nodeID], header)
	cancel()
	if err != nil {
		b.audit.write(auditEvent{Phase: "close", BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, GrantID: ticket.grantID, UnitID: ticket.unitID, OwnerNode: ticket.ownerNode, Reason: "tunnel_open_failed", Error: err.Error(), DurationMS: time.Since(start).Milliseconds()})
		return
	}
	defer stream.Close()
	b.audit.write(auditEvent{Phase: "open", BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, GrantID: ticket.grantID, UnitID: ticket.unitID, OwnerNode: ticket.ownerNode, Reason: "ok"})
	var wg sync.WaitGroup
	var c2n, n2c int64
	wg.Add(2)
	go func() {
		defer wg.Done()
		c2n, _ = io.Copy(stream, conn)
		_ = stream.Close()
	}()
	go func() {
		defer wg.Done()
		n2c, _ = io.Copy(conn, stream)
		_ = conn.Close()
	}()
	wg.Wait()
	b.audit.write(auditEvent{Phase: "close", BridgeID: ticket.bridgeID, NodeID: ticket.nodeID, ConnectionID: ticket.connectionID, GrantID: ticket.grantID, UnitID: ticket.unitID, OwnerNode: ticket.ownerNode, Reason: "done", BytesClientToNode: c2n, BytesNodeToClient: n2c, DurationMS: time.Since(start).Milliseconds()})
}
