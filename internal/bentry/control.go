package bentry

import (
	"context"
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
	"net/netip"
	"os"
	"strconv"
	"sync"
	"time"

	"golang.org/x/net/http2"
)

const controlRequestTimeout = 1500 * time.Millisecond

// ValidateControlBind accepts only a literal loopback or approved private/
// overlay address. Public/unspecified hosts and port 25565 are rejected.
func ValidateControlBind(address string) error {
	host, portText, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return fmt.Errorf("%w: control bind must be literal host:port", ErrInvalid)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 0 || port > 65535 || port == 25565 {
		return fmt.Errorf("%w: control bind port invalid or 25565", ErrInvalid)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || ip.Zone() != "" {
		return fmt.Errorf("%w: control bind host must be a literal IP", ErrInvalid)
	}
	ip = ip.Unmap()
	if !ip.IsValid() || ip.IsUnspecified() || ip.IsMulticast() || !controlBindAllowed(ip) {
		return fmt.Errorf("%w: control bind must be loopback or approved private/overlay address", ErrInvalid)
	}
	return nil
}

func controlBindAllowed(ip netip.Addr) bool {
	if ip.IsLoopback() || ip.IsPrivate() {
		return true
	}
	tailscale := netip.MustParsePrefix("100.64.0.0/10")
	return tailscale.Contains(ip)
}

type ControlServerOptions struct {
	Service    *Service
	ListenAddr string
	TLSConfig  *tls.Config // certificate + ClientCAs required; server enforces mTLS/h2/TLS1.3
	RatePerSec float64
	RateBurst  int
}

type ControlServer struct {
	service  *Service
	listener net.Listener
	server   *http.Server
	addr     string
	limiter  *identityRateLimiter
	serveErr chan error
	once     sync.Once
}

type ipRateBucket struct {
	tokens float64
	last   time.Time
}

type identityRateLimiter struct {
	mu      sync.Mutex
	rate    float64
	burst   float64
	buckets map[string]*ipRateBucket
}

func newIdentityRateLimiter(rate float64, burst int) (*identityRateLimiter, error) {
	if rate == 0 {
		rate = 50
	}
	if burst == 0 {
		burst = 100
	}
	if rate < 0 || burst < 0 {
		return nil, fmt.Errorf("%w: invalid rate limit", ErrInvalid)
	}
	return &identityRateLimiter{rate: rate, burst: float64(burst), buckets: map[string]*ipRateBucket{}}, nil
}

func (l *identityRateLimiter) allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now()
	b := l.buckets[key]
	if b == nil {
		b = &ipRateBucket{tokens: l.burst, last: now}
		l.buckets[key] = b
	}
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens += elapsed * l.rate
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
	}
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// LoadControlTLSConfig loads server/client-CA files for the private mTLS h2
// control listener. Only client certificates chaining to clientCAFile pass.
func LoadControlTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	if certFile == "" || keyFile == "" || clientCAFile == "" {
		return nil, fmt.Errorf("%w: control TLS cert/key/CA required", ErrInvalid)
	}
	info, err := os.Lstat(keyFile)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
		return nil, fmt.Errorf("%w: control TLS key must be a regular 0600 non-symlink file", ErrInvalid)
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("%w: control TLS keypair", ErrInvalid)
	}
	caRaw, err := os.ReadFile(clientCAFile)
	if err != nil {
		return nil, fmt.Errorf("%w: control TLS client CA", ErrInvalid)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caRaw) {
		return nil, fmt.Errorf("%w: control TLS client CA parse", ErrInvalid)
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}, nil
}

func NewControlServer(opts ControlServerOptions) (*ControlServer, error) {
	if opts.Service == nil || opts.TLSConfig == nil {
		return nil, fmt.Errorf("%w: control server service/TLS required", ErrInvalid)
	}
	if err := ValidateControlBind(opts.ListenAddr); err != nil {
		return nil, err
	}
	cfg := opts.TLSConfig.Clone()
	if len(cfg.Certificates) == 0 && cfg.GetCertificate == nil {
		return nil, fmt.Errorf("%w: control server certificate required", ErrInvalid)
	}
	if cfg.ClientCAs == nil {
		return nil, fmt.Errorf("%w: control server client CA required", ErrInvalid)
	}
	cfg.ClientAuth = tls.RequireAndVerifyClientCert
	cfg.MinVersion = tls.VersionTLS13
	cfg.NextProtos = []string{"h2"}
	limiter, err := newIdentityRateLimiter(opts.RatePerSec, opts.RateBurst)
	if err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", opts.ListenAddr)
	if err != nil {
		return nil, err
	}
	s := &ControlServer{service: opts.Service, listener: ln, addr: ln.Addr().String(), limiter: limiter, serveErr: make(chan error, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/entry/admit", s.handleAdmit)
	mux.HandleFunc("/v1/entry/revalidate", s.handleRevalidate)
	mux.HandleFunc("/v1/entry/node-gate", s.handleNodeGate)
	// The business deadline remains controlRequestTimeout (1.5s) via the handler
	// context; transport read/write deadlines are looser so a loaded host can
	// still receive the fail-closed response instead of an RST_STREAM.
	srv := &http.Server{Handler: mux, TLSConfig: cfg, ReadHeaderTimeout: time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, IdleTimeout: 5 * time.Second}
	if err := http2.ConfigureServer(srv, &http2.Server{}); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("control HTTP/2 setup: %w", err)
	}
	// ConfigureServer may preserve/add h2; keep ALPN strictly h2.
	srv.TLSConfig.NextProtos = []string{"h2"}
	s.server = srv
	s.listener = tls.NewListener(ln, srv.TLSConfig)
	return s, nil
}

func (s *ControlServer) Addr() string {
	if s == nil {
		return ""
	}
	return s.addr
}

func (s *ControlServer) Start() {
	if s == nil {
		return
	}
	go func() {
		if err := s.serve(); err != nil && s.serveErr != nil {
			select {
			case s.serveErr <- err:
			default:
			}
		}
	}()
}

// ServeError exposes an unexpected Serve failure (nil channel-safe); normal
// Shutdown via Close produces no error. This avoids silently ignoring a failed
// control listener serve loop.
func (s *ControlServer) ServeError() <-chan error {
	if s == nil {
		return nil
	}
	return s.serveErr
}

func (s *ControlServer) serve() error {
	if s == nil || s.server == nil {
		return fmt.Errorf("%w: nil control server", ErrInvalid)
	}
	err := s.server.Serve(s.listener)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *ControlServer) Close() error {
	if s == nil || s.server == nil {
		return nil
	}
	var err error
	s.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err = s.server.Shutdown(ctx)
	})
	return err
}

func writeControlJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

type controlError struct {
	Error string `json:"error"`
}

func controlFail(w http.ResponseWriter, status int, reason string) {
	writeControlJSON(w, status, controlError{Error: reason})
}

// controlIdentity returns the allowlisted mTLS client identity and enforces
// HTTP/2, POST, exact content type, query-free path, kind and rate limits.
func (s *ControlServer) controlIdentity(w http.ResponseWriter, r *http.Request, kind ClientKind) (ClientIdentity, bool) {
	if r.ProtoMajor != 2 {
		controlFail(w, http.StatusBadRequest, "http2_required")
		return ClientIdentity{}, false
	}
	if r.Method != http.MethodPost {
		controlFail(w, http.StatusMethodNotAllowed, "method_not_allowed")
		return ClientIdentity{}, false
	}
	if r.URL.RawQuery != "" {
		controlFail(w, http.StatusBadRequest, "query_not_allowed")
		return ClientIdentity{}, false
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		controlFail(w, http.StatusUnsupportedMediaType, "json_content_type_required")
		return ClientIdentity{}, false
	}
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		controlFail(w, http.StatusForbidden, "forbidden")
		return ClientIdentity{}, false
	}
	sum := sha256.Sum256(r.TLS.PeerCertificates[0].Raw)
	fp := hex.EncodeToString(sum[:])
	identity, ok := s.service.LookupIdentity(fp)
	if !ok || identity.Kind != kind {
		controlFail(w, http.StatusForbidden, "forbidden")
		return ClientIdentity{}, false
	}
	if !s.limiter.allow(fp) {
		controlFail(w, http.StatusTooManyRequests, "rate_limited")
		return ClientIdentity{}, false
	}
	// X-Forwarded-For/Forwarded/X-Real-IP/PROXY headers are intentionally
	// never read; source IP policy is enforced by the front socket and the
	// AdmissionService peer_ip cross-check.
	return identity, true
}

func readControlBody(w http.ResponseWriter, r *http.Request, maxBytes int) ([]byte, bool) {
	if maxBytes <= 0 {
		maxBytes = MaxControlRequestBytes
	}
	r.Body = http.MaxBytesReader(w, r.Body, int64(maxBytes)+1)
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			controlFail(w, http.StatusRequestEntityTooLarge, "body_too_large")
			return nil, false
		}
		controlFail(w, http.StatusBadRequest, "body_unreadable")
		return nil, false
	}
	if len(raw) > maxBytes {
		controlFail(w, http.StatusRequestEntityTooLarge, "body_too_large")
		return nil, false
	}
	return raw, true
}

func (s *ControlServer) handleAdmit(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.controlIdentity(w, r, KindFront)
	if !ok {
		return
	}
	raw, ok := readControlBody(w, r, MaxAdmissionRequestBytes)
	if !ok {
		return
	}
	var req AdmissionRequest
	if err := DecodeStrictJSON(raw, &req); err != nil {
		controlFail(w, http.StatusBadRequest, "invalid_json")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), controlRequestTimeout)
	defer cancel()
	resp := s.service.Admit(ctx, identity, req)
	writeControlJSON(w, http.StatusOK, resp)
}

func (s *ControlServer) handleRevalidate(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.controlIdentity(w, r, KindBridge)
	if !ok {
		return
	}
	raw, ok := readControlBody(w, r, MaxControlRequestBytes)
	if !ok {
		return
	}
	var req RevalidateRequest
	if err := DecodeStrictJSON(raw, &req); err != nil {
		controlFail(w, http.StatusBadRequest, "invalid_json")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), controlRequestTimeout)
	defer cancel()
	resp := s.service.RevalidateSelection(ctx, identity, req)
	writeControlJSON(w, http.StatusOK, resp)
}

func (s *ControlServer) handleNodeGate(w http.ResponseWriter, r *http.Request) {
	identity, ok := s.controlIdentity(w, r, KindNode)
	if !ok {
		return
	}
	raw, ok := readControlBody(w, r, MaxControlRequestBytes)
	if !ok {
		return
	}
	var req NodeGateRequest
	if err := DecodeStrictJSON(raw, &req); err != nil {
		controlFail(w, http.StatusBadRequest, "invalid_json")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), controlRequestTimeout)
	defer cancel()
	resp := s.service.NodeGate(ctx, identity, req)
	writeControlJSON(w, http.StatusOK, resp)
}
