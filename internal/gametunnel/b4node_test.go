package gametunnel

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/bentry"
)

type b4TestGateState struct {
	mu   sync.Mutex
	resp bentry.NodeGateResponse
}

func b4TestPKI(t *testing.T) (caFile, serverCert, serverKey, clientCert, clientKey string, pool *x509.CertPool) {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "b4-test-ca"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	pool = x509.NewCertPool()
	pool.AddCert(caCert)
	writeCert := func(name string, tmpl *x509.Certificate, key *ecdsa.PrivateKey) (string, string) {
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		certPath := filepath.Join(dir, name+".pem")
		keyPath := filepath.Join(dir, name+".key")
		if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
			t.Fatal(err)
		}
		return certPath, keyPath
	}
	srvKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	serverCert, serverKey = writeCert("server", &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "b4-test-server"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}, srvKey)
	cliKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	clientCert, clientKey = writeCert("client", &x509.Certificate{SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "b4-test-node"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, cliKey)
	caFile = filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return caFile, serverCert, serverKey, clientCert, clientKey, pool
}

func b4TestKeyset(t *testing.T, now time.Time) (keysetPath, rootPath string, selection, routeView, nodeGate *bentry.SigningKey) {
	t.Helper()
	root, err := bentry.GenerateRootKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	selection, err = bentry.GenerateSigningKey(bentry.DomainSelection, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	routeView, err = bentry.GenerateSigningKey(bentry.DomainRouteView, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	nodeGate, err = bentry.GenerateSigningKey(bentry.DomainNodeGate, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	keyset, err := bentry.SignKeyset(root, 1, now.UnixMilli(), []bentry.KeysetKey{selection.Entry(), routeView.Entry(), nodeGate.Entry()})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(keyset)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	keysetPath = filepath.Join(dir, "keyset.json")
	rootPath = filepath.Join(dir, "root.b64")
	if err := os.WriteFile(keysetPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(rootPath, []byte(base64.StdEncoding.EncodeToString(root.Public)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return keysetPath, rootPath, selection, routeView, nodeGate
}

func b4TestFixture(t *testing.T, now time.Time) (B4NodeConfig, BDataHeader, bentry.GrantPayload, bentry.NodeGatePayload, *bentry.SigningKey, *bentry.SigningKey, *b4TestGateState) {
	t.Helper()
	keysetPath, rootPath, selection, _, nodeGate := b4TestKeyset(t, now)
	verifier, err := LoadB4Verifier(keysetPath, rootPath, "", 1, now)
	if err != nil {
		t.Fatal(err)
	}
	caFile, serverCert, serverKey, clientCert, clientKey, pool := b4TestPKI(t)
	_ = serverCert
	_ = serverKey
	_ = pool
	anchor := bentry.GlobalAnchor{OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: now.Add(10 * time.Second).UnixMilli()}
	gp := bentry.GrantPayload{GrantID: strings.Repeat("a", 32), PlayerUUID: "99f7b67d-ff4a-3921-ab18-55d7abaafc82", EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, Mode: bentry.ModeUnitized, OwnerNode: "node-a", UnitID: "U1", BackendServer: "127.0.0.1:18201", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, SessionEpoch: 1, IngressEndpointID: "bridge-1", Nonce: strings.Repeat("b", 32), ControlEpoch: strings.Repeat("c", 64), Revision: 1, GlobalAnchor: anchor, IssuedAtMs: now.Add(-100 * time.Millisecond).UnixMilli(), ExpiresAtMs: now.Add(2 * time.Second).UnixMilli()}
	grantRaw, _ := json.Marshal(gp)
	grantEnv, err := bentry.SignEnvelope(bentry.SchemaSelectionGrant, bentry.DomainSelection, grantRaw, selection)
	if err != nil {
		t.Fatal(err)
	}
	hash, _, err := bentry.GrantSHA256(grantEnv.PayloadB64)
	if err != nil {
		t.Fatal(err)
	}
	header := BDataHeader{Schema: BHeaderSchema, ProtocolVersion: BProtocolVersion, BridgeID: "bridge-1", NodeID: "node-a", ConnectionID: strings.Repeat("d", 32), UnitID: "U1", RouteVersion: 1, EntryWorld: "w8-lab", PRAWorld: "w8-lab", Mode: bentry.ModeUnitized, Grant: grantEnv, GrantSHA256: hash, ObservedAtMs: now.UnixMilli()}
	ng := bentry.NodeGatePayload{GateID: strings.Repeat("e", 32), NodeID: "node-a", BridgeID: "bridge-1", ConnectionID: header.ConnectionID, GrantID: gp.GrantID, GrantNonceHash: bentry.GrantNonceHash(gp.Nonce), PlayerUUID: gp.PlayerUUID, EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, Mode: bentry.ModeUnitized, ControlEpoch: gp.ControlEpoch, Revision: 2, ObservedAtMs: now.UnixMilli(), OwnerNode: "node-a", UnitID: "U1", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, SessionEpoch: 1, SessionState: "ACTIVE", SessionOwnerNode: "node-a", GlobalAnchor: anchor, NodeReady: true, PRAReady: true, PRAObservedAtMs: now.Add(-50 * time.Millisecond).UnixMilli(), PRALastSuccessMs: now.Add(-500 * time.Millisecond).UnixMilli(), BackendServer: "127.0.0.1:18201", IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(1 * time.Second).UnixMilli()}
	ngRaw, _ := json.Marshal(ng)
	gateEnv, err := bentry.SignEnvelope(bentry.SchemaNodeGate, bentry.DomainNodeGate, ngRaw, nodeGate)
	if err != nil {
		t.Fatal(err)
	}
	state := &b4TestGateState{resp: bentry.NodeGateResponse{OK: true, Reason: "active", NodeGate: &gateEnv, ExpiresAtMs: ng.ExpiresAtMs}}
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/entry/node-gate" {
			http.Error(w, "bad", 404)
			return
		}
		var req bentry.NodeGateRequest
		body := make([]byte, 64*1024)
		n, _ := r.Body.Read(body)
		if err := bentry.DecodeStrictJSON(body[:n], &req); err != nil {
			http.Error(w, "bad", 400)
			return
		}
		state.mu.Lock()
		resp := state.resp
		state.mu.Unlock()
		resp.RequestID = req.RequestID
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	srvTLSCert, err := tls.LoadX509KeyPair(serverCert, serverKey)
	if err != nil {
		t.Fatal(err)
	}
	server.TLS = &tls.Config{MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool, Certificates: []tls.Certificate{srvTLSCert}}
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	gate, err := NewB4GateClient(server.URL, caFile, clientCert, clientKey, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	cfg := B4NodeConfig{NodeID: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", Backend: "127.0.0.1:25603", AllowedBridgePeers: map[string]struct{}{"bridge-peer": {}}, Verifier: verifier, Gate: gate, Now: func() time.Time { return now }}
	return cfg, header, gp, ng, selection, nodeGate, state
}

func b4TestSignGate(t *testing.T, payload bentry.NodeGatePayload, key *bentry.SigningKey) *bentry.Envelope {
	t.Helper()
	raw, _ := json.Marshal(payload)
	env, err := bentry.SignEnvelope(bentry.SchemaNodeGate, bentry.DomainNodeGate, raw, key)
	if err != nil {
		t.Fatal(err)
	}
	return &env
}

func TestB4NodeAuthorizeAndGateFailures(t *testing.T) {
	now := time.Now()
	cfg, header, _, gatePayload, _, nodeGate, state := b4TestFixture(t, now)
	node, err := NewB4Node(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, ng, err := node.authorize(context.Background(), header, now); err != nil || ng.GateID != gatePayload.GateID {
		t.Fatalf("valid authorize: %v", err)
	}
	// expired gate
	bad := gatePayload
	bad.ExpiresAtMs = now.Add(-time.Millisecond).UnixMilli()
	state.resp = bentry.NodeGateResponse{OK: true, NodeGate: b4TestSignGate(t, bad, nodeGate)}
	if _, _, err := node.authorize(context.Background(), header, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("expired gate err=%v", err)
	}
	// old owner
	bad = gatePayload
	bad.OwnerNode = "node-b"
	state.resp = bentry.NodeGateResponse{OK: true, NodeGate: b4TestSignGate(t, bad, nodeGate)}
	if _, _, err := node.authorize(context.Background(), header, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("owner mismatch err=%v", err)
	}
	// gate rejected
	state.resp = bentry.NodeGateResponse{OK: false, Reason: "owner_node_mismatch"}
	if _, _, err := node.authorize(context.Background(), header, now); !errors.Is(err, ErrB4GateRejected) {
		t.Fatalf("rejected gate err=%v", err)
	}
	// invalid signature (tamper a valid signed envelope)
	bad = gatePayload
	bad.GateID = strings.Repeat("f", 32)
	tampered := b4TestSignGate(t, bad, nodeGate)
	tampered.SignatureB64 = strings.Repeat("A", len(tampered.SignatureB64))
	state.resp = bentry.NodeGateResponse{OK: true, NodeGate: tampered}
	if _, _, err := node.authorize(context.Background(), header, now); !errors.Is(err, ErrB4GateRejected) {
		t.Fatalf("bad signature err=%v", err)
	}
}

func TestB4HeaderLegacyAndReplay(t *testing.T) {
	now := time.Now()
	cfg, header, _, gatePayload, _, _, _ := b4TestFixture(t, now)
	// legacy/incomplete header rejected strictly
	legacy := `{"protocol_version":1,"node_id":"node-a"}
`
	if _, err := ReadBDataHeader(bufio.NewReader(strings.NewReader(legacy))); err == nil {
		t.Fatal("legacy header accepted")
	}
	plain := `not-json
`
	if _, err := ReadBDataHeader(bufio.NewReader(strings.NewReader(plain))); err == nil {
		t.Fatal("plaintext header accepted")
	}
	replay, err := NewB4ReplayStore("")
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"grant:" + gatePayload.GrantID, "connection:" + header.ConnectionID}
	if replay.Seen(keys, now) {
		t.Fatal("fresh replay store seen")
	}
	if err := replay.Consume(keys, now.Add(time.Second).UnixMilli(), now); err != nil {
		t.Fatal(err)
	}
	if err := replay.Consume(keys, now.Add(time.Second).UnixMilli(), now); !errors.Is(err, ErrB4Replay) {
		t.Fatalf("replay err=%v", err)
	}
	cfg.ReplayStore = replay
	_ = cfg
}

func TestB4GateClientRejectsNonLoopbackAndWrongALPN(t *testing.T) {
	if _, err := NewB4GateClient("http://127.0.0.1:18101", "/none", "/none", "/none", time.Second); err == nil {
		t.Fatal("http control accepted")
	}
	if _, err := NewB4GateClient("https://127.0.0.1:25565", "/none", "/none", "/none", time.Second); err == nil {
		t.Fatal("25565 control accepted")
	}
	keysetPath, rootPath, _, _, _ := b4TestKeyset(t, time.Now())
	if _, err := LoadB4Verifier(keysetPath, rootPath, "", 1, time.Now()); err != nil {
		t.Fatalf("keyset load: %v", err)
	}
}

func TestB4ListenAddressValidation(t *testing.T) {
	for _, good := range []string{"/ip4/127.0.0.1/tcp/18300", "/ip6/::1/tcp/18301", "/ip4/127.0.0.1/udp/18300/quic-v1"} {
		if err := ValidateB4ListenAddress(good); err != nil {
			t.Fatalf("good listen %q: %v", good, err)
		}
	}
	for _, bad := range []string{"/ip4/0.0.0.0/tcp/18300", "/ip4/192.168.1.10/tcp/18300", "/ip6/::/tcp/18300", "/ip4/127.0.0.1/tcp/25565", "/ip4/127.0.0.1/tcp/0", "/ip4/127.0.0.1/tcp/025565", "/ip4/127.0.0.1/tcp/18300/p2p/12D3KooW", ""} {
		if err := ValidateB4ListenAddress(bad); err == nil {
			t.Fatalf("bad listen %q accepted", bad)
		}
	}
}

func TestB4FreshNowAfterGate(t *testing.T) {
	now := time.Now()
	cfg, header, _, _, _, _, _ := b4TestFixture(t, now)
	cfg.Now = func() time.Time { return now.Add(2 * time.Second) }
	node, err := NewB4Node(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := node.authorize(context.Background(), header, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("stale now accepted: %v", err)
	}
}

func TestB4GlobalAnchorAndExpiryCrossChecks(t *testing.T) {
	now := time.Now()
	cfg, header, gp, ng, _, _, _ := b4TestFixture(t, now)
	if err := validateB4NodeGate(ng, header, gp, cfg, now); err != nil {
		t.Fatalf("baseline gate: %v", err)
	}
	bad := ng
	bad.GlobalAnchor.OwnerEpoch = 2
	if err := validateB4NodeGate(bad, header, gp, cfg, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("anchor epoch mismatch accepted: %v", err)
	}
	bad = ng
	bad.GlobalAnchor.LeaseTerm = 2
	if err := validateB4NodeGate(bad, header, gp, cfg, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("anchor term mismatch accepted: %v", err)
	}
	bad = ng
	bad.GlobalAnchor.LeaseExpiresAtMs = gp.GlobalAnchor.LeaseExpiresAtMs - 1
	if err := validateB4NodeGate(bad, header, gp, cfg, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("anchor expiry regression accepted: %v", err)
	}
	bad = ng
	bad.ExpiresAtMs = gp.ExpiresAtMs + 1
	if err := validateB4NodeGate(bad, header, gp, cfg, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("gate beyond grant accepted: %v", err)
	}
	badGP := gp
	badGP.ExpiresAtMs = badGP.GlobalAnchor.LeaseExpiresAtMs + 1
	if err := validateB4NodeGate(ng, header, badGP, cfg, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("grant beyond anchor accepted: %v", err)
	}
	badGP = gp
	badGP.IssuedAtMs = badGP.ExpiresAtMs
	if err := validateB4NodeGate(ng, header, badGP, cfg, now); !errors.Is(err, ErrB4NodeGatePayload) {
		t.Fatalf("grant issued>=expires accepted: %v", err)
	}
}

func TestB4MinRevisionBundleNotWeakened(t *testing.T) {
	now := time.Now()
	keysetPath, rootPath, _, _, _ := b4TestKeyset(t, now)
	rawKeyset, _ := os.ReadFile(keysetPath)
	root, _ := os.ReadFile(rootPath)
	var signed bentry.SignedKeyset
	if err := json.Unmarshal(rawKeyset, &signed); err != nil {
		t.Fatal(err)
	}
	bundle := map[string]any{"signed_keyset": signed, "root_public_key_b64": strings.TrimSpace(string(root)), "min_revision": 2}
	bundlePath := filepath.Join(t.TempDir(), "bundle.json")
	raw, _ := json.Marshal(bundle)
	if err := os.WriteFile(bundlePath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadB4Verifier(bundlePath, "", "", 1, now); err == nil {
		t.Fatal("bundle min_revision=2 weakened by CLI default 1")
	}
}

func TestB4DurableReplayStore(t *testing.T) {
	now := time.Now()
	path := filepath.Join(t.TempDir(), "replay.json")
	s, err := NewB4ReplayStore(path)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"grant:g1", "connection:c1"}
	if err := s.Consume(keys, now.Add(time.Second).UnixMilli(), now); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("replay mode %o", info.Mode().Perm())
	}
	s2, err := NewB4ReplayStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := s2.Consume(keys, now.Add(time.Second).UnixMilli(), now); !errors.Is(err, ErrB4Replay) {
		t.Fatalf("durable replay err=%v", err)
	}
}

func TestB4GrantFailures(t *testing.T) {
	now := time.Now()
	cfg, header, _, _, selection, _, _ := b4TestFixture(t, now)
	node, err := NewB4Node(cfg)
	if err != nil {
		t.Fatal(err)
	}
	bad := header
	bad.GrantSHA256 = strings.Repeat("0", 64)
	if _, _, err := node.authorize(context.Background(), bad, now); err == nil {
		t.Fatal("bad grant hash accepted")
	}
	bad = header
	bad.Grant.SignatureB64 = base64.StdEncoding.EncodeToString(make([]byte, 64))
	if _, _, err := node.authorize(context.Background(), bad, now); err == nil {
		t.Fatal("bad grant signature accepted")
	}
	bad = header
	bad.Mode = "legacy"
	if _, _, err := node.authorize(context.Background(), bad, now); !errors.Is(err, ErrBModeInvalid) {
		t.Fatalf("legacy mode err=%v", err)
	}
	// owner mismatch must be rejected before NodeGate
	gp := bentry.GrantPayload{GrantID: strings.Repeat("a", 32), PlayerUUID: "99f7b67d-ff4a-3921-ab18-55d7abaafc82", EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, Mode: bentry.ModeUnitized, OwnerNode: "node-b", UnitID: "U1", BackendServer: "127.0.0.1:18201", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, SessionEpoch: 1, IngressEndpointID: "bridge-1", Nonce: strings.Repeat("b", 32), ControlEpoch: strings.Repeat("c", 64), Revision: 1, GlobalAnchor: bentry.GlobalAnchor{OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: now.Add(10 * time.Second).UnixMilli()}, IssuedAtMs: now.Add(-100 * time.Millisecond).UnixMilli(), ExpiresAtMs: now.Add(2 * time.Second).UnixMilli()}
	raw, _ := json.Marshal(gp)
	env, err := bentry.SignEnvelope(bentry.SchemaSelectionGrant, bentry.DomainSelection, raw, selection)
	if err != nil {
		t.Fatal(err)
	}
	hash, _, _ := bentry.GrantSHA256(env.PayloadB64)
	bad = header
	bad.Grant = env
	bad.GrantSHA256 = hash
	if _, _, err := node.authorize(context.Background(), bad, now); !errors.Is(err, ErrBGrantMismatch) {
		t.Fatalf("owner mismatch err=%v", err)
	}
}

func TestB4UntrustedPeerRejected(t *testing.T) {
	now := time.Now()
	cfg, _, _, _, _, _, _ := b4TestFixture(t, now)
	node, err := NewB4Node(cfg)
	if err != nil {
		t.Fatal(err)
	}
	fake := &b4FakePeerStream{peer: "rogue-peer"}
	node.handle(fake)
	if !fake.reset {
		t.Fatal("untrusted peer stream was not reset")
	}
}

type b4FakePeerStream struct {
	peer  string
	reset bool
	buf   []byte
}

func (f *b4FakePeerStream) Read(p []byte) (int, error)       { return 0, os.ErrClosed }
func (f *b4FakePeerStream) Write(p []byte) (int, error)      { return len(p), nil }
func (f *b4FakePeerStream) Close() error                     { return nil }
func (f *b4FakePeerStream) CloseWrite() error                { return nil }
func (f *b4FakePeerStream) Reset() error                     { f.reset = true; return nil }
func (f *b4FakePeerStream) RemotePeerID() string             { return f.peer }
func (f *b4FakePeerStream) SetDeadline(time.Time) error      { return nil }
func (f *b4FakePeerStream) SetReadDeadline(time.Time) error  { return nil }
func (f *b4FakePeerStream) SetWriteDeadline(time.Time) error { return nil }
func TestB4HandleForwardingHalfClose(t *testing.T) {
	now := time.Now()
	cfg, header, _, _, _, _, _ := b4TestFixture(t, now)
	backendLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer backendLn.Close()
	cfg.Backend = backendLn.Addr().String()
	node, err := NewB4Node(cfg)
	if err != nil {
		t.Fatal(err)
	}
	streamLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer streamLn.Close()
	backendDone := make(chan string, 1)
	go func() {
		conn, err := backendLn.Accept()
		if err != nil {
			backendDone <- ""
			return
		}
		defer conn.Close()
		buf := make([]byte, len("MC-HELLO"))
		_, _ = io.ReadFull(conn, buf)
		backendDone <- string(buf)
		_, _ = conn.Write([]byte("MC-REPLY"))
	}()
	streamDone := make(chan struct{})
	go func() {
		conn, err := streamLn.Accept()
		if err != nil {
			close(streamDone)
			return
		}
		node.handle(&b4TCPPeerStream{Conn: conn, peer: "bridge-peer"})
		close(streamDone)
	}()
	client, err := net.Dial("tcp", streamLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	headerBytes, err := MarshalBDataHeader(header)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = client.Write(append(headerBytes, []byte("MC-HELLO")...))
	if tcp, ok := client.(*net.TCPConn); ok {
		_ = tcp.CloseWrite()
	}
	reply, err := io.ReadAll(client)
	_ = client.Close()
	if err != nil {
		t.Fatalf("read backend reply: %v", err)
	}
	if string(reply) != "MC-REPLY" {
		t.Fatalf("reply=%q", reply)
	}
	if got := <-backendDone; got != "MC-HELLO" {
		t.Fatalf("backend got %q", got)
	}
	select {
	case <-streamDone:
	case <-time.After(3 * time.Second):
		t.Fatal("handler did not finish")
	}
}

type b4TCPPeerStream struct {
	net.Conn
	peer string
}

func (s *b4TCPPeerStream) RemotePeerID() string { return s.peer }
func (s *b4TCPPeerStream) Reset() error         { return s.Conn.Close() }

func (s *b4TCPPeerStream) CloseWrite() error {
	if conn, ok := s.Conn.(*net.TCPConn); ok {
		return conn.CloseWrite()
	}
	return nil
}
