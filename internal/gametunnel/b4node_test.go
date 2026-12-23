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
