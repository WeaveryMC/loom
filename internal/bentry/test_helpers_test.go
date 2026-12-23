package bentry

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/praglobal"
	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
	"github.com/WeaveryMC/loom/internal/w6entry"
)

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

type fixtureW6 struct {
	mu       sync.Mutex
	units    []unitauthority.Unit
	routes   map[string]unitroute.RouteEntry
	sessions map[string]session.Record
	mode     w6entry.ModeRecord
	marker   w6entry.ModeMarker
}

func (f *fixtureW6) ListUnits() ([]unitauthority.Unit, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]unitauthority.Unit(nil), f.units...), nil
}

func (f *fixtureW6) Entry(unitID string) (unitroute.RouteEntry, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.routes[unitID]
	return e, ok
}

func (f *fixtureW6) Mode(worldID string) (w6entry.ModeRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if worldID != f.mode.WorldID {
		return w6entry.ModeRecord{}, w6entry.ErrModeMismatch
	}
	return f.mode, nil
}

func (f *fixtureW6) ReadMarker(worldID string) (w6entry.ModeMarker, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if worldID != f.marker.WorldID {
		return w6entry.ModeMarker{}, w6entry.ErrModeMismatch
	}
	return f.marker, nil
}

func (f *fixtureW6) QuerySession(ctx context.Context, nodeID, playerUUID string) (session.Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.sessions[playerUUID]
	if !ok {
		return session.Record{}, session.ErrNotFound
	}
	return rec, nil
}

type fixtureUnits struct{ f *fixtureW6 }

func (u fixtureUnits) ListUnits() ([]unitauthority.Unit, error) { return u.f.ListUnits() }

type fixtureRoutes struct{ f *fixtureW6 }

func (r fixtureRoutes) Entry(unitID string) (unitroute.RouteEntry, bool) { return r.f.Entry(unitID) }

type fixtureSessions struct{ f *fixtureW6 }

func (s fixtureSessions) Query(ctx context.Context, nodeID, playerUUID string) (session.Record, error) {
	return s.f.QuerySession(ctx, nodeID, playerUUID)
}

type fixtureModes struct{ f *fixtureW6 }

func (m fixtureModes) Mode(worldID string) (w6entry.ModeRecord, error) { return m.f.Mode(worldID) }

type fixtureMarkers struct{ f *fixtureW6 }

func (m fixtureMarkers) ReadMarker(worldID string) (w6entry.ModeMarker, error) {
	return m.f.ReadMarker(worldID)
}

type fakePRA struct {
	mu         sync.Mutex
	server     *httptest.Server
	token      string
	clock      *testClock
	world      string
	commit     string
	node       string
	ownerEpoch uint64
	leaseTerm  uint64
	leaseState string
	lastError  string
	ready      bool
}

func newFakePRA(t *testing.T, clock *testClock, world, commit, node string) *fakePRA {
	p := &fakePRA{token: strings.Repeat("t", 32), clock: clock, world: world, commit: commit, node: node, ownerEpoch: 21, leaseTerm: 5, leaseState: "LEADER", ready: true}
	p.server = httptest.NewServer(http.HandlerFunc(p.handle))
	return p
}

func (p *fakePRA) close() { p.server.Close() }

func (p *fakePRA) set(fn func(*fakePRA)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	fn(p)
}

func (p *fakePRA) handle(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet || r.URL.Path != praglobal.Path || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer "+p.token {
		http.Error(w, "no", http.StatusUnauthorized)
		return
	}
	p.mu.Lock()
	ready := p.ready
	ownerEpoch, leaseTerm, leaseState, lastError := p.ownerEpoch, p.leaseTerm, p.leaseState, p.lastError
	p.mu.Unlock()
	nowMs := p.clock.Now().UnixMilli()
	status := map[string]any{
		"schema": praglobal.Schema, "source": praglobal.Source, "instance_id": "inst-1", "pid": 4242,
		"runtime_commit": p.commit, "world": p.world, "node_id": p.node, "observed_at_ms": nowMs,
		"ready": ready, "config_ok": true, "startup_state": "READY", "startup_attempts": 1, "startup_error": "",
		"owner_node": p.node, "owner_epoch": ownerEpoch, "lease_term": leaseTerm, "lease_epoch": 3,
		"lease_sequence": 9, "lease_state": leaseState, "lease_expires_at_ms": nowMs + 60_000, "lease_lost_count": 0,
		"pending": 0, "redirty": 0, "unconfirmed": 0, "queue_depth": 0, "pending_bytes": 0,
		"in_flight_publishes": 0, "queued_flush_publishes": 0, "rejected_publishes": 0, "coalesced_publishes": 0,
		"last_success_ms": nowMs - 500, "last_error": lastError,
		"config": map[string]any{
			"world_data_enabled": true, "saveddata_enabled": true, "restore_fallback_enabled": false,
			"world_data_world": p.world, "node_id": p.node, "publish_threads": 2, "renewal_margin_ms": 1000,
		},
		"compat": map[string]any{
			"saveddata_enabled": true, "strict": true, "require_saved_data": true, "check_world_data": true,
			"parallel_publish": true, "batch_publish": true, "lease_fast_path": true, "startup_retry": true,
		},
	}
	_ = json.NewEncoder(w).Encode(status)
}

func (p *fakePRA) client(t *testing.T, clock *testClock) *praglobal.Client {
	t.Helper()
	cl, err := praglobal.New(praglobal.Options{
		URL: p.server.URL + praglobal.Path, Token: p.token, ExpectedWorld: p.world,
		ExpectedCommit: p.commit, ExpectedNode: p.node, Now: clock.Now, Timeout: 500 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return cl
}

type testPKI struct {
	pool        *x509.CertPool
	serverCert  tls.Certificate
	clientCerts map[string]tls.Certificate
	fprints     map[string]string
}

func newTestPKI(t *testing.T) *testPKI {
	t.Helper()
	now := time.Now()
	serial := int64(1)
	nextSerial := func() *big.Int { serial++; return big.NewInt(serial) }
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{SerialNumber: nextSerial(), Subject: pkix.Name{CommonName: "B Lab CA"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(caCert)
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serverTmpl := &x509.Certificate{SerialNumber: nextSerial(), Subject: pkix.Name{CommonName: "b-control"}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, DNSNames: []string{"localhost"}}
	serverDER, err := x509.CreateCertificate(rand.Reader, serverTmpl, caCert, &serverKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	pki := &testPKI{pool: pool, serverCert: tls.Certificate{Certificate: [][]byte{serverDER}, PrivateKey: serverKey}, clientCerts: map[string]tls.Certificate{}, fprints: map[string]string{}}
	for _, name := range []string{"front", "bridge", "node-a", "node-b", "rogue"} {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{SerialNumber: nextSerial(), Subject: pkix.Name{CommonName: name}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		pki.clientCerts[name] = tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
		fp := sha256.Sum256(der)
		pki.fprints[name] = hex.EncodeToString(fp[:])
	}
	return pki
}

func (p *testPKI) clientTLS(name string) *tls.Config {
	return &tls.Config{RootCAs: p.pool, Certificates: []tls.Certificate{p.clientCerts[name]}, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}
}

func (p *testPKI) httpClient(name string) *http.Client {
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: p.clientTLS(name), ForceAttemptHTTP2: true}}
}

type bFixture struct {
	t         *testing.T
	clock     *testClock
	w6        *fixtureW6
	pra       *fakePRA
	pki       *testPKI
	store     *Store
	storePath string
	opts      ServiceOptions
	service   *Service
	server    *ControlServer
	verifier  *Verifier
	keys      SigningKeys
	player    string
	playerUID string
	frontFP   string
	bridgeFP  string
	nodeAFP   string
	nodeBFP   string
	commit    string
}

func newBFixture(t *testing.T) *bFixture {
	t.Helper()
	start := time.Now().UTC().Truncate(time.Second)
	clock := &testClock{t: start}
	playerName := "PlayerOne"
	playerUUID, _ := OfflineUUID(playerName)
	unit := unitauthority.Unit{UnitID: "U1", World: "w8-lab", Owner: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: unitauthority.StateActive, Players: []string{playerUUID}}
	route := unitroute.RouteEntry{World: "w8-lab", UnitID: "U1", OwnerNode: "node-a", OwnershipEpoch: 1, AuthorityVersion: 10, State: "active", Ready: true, NodeHealthy: true, RouteVersion: 7, TTLMS: 5000, StaleAfter: start.Add(5 * time.Second)}
	sess := session.Record{PlayerUUID: playerUUID, SessionEpoch: 1, OwnerNodeID: "node-a", State: session.Active}
	w6 := &fixtureW6{
		units: []unitauthority.Unit{unit}, routes: map[string]unitroute.RouteEntry{"U1": route},
		sessions: map[string]session.Record{playerUUID: sess},
		mode:     w6entry.ModeRecord{WorldID: "w8-lab", Mode: w6entry.ModeUnitized, CutoverID: "cut-1", Generation: 1, AuthorityEpoch: 10},
		marker:   w6entry.ModeMarker{WorldID: "w8-lab", Mode: w6entry.ModeUnitized, CutoverID: "cut-1", Version: 1},
	}
	commit := strings.Repeat("a", 40)
	pra := newFakePRA(t, clock, "w8-lab", commit, "global-node")
	pki := newTestPKI(t)
	storePath := filepath.Join(t.TempDir(), "control.db")
	store, err := OpenStore(storePath)
	if err != nil {
		t.Fatal(err)
	}
	root, err := NewRootKeyFromSeed(bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	sel, _ := NewSigningKeyFromSeed(DomainSelection, bytes.Repeat([]byte{2}, 32))
	rv, _ := NewSigningKeyFromSeed(DomainRouteView, bytes.Repeat([]byte{3}, 32))
	ng, _ := NewSigningKeyFromSeed(DomainNodeGate, bytes.Repeat([]byte{4}, 32))
	keyset, err := SignKeyset(root, 1, start.UnixMilli(), []KeysetKey{sel.Entry(), rv.Entry(), ng.Entry()})
	if err != nil {
		t.Fatal(err)
	}
	trust := TrustRoot{RootKeyID: root.KeyID, RootPublicKey: root.Public, MinRevision: 1}
	verifier, err := NewVerifier(trust, *keyset, start.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	wl, err := NewWhitelist(IdentityOffline, []WhitelistEntry{{PlayerUUID: playerUUID, EntryWorld: "w8-lab"}})
	if err != nil {
		t.Fatal(err)
	}
	wm, err := NewWorldMap(1, map[string]string{"w8-lab": "w8-lab"})
	if err != nil {
		t.Fatal(err)
	}
	backends, err := NewBackendMap(1, []BackendEntry{{OwnerNode: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, MappingRevision: 1, BackendServer: "127.0.0.1:25575"}})
	if err != nil {
		t.Fatal(err)
	}
	allow, err := NewIPAllowlist(IPScopeLab, []string{"203.0.113.7", "198.51.100.0/24", "2001:db8::7"})
	if err != nil {
		t.Fatal(err)
	}
	router := &w6entry.EntryRouter{Units: fixtureUnits{f: w6}, Routes: fixtureRoutes{f: w6}, Sessions: fixtureSessions{f: w6}, Global: &fixtureGlobal{}, Modes: &w6entry.ModeGuard{Authority: fixtureModes{f: w6}, Marker: fixtureMarkers{f: w6}}, Now: clock.Now}
	opts := ServiceOptions{
		Fronts:    map[string]string{pki.fprints["front"]: "front-1"},
		Bridges:   map[string]string{pki.fprints["bridge"]: "bridge-1"},
		Nodes:     map[string]string{pki.fprints["node-a"]: "node-a", pki.fprints["node-b"]: "node-b"},
		Whitelist: wl, WorldMap: wm, Backends: backends, Router: router, PRA: pra.client(t, clock),
		PRAExpectedWorld: "w8-lab", PRAExpectedCommit: commit, PRAExpectedNode: "global-node",
		Store: store, Keys: &SigningKeys{Selection: sel, RouteView: rv, NodeGate: ng}, Verifier: verifier,
		AllowedProtocols: []int{777}, PeerIPAllowlist: allow, PeerIPScope: IPScopeLab,
		Now: clock.Now,
	}
	service, err := NewService(opts)
	if err != nil {
		t.Fatal(err)
	}
	f := &bFixture{t: t, clock: clock, w6: w6, pra: pra, pki: pki, store: store, storePath: storePath, opts: opts, service: service, verifier: verifier, keys: SigningKeys{Selection: sel, RouteView: rv, NodeGate: ng}, player: playerName, playerUID: playerUUID, frontFP: pki.fprints["front"], bridgeFP: pki.fprints["bridge"], nodeAFP: pki.fprints["node-a"], nodeBFP: pki.fprints["node-b"], commit: commit}
	f.server = f.startServer()
	f.server.Start()
	t.Cleanup(func() { _ = f.server.Close(); _ = f.store.Close(); pra.close() })
	return f
}

func (f *bFixture) startServer() *ControlServer {
	f.t.Helper()
	tlsCfg := &tls.Config{Certificates: []tls.Certificate{f.pki.serverCert}, ClientCAs: f.pki.pool, ClientAuth: tls.RequireAndVerifyClientCert, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}
	server, err := NewControlServer(ControlServerOptions{Service: f.service, ListenAddr: "127.0.0.1:0", TLSConfig: tlsCfg, RatePerSec: 1000, RateBurst: 1000})
	if err != nil {
		f.t.Fatal(err)
	}
	return server
}

// restartControl simulates a control process restart: the old listener/store
// are closed, the same durable store is reopened (persistent revision/nonces),
// and a new service gets a new control_epoch.
func (f *bFixture) restartControl() {
	f.t.Helper()
	_ = f.server.Close()
	if err := f.store.Close(); err != nil {
		f.t.Fatal(err)
	}
	store, err := OpenStore(f.storePath)
	if err != nil {
		f.t.Fatal(err)
	}
	opts := f.opts
	opts.Store = store
	service, err := NewService(opts)
	if err != nil {
		f.t.Fatal(err)
	}
	f.store = store
	f.opts = opts
	f.service = service
	f.server = f.startServer()
	f.server.Start()
}

type fixtureGlobal struct{}

func (fixtureGlobal) GlobalWorldDataReady() (w6entry.GlobalWorldDataStatus, error) {
	return w6entry.GlobalWorldDataStatus{}, w6entry.ErrGlobalUnavailable
}

func (f *bFixture) doAt(base string, clientName, method, path string, body any, headers map[string]string) (*http.Response, []byte) {
	f.t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			f.t.Fatal(err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, base+path, reader)
	if err != nil {
		f.t.Fatal(err)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := f.pki.httpClient(clientName).Do(req)
	if err != nil {
		f.t.Fatalf("http %s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp, raw
}

func (f *bFixture) do(clientName, path string, body any, headers map[string]string) (*http.Response, []byte) {
	return f.doAt("https://"+f.server.Addr(), clientName, http.MethodPost, path, body, headers)
}

func (f *bFixture) admission(name, peerIP, nonce string) AdmissionRequest {
	f.t.Helper()
	u, err := OfflineUUID(name)
	if err != nil {
		f.t.Fatal(err)
	}
	now := f.clock.Now()
	return AdmissionRequest{Schema: SchemaAdmissionRequest, RequestID: "admit-" + nonce, FrontID: "front-1", RequestNonce: nonce, PlayerUUID: u, PlayerName: name, EntryWorld: "w8-lab", Mode: ModeUnitized, ClientProtocol: 777, PeerIP: peerIP, IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(1 * time.Second).UnixMilli()}
}

func decodeInto[T any](t *testing.T, raw []byte) T {
	t.Helper()
	var out T
	if err := DecodeStrictJSON(raw, &out); err != nil {
		t.Fatalf("decode response: %v body=%s", err, raw)
	}
	return out
}

func randomNonce(t *testing.T) string {
	t.Helper()
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b)
}
