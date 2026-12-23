package b4bridge

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/b1lab"
	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/gametunnel"
	"github.com/WeaveryMC/loom/internal/praglobal"
	"github.com/WeaveryMC/loom/internal/transport"
)

const bridgeTestToken = "0123456789abcdef0123456789abcdef"

func fakePRAForBridge(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != praglobal.Path || r.Header.Get("Authorization") != "Bearer "+bridgeTestToken {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		nowMs := time.Now().UTC().UnixMilli()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"schema": praglobal.Schema, "source": praglobal.Source, "instance_id": "bridge-test", "pid": 4242,
			"runtime_commit": strings.Repeat("a", 40), "world": "w8-lab", "node_id": "node-a", "observed_at_ms": nowMs,
			"ready": true, "config_ok": true, "startup_state": "READY", "startup_attempts": 1, "startup_error": "",
			"owner_node": "node-a", "owner_epoch": 21, "lease_term": 5, "lease_epoch": 3, "lease_sequence": 9,
			"lease_state": "LEADER", "lease_expires_at_ms": nowMs + 60000, "lease_lost_count": 0,
			"pending": 0, "redirty": 0, "unconfirmed": 0, "queue_depth": 0, "pending_bytes": 0,
			"in_flight_publishes": 0, "queued_flush_publishes": 0, "rejected_publishes": 0, "coalesced_publishes": 0,
			"last_success_ms": nowMs - 500, "last_error": "",
			"config": map[string]any{"world_data_enabled": true, "saveddata_enabled": true, "restore_fallback_enabled": false, "world_data_world": "w8-lab", "node_id": "node-a", "publish_threads": 2, "renewal_margin_ms": 1000},
			"compat": map[string]any{"saveddata_enabled": true, "strict": true, "require_saved_data": true, "check_world_data": true, "parallel_publish": true, "batch_publish": true, "lease_fast_path": true, "startup_retry": true},
		})
	}))
}

func bridgeHTTPClient(t *testing.T, caFile, certFile, keyFile string) *http.Client {
	t.Helper()
	caRaw, err := os.ReadFile(caFile)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caRaw) {
		t.Fatal("CA parse")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		t.Fatal(err)
	}
	return &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}}}
}

func bridgePostJSON(t *testing.T, client *http.Client, url string, body any, out any) int {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	respRaw, _ := io.ReadAll(resp.Body)
	if out != nil && len(respRaw) > 0 {
		if err := json.Unmarshal(respRaw, out); err != nil {
			t.Fatalf("decode status=%d body=%s: %v", resp.StatusCode, respRaw, err)
		}
	}
	return resp.StatusCode
}

func freeLoopbackAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func findNodeIdentity(t *testing.T, ready b1lab.ReadyInfo, id string) b1lab.TLSIdentityInfo {
	t.Helper()
	for _, node := range ready.Nodes {
		if node.ID == id {
			return node
		}
	}
	t.Fatalf("node identity %s not found", id)
	return b1lab.TLSIdentityInfo{}
}

// TestBridgeFullLabPath wires the real launcher (W8 authority/W6/PR A) and the
// real t210 B4 node with a local echo backend. The local PR A status endpoint is
// unit-test-only and is not B4 evidence.
func TestBridgeFullLabPath(t *testing.T) {
	pra := fakePRAForBridge(t)
	defer pra.Close()
	base := t.TempDir()
	stateDir := filepath.Join(base, "b1lab")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(stateDir, "pra.token")
	if err := os.WriteFile(tokenFile, []byte(bridgeTestToken), 0o600); err != nil {
		t.Fatal(err)
	}
	bridgeAddr := freeLoopbackAddress(t)
	launcherCfg := b1lab.Config{
		StateDir: stateDir, EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, BackendsRevision: 1,
		Control: b1lab.ControlConfig{Listen: "127.0.0.1:0"},
		Authority: b1lab.AuthorityConfig{Listen: "127.0.0.1:0", LeaseTTLMS: 30000, Units: []b1lab.UnitConfig{
			{UnitID: "U1", OwnerNode: "node-a", Players: []string{"P1"}, Backends: map[string]string{"node-a": bridgeAddr}},
		}},
		PRA:     b1lab.PRAConfig{URL: pra.URL + praglobal.Path, TokenFile: tokenFile, ExpectedWorld: "w8-lab", ExpectedCommit: strings.Repeat("a", 40), ExpectedNode: "node-a"},
		Players: []string{"P1"}, SourceCIDRs: []string{"127.0.0.0/8", "::1/128"}, AllowedProtocols: []int{777},
	}
	launcherCfgRaw, err := json.Marshal(launcherCfg)
	if err != nil {
		t.Fatal(err)
	}
	launcherCfgPath := filepath.Join(base, "launcher.json")
	if err := os.WriteFile(launcherCfgPath, launcherCfgRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	loadedLauncher, err := b1lab.LoadConfig(launcherCfgPath)
	if err != nil {
		t.Fatal(err)
	}
	launcher, err := b1lab.Start(loadedLauncher)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = launcher.Close() }()
	ready := launcher.Ready()
	frontCert := ready.Fronts[0]
	bridgeCert := ready.Bridges[0]
	nodeA := findNodeIdentity(t, ready, "node-a")

	// Local echo backend and real t210 node side.
	backendListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer backendListener.Close()
	go func() {
		for {
			conn, err := backendListener.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	bridgeIdentity := filepath.Join(base, "bridge", "identity.key")
	bridgePeer, err := LoadPeerID(bridgeIdentity)
	if err != nil {
		t.Fatal(err)
	}
	nodeIdentity := filepath.Join(base, "node", "identity.key")
	nodeTransport, err := transport.NewLibp2p(context.Background(), transport.Config{IdentityPath: nodeIdentity, ListenAddresses: []string{"/ip4/127.0.0.1/tcp/0"}})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeTransport.Close()
	nodeListen := nodeTransport.ListenAddresses()
	if len(nodeListen) == 0 {
		t.Fatal("node has no listen address")
	}
	nodeVerifier, err := gametunnel.LoadB4Verifier(ready.TrustFile, "", "", 1, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	nodeGate, err := gametunnel.NewB4GateClient(ready.ControlURL, ready.CAFile, nodeA.CertFile, nodeA.KeyFile, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	nodeReplay, err := gametunnel.NewB4ReplayStore(filepath.Join(base, "node", "replay.json"))
	if err != nil {
		t.Fatal(err)
	}
	b4node, err := gametunnel.NewB4Node(gametunnel.B4NodeConfig{
		NodeID: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", Backend: backendListener.Addr().String(),
		BridgeID: "bridge-1", AllowedBridgePeers: map[string]struct{}{bridgePeer: {}}, MaxConcurrent: 4,
		HeaderTimeout: 3 * time.Second, DialTimeout: 3 * time.Second, GateTimeout: 3 * time.Second,
		Verifier: nodeVerifier, Gate: nodeGate, ReplayStore: nodeReplay,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := b4node.Register(nodeTransport); err != nil {
		t.Fatal(err)
	}

	bridgeCfg := Config{
		Listen: bridgeAddr, BridgeID: "bridge-1", ControlURL: ready.ControlURL,
		CAFile: ready.CAFile, ServerCert: ready.ServerCert, ServerKey: ready.ServerKey,
		Fronts:         []FrontConfig{{ID: "front-1", CertFile: frontCert.CertFile}},
		BridgeCertFile: bridgeCert.CertFile, BridgeKeyFile: bridgeCert.KeyFile, TrustFile: ready.TrustFile,
		Nodes:        []NodeConfig{{NodeID: "node-a", PeerID: nodeTransport.NodeID(), ListenAddress: nodeListen[0], CertFile: nodeA.CertFile, KeyFile: nodeA.KeyFile}},
		IdentityFile: bridgeIdentity, ReplayStore: filepath.Join(base, "bridge", "replay.json"), AuditFile: filepath.Join(base, "bridge", "audit.jsonl"),
		EntryWorld: "w8-lab", PRAWorld: "w8-lab", EndpointTTLMS: 1000, NodeGateTimeoutMS: 3000, RevalidateTimeoutMS: 2000, TunnelOpenTimeoutMS: 5000,
	}
	bridgeCfgRaw, err := json.Marshal(bridgeCfg)
	if err != nil {
		t.Fatal(err)
	}
	bridgeCfgPath := filepath.Join(base, "bridge.json")
	if err := os.WriteFile(bridgeCfgPath, bridgeCfgRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	loadedBridge, err := LoadConfig(bridgeCfgPath)
	if err != nil {
		t.Fatal(err)
	}
	bridge, err := Start(loadedBridge)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bridge.Close() }()
	if bridge.Ready().PeerID != bridgePeer || bridge.Ready().APIURL != "https://"+bridgeAddr {
		t.Fatalf("bridge ready: %+v", bridge.Ready())
	}

	frontHTTP := bridgeHTTPClient(t, ready.CAFile, frontCert.CertFile, frontCert.KeyFile)
	admitAndRegister := func(suffix string) (bentry.AdmissionResponse, registerResponse) {
		t.Helper()
		now := time.Now().UTC()
		uuid, _ := bentry.OfflineUUID("P1")
		admitReq := bentry.AdmissionRequest{Schema: bentry.SchemaAdmissionRequest, RequestID: "admit-" + suffix, FrontID: "front-1", RequestNonce: fmt.Sprintf("%032x", now.UnixNano()), PlayerUUID: uuid, PlayerName: "P1", EntryWorld: "w8-lab", Mode: "unitized", ClientProtocol: 777, PeerIP: "127.0.0.1", IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(time.Second).UnixMilli()}
		var admitResp bentry.AdmissionResponse
		if status := bridgePostJSON(t, frontHTTP, ready.ControlURL+"/v1/entry/admit", admitReq, &admitResp); status != http.StatusOK || admitResp.Decision != "route" || admitResp.SelectionGrant == nil {
			t.Fatalf("admit %s: status=%d resp=%+v", suffix, status, admitResp)
		}
		if admitResp.BackendServer != bridgeAddr {
			t.Fatalf("admit backend %s != bridge %s", admitResp.BackendServer, bridgeAddr)
		}
		reg := registerRequest{Schema: RegisterRequestSchema, RequestID: "register-" + suffix, FrontID: "front-1", BridgeID: "bridge-1", NodeID: "node-a", PlayerUUID: uuid, SessionEpoch: admitResp.SessionEpoch, PeerIP: "127.0.0.1", Grant: *admitResp.SelectionGrant, ObservedAtMs: time.Now().UnixMilli()}
		var regResp registerResponse
		if status := bridgePostJSON(t, frontHTTP, bridge.Ready().APIURL+"/v1/bridge/register", reg, &regResp); status != http.StatusOK {
			t.Fatalf("register %s HTTP %d", suffix, status)
		}
		return admitResp, regResp
	}
	_, reg := admitAndRegister("one")
	if !reg.OK || reg.Reason != "active" || reg.Endpoint == "" || reg.ConnectionID == "" || reg.GrantID == "" || reg.ExpiresAtMs <= time.Now().UnixMilli() {
		t.Fatalf("register response: %+v", reg)
	}
	conn, err := net.DialTimeout("tcp", reg.Endpoint, 2*time.Second)
	if err != nil {
		t.Fatalf("dial one-time endpoint: %v", err)
	}
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte("hello-b4")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len("hello-b4"))
	if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "hello-b4" {
		t.Fatalf("echo via node/backend: %q err=%v", buf, err)
	}
	_ = conn.Close()
	if _, err := net.DialTimeout("tcp", reg.Endpoint, 300*time.Millisecond); err == nil {
		t.Fatal("one-time endpoint accepted a second connection")
	}

	// Replaying the same grant must be rejected by the bridge durable consume.
	now := time.Now().UTC()
	uuid, _ := bentry.OfflineUUID("P1")
	admitReq := bentry.AdmissionRequest{Schema: bentry.SchemaAdmissionRequest, RequestID: "admit-replay", FrontID: "front-1", RequestNonce: fmt.Sprintf("%032x", now.UnixNano()), PlayerUUID: uuid, PlayerName: "P1", EntryWorld: "w8-lab", Mode: "unitized", ClientProtocol: 777, PeerIP: "127.0.0.1", IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(time.Second).UnixMilli()}
	var admit2 bentry.AdmissionResponse
	if status := bridgePostJSON(t, frontHTTP, ready.ControlURL+"/v1/entry/admit", admitReq, &admit2); status != http.StatusOK || admit2.SelectionGrant == nil {
		t.Fatalf("admit replay: status=%d resp=%+v", status, admit2)
	}
	reg2 := registerRequest{Schema: RegisterRequestSchema, RequestID: "register-replay-1", FrontID: "front-1", BridgeID: "bridge-1", NodeID: "node-a", PlayerUUID: uuid, SessionEpoch: admit2.SessionEpoch, PeerIP: "127.0.0.1", Grant: *admit2.SelectionGrant, ObservedAtMs: time.Now().UnixMilli()}
	var regResp2 registerResponse
	if status := bridgePostJSON(t, frontHTTP, bridge.Ready().APIURL+"/v1/bridge/register", reg2, &regResp2); status != http.StatusOK || !regResp2.OK {
		t.Fatalf("first replay register: status=%d resp=%+v", status, regResp2)
	}
	reg2.RequestID = "register-replay-2"
	var regRespReplay registerResponse
	if status := bridgePostJSON(t, frontHTTP, bridge.Ready().APIURL+"/v1/bridge/register", reg2, &regRespReplay); status != http.StatusOK || regRespReplay.OK || regRespReplay.Reason != "grant_replay" {
		t.Fatalf("replay register: status=%d resp=%+v", status, regRespReplay)
	}

	// Bad grant signature must be rejected without opening NodeGate/M4.
	now = time.Now().UTC()
	admitReq = bentry.AdmissionRequest{Schema: bentry.SchemaAdmissionRequest, RequestID: "admit-bad", FrontID: "front-1", RequestNonce: fmt.Sprintf("%032x", now.UnixNano()), PlayerUUID: uuid, PlayerName: "P1", EntryWorld: "w8-lab", Mode: "unitized", ClientProtocol: 777, PeerIP: "127.0.0.1", IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(time.Second).UnixMilli()}
	var admitBad bentry.AdmissionResponse
	if status := bridgePostJSON(t, frontHTTP, ready.ControlURL+"/v1/entry/admit", admitReq, &admitBad); status != http.StatusOK || admitBad.SelectionGrant == nil {
		t.Fatalf("admit bad: status=%d resp=%+v", status, admitBad)
	}
	badGrant := *admitBad.SelectionGrant
	badGrant.SignatureB64 = "AAAA"
	regBad := registerRequest{Schema: RegisterRequestSchema, RequestID: "register-bad", FrontID: "front-1", BridgeID: "bridge-1", NodeID: "node-a", PlayerUUID: uuid, SessionEpoch: admitBad.SessionEpoch, PeerIP: "127.0.0.1", Grant: badGrant, ObservedAtMs: time.Now().UnixMilli()}
	var regBadResp registerResponse
	if status := bridgePostJSON(t, frontHTTP, bridge.Ready().APIURL+"/v1/bridge/register", regBad, &regBadResp); status != http.StatusOK || regBadResp.OK || regBadResp.Reason != "grant_signature" {
		t.Fatalf("bad signature register: status=%d resp=%+v", status, regBadResp)
	}

	// An unused one-time endpoint must expire and refuse connections; a CA-signed
	// cert that is not in the front allowlist must be rejected at the mTLS API.
	time.Sleep(1200 * time.Millisecond)
	if c, err := net.DialTimeout("tcp", regResp2.Endpoint, 300*time.Millisecond); err == nil {
		_ = c.Close()
		t.Fatal("expired one-time endpoint accepted a connection")
	}
	rogueHTTP := bridgeHTTPClient(t, ready.CAFile, ready.RogueCert, ready.RogueKey)
	var rogueResp map[string]any
	if status := bridgePostJSON(t, rogueHTTP, bridge.Ready().APIURL+"/v1/bridge/register", map[string]any{"schema": RegisterRequestSchema}, &rogueResp); status != http.StatusForbidden {
		t.Fatalf("rogue front status=%d body=%+v (want 403)", status, rogueResp)
	}
}
func TestBridgeIndependentGrantRouteGateValidators(t *testing.T) {
	now := time.Now().UTC()
	nowMs := now.UnixMilli()
	hex32 := strings.Repeat("a", 32)
	grant := bentry.GrantPayload{GrantID: hex32, PlayerUUID: "99f7b67d-ff4a-3921-ab18-55d7abaafc82", EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, Mode: bentry.ModeUnitized, OwnerNode: "node-a", UnitID: "U1", BackendServer: "127.0.0.1:18201", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, SessionEpoch: 1, IngressEndpointID: "front-1", Nonce: hex32, ControlEpoch: hex32, Revision: 1, GlobalAnchor: bentry.GlobalAnchor{OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: nowMs + 60000}, IssuedAtMs: nowMs - 1000, ExpiresAtMs: nowMs + 4000}
	rv := bentry.RouteViewPayload{PlayerUUID: grant.PlayerUUID, EntryWorld: grant.EntryWorld, PRAWorld: grant.PRAWorld, MappingRevision: 1, Mode: bentry.ModeUnitized, ControlEpoch: grant.ControlEpoch, Revision: 2, ObservedAtMs: nowMs, TTLMs: 2000, OwnerNode: "node-a", UnitID: "U1", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, SessionEpoch: 1, SessionState: "ACTIVE", SessionOwnerNode: "node-a", NodeReady: true, PRAReady: true, PRAObservedAtMs: nowMs - 500, PRALastSuccessMs: nowMs - 500, BackendServer: grant.BackendServer, GlobalAnchor: grant.GlobalAnchor}
	ng := bentry.NodeGatePayload{GateID: hex32, NodeID: "node-a", BridgeID: "bridge-1", ConnectionID: hex32, GrantID: grant.GrantID, GrantNonceHash: bentry.GrantNonceHash(grant.Nonce), PlayerUUID: grant.PlayerUUID, EntryWorld: grant.EntryWorld, PRAWorld: grant.PRAWorld, MappingRevision: 1, Mode: bentry.ModeUnitized, ControlEpoch: grant.ControlEpoch, Revision: 3, ObservedAtMs: nowMs, OwnerNode: "node-a", UnitID: "U1", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, SessionEpoch: 1, SessionState: "ACTIVE", SessionOwnerNode: "node-a", GlobalAnchor: grant.GlobalAnchor, NodeReady: true, PRAReady: true, PRAObservedAtMs: nowMs - 500, PRALastSuccessMs: nowMs - 500, BackendServer: grant.BackendServer, IssuedAtMs: nowMs, ExpiresAtMs: nowMs + 3000}
	if !validBridgeGrant(grant, nowMs) || !validBridgeRoute(grant, rv, nowMs) || !validBridgeGate(grant, rv, ng, nowMs) {
		t.Fatal("valid baseline payloads rejected")
	}
	bad := ng
	bad.SessionState = "NONE"
	if validBridgeGate(grant, rv, bad, nowMs) {
		t.Fatal("inactive session accepted")
	}
	bad = ng
	bad.Revision = grant.Revision
	if validBridgeGate(grant, rv, bad, nowMs) {
		t.Fatal("stale gate revision accepted")
	}
	bad = ng
	bad.PRALastSuccessMs = nowMs - bentry.MaxLastSuccessAge.Milliseconds() - 1
	if validBridgeGate(grant, rv, bad, nowMs) {
		t.Fatal("stale PRA last_success accepted")
	}
	bad = ng
	bad.PRAObservedAtMs = nowMs + bentry.MaxClockSkew.Milliseconds() + 1
	if validBridgeGate(grant, rv, bad, nowMs) {
		t.Fatal("future PRA observed accepted")
	}
	bad = ng
	bad.SessionOwnerNode = "node-x"
	if validBridgeGate(grant, rv, bad, nowMs) {
		t.Fatal("wrong session owner accepted")
	}
	badRV := rv
	badRV.PRALastSuccessMs = nowMs - bentry.MaxLastSuccessAge.Milliseconds() - 1
	if validBridgeRoute(grant, badRV, nowMs) {
		t.Fatal("stale route PRA accepted")
	}
	badRV = rv
	badRV.SessionState = "NONE"
	if validBridgeRoute(grant, badRV, nowMs) {
		t.Fatal("inactive route session accepted")
	}
	badGrant := grant
	badGrant.ExpiresAtMs = badGrant.IssuedAtMs + bentry.MaxGrantTTL.Milliseconds() + 1
	if validBridgeGrant(badGrant, nowMs) {
		t.Fatal("oversized grant TTL accepted")
	}
	c := &Config{EndpointTTLMS: 1000}
	if ttl := endpointTTL(c, now, nowMs+100, nowMs+2000, nowMs+3000); ttl != 100*time.Millisecond {
		t.Fatalf("fresh endpoint ttl=%v want 100ms", ttl)
	}
	if ttl := endpointTTL(c, now.Add(-500*time.Millisecond), nowMs+100, nowMs+2000, nowMs+3000); ttl != 600*time.Millisecond {
		t.Fatalf("stale reference TTL=%v (expected stale-time effect)", ttl)
	}
}

func TestBridgePathGuardAndAtomicReady(t *testing.T) {
	base := t.TempDir()
	if _, err := resolveLabPath(base, "/home/wuyi/nas-chishi/t218-evil", "audit_file"); err == nil {
		t.Fatal("outside lab path accepted")
	}
	link := filepath.Join(base, "escape")
	if err := os.Symlink("/home/wuyi/nas-chishi", link); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveLabPath(base, link, "audit_file"); err == nil {
		t.Fatal("symlink escape accepted")
	}
	normal, err := resolveLabPath(base, filepath.Join(base, "nested", "ready.json"), "ready_file")
	if err != nil {
		t.Fatalf("normal temp path rejected: %v", err)
	}
	if err := writeAtomic0600(normal, []byte("ok")); err != nil {
		t.Fatalf("atomic write: %v", err)
	}
	info, err := os.Lstat(normal)
	if err != nil || info.Mode().Perm() != 0o600 || info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("ready file mode=%v err=%v", info, err)
	}
	badReady := filepath.Join(base, "ready-symlink.json")
	if err := os.Symlink("/home/wuyi/nas-chishi/t218-evil-ready", badReady); err != nil {
		t.Fatal(err)
	}
	if err := writeAtomic0600(badReady, []byte("no")); err == nil {
		t.Fatal("atomic ready write followed/replaced a symlink")
	}
}
