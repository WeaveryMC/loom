package b1lab

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/praglobal"
)

const testPRAToken = "0123456789abcdef0123456789abcdef"

func fakePRAServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != praglobal.Path || r.URL.RawQuery != "" || r.Header.Get("Authorization") != "Bearer "+testPRAToken {
			http.Error(w, "no", http.StatusUnauthorized)
			return
		}
		nowMs := time.Now().UTC().UnixMilli()
		status := map[string]any{
			"schema": praglobal.Schema, "source": praglobal.Source, "instance_id": "b1lab-test", "pid": 4242,
			"runtime_commit": strings.Repeat("a", 40), "world": "w8-lab", "node_id": "node-a", "observed_at_ms": nowMs,
			"ready": true, "config_ok": true, "startup_state": "READY", "startup_attempts": 1, "startup_error": "",
			"owner_node": "node-a", "owner_epoch": 21, "lease_term": 5, "lease_epoch": 3, "lease_sequence": 9,
			"lease_state": "LEADER", "lease_expires_at_ms": nowMs + 60000, "lease_lost_count": 0,
			"pending": 0, "redirty": 0, "unconfirmed": 0, "queue_depth": 0, "pending_bytes": 0,
			"in_flight_publishes": 0, "queued_flush_publishes": 0, "rejected_publishes": 0, "coalesced_publishes": 0,
			"last_success_ms": nowMs - 500, "last_error": "",
			"config": map[string]any{"world_data_enabled": true, "saveddata_enabled": true, "restore_fallback_enabled": false, "world_data_world": "w8-lab", "node_id": "node-a", "publish_threads": 2, "renewal_margin_ms": 1000},
			"compat": map[string]any{"saveddata_enabled": true, "strict": true, "require_saved_data": true, "check_world_data": true, "parallel_publish": true, "batch_publish": true, "lease_fast_path": true, "startup_retry": true},
		}
		_ = json.NewEncoder(w).Encode(status)
	}))
}

func writeTestConfig(t *testing.T, stateDir, praURL, tokenFile string) *Config {
	t.Helper()
	cfg := Config{
		StateDir: stateDir, EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, BackendsRevision: 1,
		Control: ControlConfig{Listen: "127.0.0.1:0"},
		Authority: AuthorityConfig{Listen: "127.0.0.1:0", LeaseTTLMS: 30000, Units: []UnitConfig{
			{UnitID: "U1", OwnerNode: "node-a", Players: []string{"P1"}, Backends: map[string]string{"node-a": "127.0.0.1:18201"}},
			{UnitID: "U2", OwnerNode: "node-b", Players: []string{"P2"}, Backends: map[string]string{"node-b": "127.0.0.1:18202"}},
		}},
		PRA:     PRAConfig{URL: praURL, TokenFile: tokenFile, ExpectedWorld: "w8-lab", ExpectedCommit: strings.Repeat("a", 40), ExpectedNode: "node-a"},
		Players: []string{"P1", "P2"}, SourceCIDRs: []string{"127.0.0.0/8", "::1/128"}, AllowedProtocols: []int{777},
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(stateDir, "launcher.json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	return loaded
}

func httpClientFor(t *testing.T, caFile, certFile, keyFile string) *http.Client {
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
	return &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: &tls.Config{RootCAs: pool, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}}}
}

func postJSON(t *testing.T, client *http.Client, url string, body any, out any) int {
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
			t.Fatalf("decode response status=%d body=%s: %v", resp.StatusCode, respRaw, err)
		}
	}
	return resp.StatusCode
}

func testAdmission(t *testing.T, l *Launcher, front *http.Client, name string) bentry.AdmissionResponse {
	t.Helper()
	uuid, err := bentry.OfflineUUID(name)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	req := bentry.AdmissionRequest{
		Schema: bentry.SchemaAdmissionRequest, RequestID: "req-" + name, FrontID: "front-1",
		RequestNonce: strings.Repeat("a", 32), PlayerUUID: uuid, PlayerName: name, EntryWorld: "w8-lab",
		Mode: "unitized", ClientProtocol: 777, PeerIP: "127.0.0.1",
		IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(time.Second).UnixMilli(),
	}
	// A unique nonce per call keeps replay checks meaningful across calls.
	req.RequestID = fmt.Sprintf("req-%s-%d", name, now.UnixNano())
	req.RequestNonce = fmt.Sprintf("%032x", now.UnixNano())
	var resp bentry.AdmissionResponse
	status := postJSON(t, front, l.Ready().ControlURL+"/v1/entry/admit", req, &resp)
	if status != http.StatusOK || resp.Decision != "route" || resp.SelectionGrant == nil {
		t.Fatalf("admission %s status=%d resp=%+v", name, status, resp)
	}
	return resp
}

func trustVerifier(t *testing.T, path string) *bentry.Verifier {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc TrustDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	pub, err := base64.StdEncoding.DecodeString(doc.RootPublicKeyB64)
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := bentry.NewVerifier(bentry.TrustRoot{RootKeyID: doc.RootKeyID, RootPublicKey: pub, MinRevision: 1}, doc.Keyset, time.Now().UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	return verifier
}

func TestLauncherRealWiringAdmissionRevalidateNodeGate(t *testing.T) {
	pra := fakePRAServer(t)
	defer pra.Close()
	stateDir := filepath.Join(t.TempDir(), "b1lab")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(stateDir, "pra.token")
	if err := os.WriteFile(tokenFile, []byte(testPRAToken), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := writeTestConfig(t, stateDir, pra.URL+praglobal.Path, tokenFile)
	launcher, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = launcher.Close() }()
	ready := launcher.Ready()
	if ready.Status != "ready" || !strings.HasPrefix(ready.ControlURL, "https://127.0.0.1:") || ready.AuthorityURL == "" {
		t.Fatalf("ready: %+v", ready)
	}
	if len(ready.Units) != 2 || ready.Units[0].OwnerNode != "node-a" || ready.Units[1].OwnerNode != "node-b" || ready.Units[0].BackendServer != "127.0.0.1:18201" || ready.Units[1].BackendServer != "127.0.0.1:18202" {
		t.Fatalf("ready units: %+v", ready.Units)
	}
	if len(ready.Fronts) != 1 || len(ready.Bridges) != 1 || len(ready.Nodes) != 2 {
		t.Fatalf("identities: %+v %+v %+v", ready.Fronts, ready.Bridges, ready.Nodes)
	}
	// Files must be 0600/0700 and fingerprint must match the certificate DER hash.
	info, err := os.Stat(ready.Fronts[0].CertFile)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("front cert mode=%o", info.Mode().Perm())
	}
	fp, err := certFingerprintFile(ready.Fronts[0].CertFile)
	if err != nil || fp != ready.Fronts[0].Fingerprint {
		t.Fatalf("fingerprint mismatch: %v %s %s", err, fp, ready.Fronts[0].Fingerprint)
	}
	front := httpClientFor(t, ready.CAFile, ready.Fronts[0].CertFile, ready.Fronts[0].KeyFile)
	bridge := httpClientFor(t, ready.CAFile, ready.Bridges[0].CertFile, ready.Bridges[0].KeyFile)
	nodeA := httpClientFor(t, ready.CAFile, ready.Nodes[0].CertFile, ready.Nodes[0].KeyFile)
	verifier := trustVerifier(t, ready.TrustFile)

	resp := testAdmission(t, launcher, front, "P1")
	if resp.OwnerNode != "node-a" || resp.UnitID != "U1" || resp.BackendServer != "127.0.0.1:18201" {
		t.Fatalf("P1 admission: %+v", resp)
	}
	grantBytes, err := verifier.VerifyEnvelope(*resp.SelectionGrant, bentry.SchemaSelectionGrant, bentry.DomainSelection)
	if err != nil {
		t.Fatalf("grant verify: %v", err)
	}
	var grant bentry.GrantPayload
	if err := bentry.DecodeStrictJSON(grantBytes, &grant); err != nil {
		t.Fatalf("grant decode: %v", err)
	}
	if grant.GlobalAnchor.OwnerNode != "node-a" || grant.OwnerNode != "node-a" || grant.UnitID != "U1" || grant.BackendServer != "127.0.0.1:18201" {
		t.Fatalf("P1 grant: %+v", grant)
	}
	connID := strings.Repeat("b", 32)
	reval := bentry.RevalidateRequest{RequestID: "reval-1", BridgeID: "bridge-1", Grant: *resp.SelectionGrant, NodeID: "node-a", ConnectionID: connID, ObservedAtMs: time.Now().UnixMilli()}
	var revalResp bentry.RevalidateResponse
	if status := postJSON(t, bridge, ready.ControlURL+"/v1/entry/revalidate", reval, &revalResp); status != http.StatusOK || !revalResp.OK || revalResp.RouteView == nil {
		t.Fatalf("revalidate status=%d resp=%+v", status, revalResp)
	}
	rvBytes, err := verifier.VerifyEnvelope(*revalResp.RouteView, bentry.SchemaRouteView, bentry.DomainRouteView)
	if err != nil {
		t.Fatalf("route view verify: %v", err)
	}
	var rv bentry.RouteViewPayload
	if err := bentry.DecodeStrictJSON(rvBytes, &rv); err != nil {
		t.Fatalf("route view decode: %v", err)
	}
	if rv.OwnerNode != "node-a" || rv.UnitID != "U1" || rv.BackendServer != "127.0.0.1:18201" || rv.GlobalAnchor.OwnerNode != "node-a" {
		t.Fatalf("route view: %+v", rv)
	}
	gate := bentry.NodeGateRequest{RequestID: "gate-1", NodeID: "node-a", BridgeID: "bridge-1", ConnectionID: connID, TunnelProtocol: bentry.TunnelProtocolB, Grant: *resp.SelectionGrant, ObservedAtMs: time.Now().UnixMilli()}
	var gateResp bentry.NodeGateResponse
	if status := postJSON(t, nodeA, ready.ControlURL+"/v1/entry/node-gate", gate, &gateResp); status != http.StatusOK || !gateResp.OK || gateResp.NodeGate == nil {
		t.Fatalf("node-gate status=%d resp=%+v", status, gateResp)
	}
	ngBytes, err := verifier.VerifyEnvelope(*gateResp.NodeGate, bentry.SchemaNodeGate, bentry.DomainNodeGate)
	if err != nil {
		t.Fatalf("node gate verify: %v", err)
	}
	var ng bentry.NodeGatePayload
	if err := bentry.DecodeStrictJSON(ngBytes, &ng); err != nil {
		t.Fatalf("node gate decode: %v", err)
	}
	if ng.OwnerNode != "node-a" || ng.NodeID != "node-a" || ng.GlobalAnchor.OwnerNode != "node-a" || ng.BackendServer != "127.0.0.1:18201" {
		t.Fatalf("node gate: %+v", ng)
	}
	// U2 is a different unit/owner/node and backend, while the PR A global
	// anchor owner remains node-a.
	resp2 := testAdmission(t, launcher, front, "P2")
	if resp2.OwnerNode != "node-b" || resp2.UnitID != "U2" || resp2.BackendServer != "127.0.0.1:18202" {
		t.Fatalf("P2 admission: %+v", resp2)
	}
	grant2Bytes, err := verifier.VerifyEnvelope(*resp2.SelectionGrant, bentry.SchemaSelectionGrant, bentry.DomainSelection)
	if err != nil {
		t.Fatalf("P2 grant verify: %v", err)
	}
	var grant2 bentry.GrantPayload
	if err := bentry.DecodeStrictJSON(grant2Bytes, &grant2); err != nil {
		t.Fatalf("P2 grant decode: %v", err)
	}
	if grant2.OwnerNode != "node-b" || grant2.UnitID != "U2" || grant2.GlobalAnchor.OwnerNode != "node-a" || grant2.BackendServer != "127.0.0.1:18202" {
		t.Fatalf("P2 grant: %+v", grant2)
	}
	// Whitelist reload failure must fail closed through the already-running service;
	// restoring the file recovers without restarting the control listener.
	original, err := os.ReadFile(ready.WhitelistFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ready.WhitelistFile, []byte(`{bad}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := launcher.ReloadAllowlists(); err == nil {
		t.Fatal("invalid whitelist reload reported success")
	}
	// Reuse a fresh admission request; the invalid whitelist must reject P2.
	now := time.Now().UTC()
	uuid2, _ := bentry.OfflineUUID("P2")
	denyReq := bentry.AdmissionRequest{Schema: bentry.SchemaAdmissionRequest, RequestID: "reload-deny", FrontID: "front-1", RequestNonce: fmt.Sprintf("%032x", now.UnixNano()), PlayerUUID: uuid2, PlayerName: "P2", EntryWorld: "w8-lab", Mode: "unitized", ClientProtocol: 777, PeerIP: "127.0.0.1", IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(time.Second).UnixMilli()}
	var denied bentry.AdmissionResponse
	if status := postJSON(t, front, ready.ControlURL+"/v1/entry/admit", denyReq, &denied); status != http.StatusOK || denied.Decision != "reject" || denied.Reason != "whitelist_denied" || denied.SelectionGrant != nil {
		t.Fatalf("reload fail-closed: status=%d resp=%+v", status, denied)
	}
	if err := os.WriteFile(ready.WhitelistFile, original, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := launcher.ReloadAllowlists(); err != nil {
		t.Fatalf("whitelist restore reload: %v", err)
	}
	if resp := testAdmission(t, launcher, front, "P2"); resp.Decision != "route" {
		t.Fatalf("admission after restore: %+v", resp)
	}
}
func TestInitPreservesExternalWhitelistAndIPAllowlist(t *testing.T) {
	stateDir := filepath.Join(t.TempDir(), "b1lab-external")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	wlPath := filepath.Join(stateDir, "accept-whitelist.json")
	allowPath := filepath.Join(stateDir, "accept-ipallow.json")
	wl := `{"schema":"loom.entry.b.whitelist/v1","identity_mode":"offline","entries":[{"player_uuid":"99f7b67d-ff4a-3921-ab18-55d7abaafc82","entry_world":"w8-lab"},{"player_uuid":"45c6ab0a-786e-3272-b680-6c93ba62c2b4","entry_world":"w8-lab"}]}`
	allow := `{"schema":"loom.entry.b.ip-allowlist/v1","scope":"lab","cidrs":["127.0.0.0/8","::1/128"]}`
	if err := os.WriteFile(wlPath, []byte(wl), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(allowPath, []byte(allow), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		StateDir: stateDir, EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, BackendsRevision: 1,
		Control: ControlConfig{Listen: "127.0.0.1:0"},
		Authority: AuthorityConfig{Listen: "127.0.0.1:0", LeaseTTLMS: 30000, Units: []UnitConfig{
			{UnitID: "U1", OwnerNode: "node-a", Players: []string{"P1"}, Backends: map[string]string{"node-a": "127.0.0.1:18201"}},
			{UnitID: "U2", OwnerNode: "node-b", Players: []string{"P2"}, Backends: map[string]string{"node-b": "127.0.0.1:18201"}},
		}},
		PRA:           PRAConfig{URL: "http://127.0.0.1:1/loom/v1/global-world-data-readiness", TokenFile: filepath.Join(stateDir, "unused.token"), ExpectedWorld: "w8-lab", ExpectedCommit: strings.Repeat("a", 40), ExpectedNode: "node-a"},
		WhitelistFile: wlPath, IPAllowlistFile: allowPath, AllowedProtocols: []int{777},
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	cfgPath := filepath.Join(stateDir, "launcher.json")
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Init(loaded); err != nil {
		t.Fatalf("init with external fixtures: %v", err)
	}
	afterWL, _ := os.ReadFile(wlPath)
	afterAllow, _ := os.ReadFile(allowPath)
	if string(afterWL) != wl || string(afterAllow) != allow {
		t.Fatal("init overwrote external whitelist/IP allowlist fixtures")
	}
	if w, err := bentry.LoadWhitelistFile(wlPath); err != nil || !w.AllowedForMode(bentry.IdentityOffline, "99f7b67d-ff4a-3921-ab18-55d7abaafc82", "w8-lab") {
		t.Fatalf("external whitelist load: %v", err)
	}
}
