package b1lab

import (
	"bytes"
	"context"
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
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/w8lab"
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

	// Rogue client certificates are signed by the lab CA but are not in any role
	// allowlist and must be rejected at the control boundary.
	rogue := httpClientFor(t, ready.CAFile, ready.RogueCert, ready.RogueKey)
	rogueResp := bentry.AdmissionResponse{}
	if status := postJSON(t, rogue, ready.ControlURL+"/v1/entry/admit", admissionRequestFor("P2"), &rogueResp); status != http.StatusForbidden {
		t.Fatalf("rogue client status=%d resp=%+v (want 403)", status, rogueResp)
	}

	// Wrong ALPN and TLS 1.2 clients must fail the handshake/HTTP/2 requirement.
	assertTransportRejected := func(label string, mutate func(*tls.Config)) {
		t.Helper()
		client := httpClientFor(t, ready.CAFile, ready.Fronts[0].CertFile, ready.Fronts[0].KeyFile)
		tr := client.Transport.(*http.Transport)
		tr.ForceAttemptHTTP2 = false
		mutate(tr.TLSClientConfig)
		raw, _ := json.Marshal(admissionRequestFor("P2"))
		req, _ := http.NewRequest(http.MethodPost, ready.ControlURL+"/v1/entry/admit", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err == nil {
			defer resp.Body.Close()
			if resp.StatusCode == http.StatusOK || (label == "wrong ALPN http/1.1" && resp.StatusCode != http.StatusBadRequest) {
				t.Fatalf("%s unexpectedly accepted with HTTP %d", label, resp.StatusCode)
			}
		}
	}
	assertTransportRejected("wrong ALPN http/1.1", func(c *tls.Config) { c.NextProtos = []string{"http/1.1"} })
	assertTransportRejected("TLS 1.2", func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12; c.MinVersion = tls.VersionTLS12 })

	// Authoritative mode legacy must fail closed immediately (file read per request).
	modeOriginal, err := os.ReadFile(ready.ModeFile)
	if err != nil {
		t.Fatal(err)
	}
	legacy := defaultModeDocument("w8-lab")
	legacy.Authority.Mode = "legacy"
	legacy.Marker.Mode = "legacy"
	legacyRaw, _ := json.MarshalIndent(legacy, "", "  ")
	if err := os.WriteFile(ready.ModeFile, legacyRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	var modeDenied bentry.AdmissionResponse
	if status := postJSON(t, front, ready.ControlURL+"/v1/entry/admit", admissionRequestFor("P2"), &modeDenied); status != http.StatusOK || modeDenied.Decision != "reject" || modeDenied.Reason != "mode_mismatch" || modeDenied.SelectionGrant != nil {
		t.Fatalf("mode legacy fail-closed: status=%d resp=%+v", status, modeDenied)
	}
	if err := os.WriteFile(ready.ModeFile, modeOriginal, 0o600); err != nil {
		t.Fatal(err)
	}
	if resp := testAdmission(t, launcher, front, "P2"); resp.Decision != "route" {
		t.Fatalf("admission after mode restore: %+v", resp)
	}

	// Lab source-CIDR deny (10/8 only) rejects 127.0.0.1; reloading an allow
	// list recovers without restart.
	ipOriginal, err := os.ReadFile(ready.IPAllowlistFile)
	if err != nil {
		t.Fatal(err)
	}
	denyIP := []byte(`{"schema":"loom.entry.b.ip-allowlist/v1","scope":"lab","cidrs":["10.0.0.0/8"]}`)
	if err := os.WriteFile(ready.IPAllowlistFile, denyIP, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := launcher.ReloadAllowlists(); err != nil {
		t.Fatalf("IP allowlist reload: %v", err)
	}
	var ipDenied bentry.AdmissionResponse
	if status := postJSON(t, front, ready.ControlURL+"/v1/entry/admit", admissionRequestFor("P2"), &ipDenied); status != http.StatusOK || ipDenied.Decision != "reject" || ipDenied.Reason != "source_ip_denied" || ipDenied.SelectionGrant != nil {
		t.Fatalf("IP deny fail-closed: status=%d resp=%+v", status, ipDenied)
	}
	if err := os.WriteFile(ready.IPAllowlistFile, ipOriginal, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := launcher.ReloadAllowlists(); err != nil {
		t.Fatalf("IP restore reload: %v", err)
	}
	if resp := testAdmission(t, launcher, front, "P2"); resp.Decision != "route" {
		t.Fatalf("admission after IP restore: %+v", resp)
	}
}

func admissionRequestFor(name string) bentry.AdmissionRequest {
	now := time.Now().UTC()
	uuid, _ := bentry.OfflineUUID(name)
	return bentry.AdmissionRequest{
		Schema: bentry.SchemaAdmissionRequest, RequestID: fmt.Sprintf("req-%s-%d", name, now.UnixNano()),
		FrontID: "front-1", RequestNonce: fmt.Sprintf("%032x", now.UnixNano()), PlayerUUID: uuid, PlayerName: name,
		EntryWorld: "w8-lab", Mode: "unitized", ClientProtocol: 777, PeerIP: "127.0.0.1",
		IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(time.Second).UnixMilli(),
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
func baseTestConfig(stateDir, praURL, tokenFile string) Config {
	return Config{
		StateDir: stateDir, EntryWorld: "w8-lab", PRAWorld: "w8-lab", MappingRevision: 1, BackendsRevision: 1,
		Control: ControlConfig{Listen: "127.0.0.1:0"},
		Authority: AuthorityConfig{Listen: "127.0.0.1:0", LeaseTTLMS: 30000, Units: []UnitConfig{
			{UnitID: "U1", OwnerNode: "node-a", Players: []string{"P1"}, Backends: map[string]string{"node-a": "127.0.0.1:18201"}},
			{UnitID: "U2", OwnerNode: "node-b", Players: []string{"P2"}, Backends: map[string]string{"node-b": "127.0.0.1:18202"}},
		}},
		PRA:     PRAConfig{URL: praURL, TokenFile: tokenFile, ExpectedWorld: "w8-lab", ExpectedCommit: strings.Repeat("a", 40), ExpectedNode: "node-a"},
		Players: []string{"P1", "P2"}, SourceCIDRs: []string{"127.0.0.0/8", "::1/128"}, AllowedProtocols: []int{777},
	}
}

func writeAndLoadConfig(t *testing.T, path string, cfg Config) (*Config, error) {
	t.Helper()
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return LoadConfig(path)
}

func TestLauncherPathNo25565PinsAndPermissions(t *testing.T) {
	base := t.TempDir()
	stateDir := filepath.Join(base, "state")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(stateDir, "pra.token")
	if err := os.WriteFile(tokenFile, []byte(testPRAToken), 0o600); err != nil {
		t.Fatal(err)
	}
	pra := fakePRAServer(t)
	defer pra.Close()
	praURL := pra.URL + praglobal.Path

	// Writable paths outside the lab/temp roots are rejected, including via symlink.
	cfg := baseTestConfig(stateDir, praURL, tokenFile)
	cfg.AuditFile = "/home/wuyi/nas-chishi/t213-evil-audit.jsonl"
	if _, err := writeAndLoadConfig(t, filepath.Join(base, "bad-audit.json"), cfg); err == nil {
		t.Fatal("outside audit_file was accepted")
	}
	cfg = baseTestConfig(stateDir, praURL, tokenFile)
	cfg.SigningFile = "/home/wuyi/nas-chishi/t213-evil-signing.json"
	if _, err := writeAndLoadConfig(t, filepath.Join(base, "bad-signing.json"), cfg); err == nil {
		t.Fatal("outside signing_file was accepted")
	}
	linkDir := filepath.Join(base, "state-link")
	if err := os.Symlink("/home/wuyi/nas-chishi", linkDir); err != nil {
		t.Fatal(err)
	}
	cfg = baseTestConfig(linkDir, praURL, tokenFile)
	if _, err := writeAndLoadConfig(t, filepath.Join(base, "bad-symlink.json"), cfg); err == nil {
		t.Fatal("state_dir symlink outside lab root was accepted")
	}

	// A bridge entry on 25565 is forbidden even though it is loopback.
	cfg = baseTestConfig(stateDir, praURL, tokenFile)
	cfg.Authority.Units[0].Backends["node-a"] = "127.0.0.1:25565"
	if _, err := writeAndLoadConfig(t, filepath.Join(base, "bad-25565.json"), cfg); err == nil {
		t.Fatal("bridge entry on 25565 was accepted")
	}

	valid := baseTestConfig(stateDir, praURL, tokenFile)
	loaded, err := writeAndLoadConfig(t, filepath.Join(base, "valid.json"), valid)
	if err != nil {
		t.Fatal(err)
	}
	paths, err := loaded.resolved()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Init(loaded); err != nil {
		t.Fatalf("valid init: %v", err)
	}
	// Seed and private keys must be regular non-symlink 0600 files.
	if err := os.Chmod(paths.SeedFile, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Init(loaded); err == nil {
		t.Fatal("seed with 0644 was accepted")
	}
	if err := os.Chmod(paths.SeedFile, 0o600); err != nil {
		t.Fatal(err)
	}
	frontKey := paths.TLS.Fronts[0].KeyFile
	if err := os.Chmod(frontKey, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Init(loaded); err == nil {
		t.Fatal("client key with 0644 was accepted")
	}
	if err := os.Chmod(frontKey, 0o600); err != nil {
		t.Fatal(err)
	}
	// Optional fixture SHA pins must match byte-for-byte.
	loaded.WhitelistSHA256 = strings.Repeat("0", 64)
	if _, err := Init(loaded); err == nil {
		t.Fatal("whitelist SHA pin mismatch was accepted")
	}
	loaded.WhitelistSHA256 = ""
	if _, err := Init(loaded); err != nil {
		t.Fatalf("init after pin reset: %v", err)
	}
}

func TestLauncherRejectsUnlistedObservedOwner(t *testing.T) {
	pra := fakePRAServer(t)
	defer pra.Close()
	base := t.TempDir()
	stateDir := filepath.Join(base, "b1lab")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(stateDir, "pra.token")
	if err := os.WriteFile(tokenFile, []byte(testPRAToken), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := baseTestConfig(stateDir, pra.URL+praglobal.Path, tokenFile)
	loaded, err := writeAndLoadConfig(t, filepath.Join(base, "launcher.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := Start(loaded)
	if err != nil {
		t.Fatal(err)
	}
	ready := first.Ready()
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	// Restart with an explicit TLS node allowlist containing only node-a; U2 is
	// owned by node-b, so startup must refuse rather than report READY.
	explicit := baseTestConfig(stateDir, pra.URL+praglobal.Path, tokenFile)
	explicit.TLS = TLSConfig{
		CAFile: ready.CAFile, ServerCert: ready.ServerCert, ServerKey: ready.ServerKey,
		Fronts:  []TLSIdentityConfig{{ID: ready.Fronts[0].ID, CertFile: ready.Fronts[0].CertFile, KeyFile: ready.Fronts[0].KeyFile}},
		Bridges: []TLSIdentityConfig{{ID: ready.Bridges[0].ID, CertFile: ready.Bridges[0].CertFile, KeyFile: ready.Bridges[0].KeyFile}},
		Nodes:   []TLSIdentityConfig{{ID: "node-a", CertFile: ready.Nodes[0].CertFile, KeyFile: ready.Nodes[0].KeyFile}},
	}
	loaded2, err := writeAndLoadConfig(t, filepath.Join(base, "explicit.json"), explicit)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Start(loaded2); err == nil || !strings.Contains(err.Error(), "not in the configured TLS node allowlist") {
		t.Fatalf("unlisted observed owner startup error=%v", err)
	}
}

func TestLauncherTakeoverRestartStaticBackendMap(t *testing.T) {
	pra := fakePRAServer(t)
	defer pra.Close()
	base := t.TempDir()
	stateDir := filepath.Join(base, "b1lab")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(stateDir, "pra.token")
	if err := os.WriteFile(tokenFile, []byte(testPRAToken), 0o600); err != nil {
		t.Fatal(err)
	}
	cfgJSON := baseTestConfig(stateDir, pra.URL+praglobal.Path, tokenFile)
	cfgJSON.Authority.LeaseTTLMS = 1000 // short lease; stop keepalive below so force takeover can follow expiry
	cfg, err := writeAndLoadConfig(t, filepath.Join(base, "launcher.json"), cfgJSON)
	if err != nil {
		t.Fatal(err)
	}
	launcher, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ready := launcher.Ready()
	front := httpClientFor(t, ready.CAFile, ready.Fronts[0].CertFile, ready.Fronts[0].KeyFile)
	bridge := httpClientFor(t, ready.CAFile, ready.Bridges[0].CertFile, ready.Bridges[0].KeyFile)
	oldResp := testAdmission(t, launcher, front, "P1")
	if oldResp.OwnerNode != "node-a" || oldResp.UnitID != "U1" {
		t.Fatalf("pre-takeover admission: %+v", oldResp)
	}
	oldGrant := *oldResp.SelectionGrant
	oldEpoch := ready.Units[0].OwnershipEpoch
	oldRoute := ready.Units[0].RouteVersion

	// A running launcher keeps its lease alive. Stop keepalive (as an operator
	// does before a force takeover), let the short lease expire, then perform a
	// real W1 force takeover of U1 from node-a to node-b through the lab
	// authority RPC (revoking clears LeaseID, which force takeover rejects).
	launcher.authority.stopLeaseKeepalive()
	time.Sleep(1500 * time.Millisecond)
	rpc := w8lab.NewLoopbackClient(ready.AuthorityURL, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var unit unitauthority.Unit
	if err := rpc.Call(ctx, "get_unit", map[string]any{"unit_id": "U1"}, &unit); err != nil {
		t.Fatalf("get_unit: %v", err)
	}
	var sealed unitauthority.Unit
	if err := rpc.Call(ctx, "seal_boundary", map[string]any{"unit_id": "U1", "caller": "authority", "epoch": unit.OwnershipEpoch, "seq": 1, "checksum": "takeover-boundary"}, &sealed); err != nil {
		t.Fatalf("seal_boundary: %v", err)
	}
	var taken unitauthority.Unit
	if err := rpc.Call(ctx, "force_takeover", map[string]any{"unit_id": "U1", "target": "node-b", "expected_epoch": unit.OwnershipEpoch, "required_seq": sealed.SealedSeq, "required_checksum": sealed.SealedChecksum, "target_caught_up_seq": sealed.SealedSeq, "target_caught_up_checksum": sealed.SealedChecksum}, &taken); err != nil {
		t.Fatalf("force_takeover: %v", err)
	}
	if taken.Owner != "node-b" || taken.OwnershipEpoch != oldEpoch+1 {
		t.Fatalf("takeover unit: %+v", taken)
	}
	if err := rpc.Call(ctx, "acquire_lease", map[string]any{"unit_id": "U1", "node": "node-b", "ttl_ms": 30000}, &map[string]any{}); err != nil {
		t.Fatalf("acquire_lease after takeover: %v", err)
	}

	// Static BackendMap still has U1/node-a only: admission must not route.
	var staleResp bentry.AdmissionResponse
	if status := postJSON(t, front, ready.ControlURL+"/v1/entry/admit", admissionRequestFor("P1"), &staleResp); status != http.StatusOK || staleResp.Decision == "route" || staleResp.SelectionGrant != nil {
		t.Fatalf("static BackendMap after takeover: status=%d resp=%+v", status, staleResp)
	}
	var oldGrantResp bentry.RevalidateResponse
	if status := postJSON(t, bridge, ready.ControlURL+"/v1/entry/revalidate", bentry.RevalidateRequest{RequestID: "reval-old-owner", BridgeID: "bridge-1", Grant: oldGrant, NodeID: "node-a", ConnectionID: strings.Repeat("c", 32), ObservedAtMs: time.Now().UnixMilli()}, &oldGrantResp); status != http.StatusOK || oldGrantResp.OK {
		t.Fatalf("old grant revalidate after takeover: status=%d resp=%+v", status, oldGrantResp)
	}
	if err := launcher.Close(); err != nil {
		t.Fatal(err)
	}

	// Rebuild/restart the launcher with an explicit backend entry for node-b.
	cfg.Authority.Units[0].Backends["node-b"] = "127.0.0.1:18211"
	cfg.Authority.LeaseTTLMS = 30000
	restarted, err := Start(cfg)
	if err != nil {
		t.Fatalf("restart after takeover: %v", err)
	}
	defer func() { _ = restarted.Close() }()
	ready2 := restarted.Ready()
	if len(ready2.Units) != 2 || ready2.Units[0].OwnerNode != "node-b" || ready2.Units[0].BackendServer != "127.0.0.1:18211" || ready2.Units[0].OwnershipEpoch != oldEpoch+1 || ready2.Units[0].RouteVersion <= oldRoute {
		t.Fatalf("restarted ready units: %+v", ready2.Units)
	}
	front2 := httpClientFor(t, ready2.CAFile, ready2.Fronts[0].CertFile, ready2.Fronts[0].KeyFile)
	bridge2 := httpClientFor(t, ready2.CAFile, ready2.Bridges[0].CertFile, ready2.Bridges[0].KeyFile)
	newResp := testAdmission(t, restarted, front2, "P1")
	if newResp.OwnerNode != "node-b" || newResp.UnitID != "U1" || newResp.BackendServer != "127.0.0.1:18211" {
		t.Fatalf("post-restart admission: %+v", newResp)
	}
	var oldGrantResp2 bentry.RevalidateResponse
	if status := postJSON(t, bridge2, ready2.ControlURL+"/v1/entry/revalidate", bentry.RevalidateRequest{RequestID: "reval-old-owner-2", BridgeID: "bridge-1", Grant: oldGrant, NodeID: "node-b", ConnectionID: strings.Repeat("d", 32), ObservedAtMs: time.Now().UnixMilli()}, &oldGrantResp2); status != http.StatusOK || oldGrantResp2.OK {
		t.Fatalf("old grant revalidate after restart: status=%d resp=%+v", status, oldGrantResp2)
	}
}

// TestLauncherAdmissionAfterFiveSecondCacheWindow is the B4 blocker regression:
// with a 5m W1 lease the launcher must still admit after the old 5s W2 cache
// window, without any restart.
func TestLauncherAdmissionAfterFiveSecondCacheWindow(t *testing.T) {
	pra := fakePRAServer(t)
	defer pra.Close()
	base := t.TempDir()
	stateDir := filepath.Join(base, "b1lab")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(stateDir, "pra.token")
	if err := os.WriteFile(tokenFile, []byte(testPRAToken), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := baseTestConfig(stateDir, pra.URL+praglobal.Path, tokenFile)
	cfg.Authority.LeaseTTLMS = 300000 // 5m W1 lease, as in B4
	loaded, err := writeAndLoadConfig(t, filepath.Join(base, "launcher.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	launcher, err := Start(loaded)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = launcher.Close() }()
	ready := launcher.Ready()
	front := httpClientFor(t, ready.CAFile, ready.Fronts[0].CertFile, ready.Fronts[0].KeyFile)
	time.Sleep(5500 * time.Millisecond)
	resp := testAdmission(t, launcher, front, "P1")
	if resp.Decision != "route" || resp.OwnerNode != "node-a" || resp.UnitID != "U1" {
		t.Fatalf("admission after >5s valid lease: %+v", resp)
	}
}

// TestLauncherLeaseKeepaliveRenewsShortLease proves the B1 launcher keepalive
// renews W1 leases before expiry: with a 2s TTL, after >1 TTL the lease expiry
// must have advanced and admission must still route (no restart).
func TestLauncherLeaseKeepaliveRenewsShortLease(t *testing.T) {
	pra := fakePRAServer(t)
	defer pra.Close()
	base := t.TempDir()
	stateDir := filepath.Join(base, "b1lab")
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(stateDir, "pra.token")
	if err := os.WriteFile(tokenFile, []byte(testPRAToken), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := baseTestConfig(stateDir, pra.URL+praglobal.Path, tokenFile)
	cfg.Authority.LeaseTTLMS = 2000
	loaded, err := writeAndLoadConfig(t, filepath.Join(base, "launcher.json"), cfg)
	if err != nil {
		t.Fatal(err)
	}
	launcher, err := Start(loaded)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = launcher.Close() }()
	ready := launcher.Ready()
	rpc := w8lab.NewLoopbackClient(ready.AuthorityURL, 5*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	var before struct {
		LeaseID     string `json:"lease_id"`
		ExpiresAtMs int64  `json:"expires_at_ms"`
	}
	if err := rpc.Call(ctx, "get_lease", map[string]any{"unit_id": "U1"}, &before); err != nil {
		cancel()
		t.Fatalf("initial get_lease: %v", err)
	}
	cancel()
	if before.LeaseID == "" || before.ExpiresAtMs <= 0 {
		t.Fatalf("initial lease: %+v", before)
	}
	time.Sleep(2600 * time.Millisecond)
	ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
	var after struct {
		LeaseID     string `json:"lease_id"`
		ExpiresAtMs int64  `json:"expires_at_ms"`
	}
	if err := rpc.Call(ctx, "get_lease", map[string]any{"unit_id": "U1"}, &after); err != nil {
		cancel()
		t.Fatalf("post-renew get_lease: %v", err)
	}
	cancel()
	if after.LeaseID == "" || after.ExpiresAtMs <= before.ExpiresAtMs+500 {
		t.Fatalf("lease was not renewed: before=%+v after=%+v", before, after)
	}
	front := httpClientFor(t, ready.CAFile, ready.Fronts[0].CertFile, ready.Fronts[0].KeyFile)
	// Keep admitting across several additional keepalive renewals; a renewal
	// racing an admission must not produce stale_route/backend_unavailable.
	for i := 0; i < 6; i++ {
		if i > 0 {
			time.Sleep(150 * time.Millisecond)
		}
		resp := testAdmission(t, launcher, front, "P1")
		if resp.Decision != "route" || resp.OwnerNode != "node-a" || resp.UnitID != "U1" {
			t.Fatalf("admission after renewal iteration %d: %+v", i, resp)
		}
	}
}
