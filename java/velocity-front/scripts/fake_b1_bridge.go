// Test-only fake B1 control + bridge API for the Velocity front lab. Not B4 evidence.
package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

type admissionRequest struct {
	Schema         string `json:"schema"`
	RequestID      string `json:"request_id"`
	FrontID        string `json:"front_id"`
	RequestNonce   string `json:"request_nonce"`
	PlayerUUID     string `json:"player_uuid"`
	PlayerName     string `json:"player_name"`
	EntryWorld     string `json:"entry_world"`
	Mode           string `json:"mode"`
	ClientProtocol int    `json:"client_protocol"`
	PeerIP         string `json:"peer_ip"`
	IssuedAtMs     int64  `json:"issued_at_ms"`
	ExpiresAtMs    int64  `json:"expires_at_ms"`
}
type envelope struct {
	Schema       string `json:"schema"`
	PayloadB64   string `json:"payload_b64"`
	KeyID        string `json:"key_id"`
	SignatureB64 string `json:"signature_b64"`
}
type registerRequest struct {
	Schema       string   `json:"schema"`
	RequestID    string   `json:"request_id"`
	FrontID      string   `json:"front_id"`
	BridgeID     string   `json:"bridge_id"`
	NodeID       string   `json:"node_id"`
	PlayerUUID   string   `json:"player_uuid"`
	SessionEpoch uint64   `json:"session_epoch"`
	PeerIP       string   `json:"peer_ip"`
	Grant        envelope `json:"grant"`
	ObservedAtMs int64    `json:"observed_at_ms"`
}

type fake struct {
	mu                             sync.Mutex
	dir, logPath, frontFingerprint string
	revision                       uint64
	consumed                       map[string]bool
	port                           int
}

func (f *fake) logf(format string, args ...any) {
	s := fmt.Sprintf(format, args...)
	fmt.Println(s)
	if h, err := os.OpenFile(f.logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600); err == nil {
		fmt.Fprintln(h, s)
		h.Close()
	}
}
func offlineUUID(name string) string {
	sum := md5.Sum([]byte("OfflinePlayer:" + name))
	sum[6] = (sum[6] & 0x0f) | 0x30
	sum[8] = (sum[8] & 0x3f) | 0x80
	h := fmt.Sprintf("%x", sum)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}
func token(s string) bool {
	if s == "" || len(s) > 128 {
		return false
	}
	for _, c := range s {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == ':' || c == '-') {
			return false
		}
	}
	return true
}
func lowerHex(s string, n int) bool {
	if len(s) != n*2 {
		return false
	}
	for _, c := range s {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
func world(s string) bool {
	return s != "" && len(s) <= 256 && !strings.ContainsAny(s, "\x00\r\n\\/*?") && !strings.Contains(s, "..") && strings.TrimSpace(s) == s
}
func decodeStrict(raw []byte, dst any) error {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return fmt.Errorf("trailing")
	}
	return nil
}
func (f *fake) fp(r *http.Request) string {
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		return ""
	}
	s := sha256.Sum256(r.TLS.PeerCertificates[0].Raw)
	return hex.EncodeToString(s[:])
}
func (f *fake) check(w http.ResponseWriter, r *http.Request) bool {
	if r.ProtoMajor != 2 {
		http.Error(w, "http2_required", 400)
		return false
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method_not_allowed", 405)
		return false
	}
	if r.URL.RawQuery != "" {
		http.Error(w, "query_not_allowed", 400)
		return false
	}
	if !strings.HasPrefix(strings.ToLower(r.Header.Get("Content-Type")), "application/json") {
		http.Error(w, "json_required", 415)
		return false
	}
	if f.fp(r) != f.frontFingerprint {
		http.Error(w, "forbidden", 403)
		return false
	}
	return true
}
func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}
func randHex(n int) string { b := make([]byte, n); _, _ = rand.Read(b); return hex.EncodeToString(b) }

func (f *fake) admit(w http.ResponseWriter, r *http.Request) {
	if !f.check(w, r) {
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 16385))
	if err != nil || len(raw) > 16384 {
		http.Error(w, "body", 413)
		return
	}
	var req admissionRequest
	if err := decodeStrict(raw, &req); err != nil {
		http.Error(w, "invalid_json", 400)
		return
	}
	now := time.Now().UnixMilli()
	ok := req.Schema == "loom.entry.b.admission.request/v1" && token(req.RequestID) && req.FrontID == "front-1" && lowerHex(req.RequestNonce, 16) && req.PlayerName != "" && len(req.PlayerName) <= 16 && world(req.EntryWorld) && req.EntryWorld == "w8-lab" && req.Mode == "unitized" && req.ClientProtocol == 777 && req.IssuedAtMs > 0 && req.ExpiresAtMs > req.IssuedAtMs && req.ExpiresAtMs-req.IssuedAtMs <= 2000 && req.PlayerUUID == offlineUUID(req.PlayerName) && (req.PeerIP == "127.0.0.1" || req.PeerIP == "::1")
	if !ok {
		f.logf("FAKE_ADMIT_REJECT request_id=%s", req.RequestID)
		writeJSON(w, map[string]any{"schema": "loom.entry.b.admission.response/v1", "request_id": req.RequestID, "decision": "reject", "reason": "invalid_request", "entry_world": req.EntryWorld, "mode": req.Mode})
		return
	}
	nonce := randHex(16)
	grantID := randHex(16)
	f.mu.Lock()
	f.revision++
	rev := f.revision
	f.mu.Unlock()
	issued := now
	expires := now + 1500
	anchor := map[string]any{"owner_node": "node-a", "owner_epoch": 1, "lease_term": 1, "lease_expires_at_ms": now + 30000}
	grant := map[string]any{"grant_id": grantID, "player_uuid": req.PlayerUUID, "entry_world": "w8-lab", "pr_a_world": "w8-lab", "mapping_revision": 1, "mode": "unitized", "owner_node": "node-a", "unit_id": "U1", "backend_server": fmt.Sprintf("127.0.0.1:%d", f.port), "ownership_epoch": 1, "authority_version": 1, "route_version": 1, "session_epoch": 1, "ingress_endpoint_id": "front-1", "nonce": nonce, "control_epoch": "00112233445566778899aabbccddeeff", "revision": rev, "global_anchor": anchor, "issued_at_ms": issued, "expires_at_ms": expires}
	payload, _ := json.Marshal(grant)
	env := map[string]any{"schema": "loom.entry.b.selectiongrant/v1", "payload_b64": base64.StdEncoding.EncodeToString(payload), "key_id": strings.Repeat("11", 32), "signature_b64": base64.StdEncoding.EncodeToString(make([]byte, 64))}
	f.logf("FAKE_ADMIT_ACCEPT request_id=%s player=%s uuid=%s peer_ip=%s grant_id=%s revision=%d", req.RequestID, req.PlayerName, req.PlayerUUID, req.PeerIP, grantID, rev)
	writeJSON(w, map[string]any{"schema": "loom.entry.b.admission.response/v1", "request_id": req.RequestID, "decision": "route", "reason": "active", "entry_world": "w8-lab", "pr_a_world": "w8-lab", "mapping_revision": 1, "mode": "unitized", "owner_node": "node-a", "unit_id": "U1", "ownership_epoch": 1, "authority_version": 1, "route_version": 1, "session_epoch": 1, "backend_server": fmt.Sprintf("127.0.0.1:%d", f.port), "expires_at_ms": expires, "selection_grant": env})
}

func (f *fake) register(w http.ResponseWriter, r *http.Request) {
	if !f.check(w, r) {
		return
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, 8193))
	if err != nil || len(raw) > 8192 {
		http.Error(w, "body", 413)
		return
	}
	var req registerRequest
	if err := decodeStrict(raw, &req); err != nil {
		http.Error(w, "invalid_json", 400)
		return
	}
	now := time.Now().UnixMilli()
	reason := ""
	if req.Schema != "loom.entry.b.bridge.register.request/v1" || !token(req.RequestID) || req.FrontID != "front-1" || req.BridgeID != "bridge-1" || req.NodeID != "node-a" || req.PlayerUUID == "" || req.SessionEpoch != 1 || (req.PeerIP != "127.0.0.1" && req.PeerIP != "::1") || req.ObservedAtMs <= 0 || req.Grant.Schema != "loom.entry.b.selectiongrant/v1" {
		reason = "invalid_request"
	}
	payload, derr := base64.StdEncoding.DecodeString(req.Grant.PayloadB64)
	var grant map[string]any
	if derr != nil || json.Unmarshal(payload, &grant) != nil {
		reason = "grant_signature"
	}
	if reason == "" {
		if grant["player_uuid"] != req.PlayerUUID {
			reason = "grant_mismatch"
		}
	}
	if reason != "" {
		f.logf("FAKE_BRIDGE_REJECT request_id=%s reason=%s", req.RequestID, reason)
		writeJSON(w, map[string]any{"schema": "loom.entry.b.bridge.register.response/v1", "request_id": req.RequestID, "ok": false, "reason": reason, "bridge_id": "bridge-1", "node_id": "node-a"})
		return
	}
	grantID, _ := grant["grant_id"].(string)
	f.mu.Lock()
	if f.consumed[grantID] {
		f.mu.Unlock()
		writeJSON(w, map[string]any{"schema": "loom.entry.b.bridge.register.response/v1", "request_id": req.RequestID, "ok": false, "reason": "grant_replay", "bridge_id": "bridge-1", "node_id": "node-a"})
		return
	}
	f.consumed[grantID] = true
	f.mu.Unlock()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		http.Error(w, "endpoint_unavailable", 503)
		return
	}
	port := ln.Addr().(*net.TCPAddr).Port
	connID := randHex(16)
	go func() {
		_ = ln.(*net.TCPListener).SetDeadline(time.Now().Add(3 * time.Second))
		c, err := ln.Accept()
		if err != nil {
			f.logf("FAKE_ENDPOINT_TIMEOUT grant_id=%s", grantID)
			ln.Close()
			return
		}
		f.logf("FAKE_ENDPOINT_ACCEPT grant_id=%s remote=%s", grantID, c.RemoteAddr().String())
		_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		buf := make([]byte, 128)
		n, _ := c.Read(buf)
		f.logf("FAKE_ENDPOINT_BYTES grant_id=%s bytes=%d", grantID, n)
		c.Close()
		ln.Close()
	}()
	f.logf("FAKE_BRIDGE_REGISTER request_id=%s grant_id=%s endpoint=127.0.0.1:%d", req.RequestID, grantID, port)
	writeJSON(w, map[string]any{"schema": "loom.entry.b.bridge.register.response/v1", "request_id": req.RequestID, "ok": true, "reason": "active", "bridge_id": "bridge-1", "node_id": "node-a", "connection_id": connID, "grant_id": grantID, "endpoint": fmt.Sprintf("127.0.0.1:%d", port), "expires_at_ms": now + 1000})
}

func generate(dir string) {
	_ = os.MkdirAll(dir, 0700)
	caKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	caTpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "loom-lab-ca"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	caDER, _ := x509.CreateCertificate(rand.Reader, caTpl, caTpl, &caKey.PublicKey, caKey)
	caCert, _ := x509.ParseCertificate(caDER)
	writePem(dir, "ca.crt", "CERTIFICATE", caDER)
	writeKey(dir, "ca.key", caKey)
	serverKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	serverTpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "127.0.0.1"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour), IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	serverDER, _ := x509.CreateCertificate(rand.Reader, serverTpl, caCert, &serverKey.PublicKey, caKey)
	writePem(dir, "server.crt", "CERTIFICATE", serverDER)
	writeKey(dir, "server.key", serverKey)
	frontKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	frontTpl := &x509.Certificate{SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "front-1"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, KeyUsage: x509.KeyUsageDigitalSignature}
	frontDER, _ := x509.CreateCertificate(rand.Reader, frontTpl, caCert, &frontKey.PublicKey, caKey)
	writePem(dir, "front.crt", "CERTIFICATE", frontDER)
	writeKey(dir, "front.key", frontKey)
	sum := sha256.Sum256(frontDER)
	_ = os.WriteFile(filepath.Join(dir, "front.fingerprint"), []byte(hex.EncodeToString(sum[:])), 0600)
}
func writePem(dir, name, typ string, der []byte) {
	_ = os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0644)
}
func writeKey(dir, name string, key *ecdsa.PrivateKey) {
	der, _ := x509.MarshalECPrivateKey(key)
	_ = os.WriteFile(filepath.Join(dir, name), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0600)
}

func main() {
	mode := flag.String("mode", "serve", "init/serve")
	dir := flag.String("dir", "", "cert dir")
	port := flag.Int("port", 0, "control/API port")
	flag.Parse()
	if *mode == "init" {
		generate(*dir)
		fmt.Println("FAKE_CERTS_READY " + *dir)
		return
	}
	if *dir == "" {
		panic("dir required")
	}
	fpBytes, _ := os.ReadFile(filepath.Join(*dir, "front.fingerprint"))
	f := &fake{dir: *dir, logPath: filepath.Join(*dir, "fake.log"), frontFingerprint: strings.TrimSpace(string(fpBytes)), consumed: map[string]bool{}}
	cert, err := tls.LoadX509KeyPair(filepath.Join(*dir, "server.crt"), filepath.Join(*dir, "server.key"))
	if err != nil {
		panic(err)
	}
	caRaw, _ := os.ReadFile(filepath.Join(*dir, "ca.crt"))
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caRaw) {
		panic("ca")
	}
	tlsCfg := &tls.Config{Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pool, MinVersion: tls.VersionTLS13, NextProtos: []string{"h2"}}
	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		panic(err)
	}
	f.port = ln.Addr().(*net.TCPAddr).Port
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/entry/admit", f.admit)
	mux.HandleFunc("/v1/bridge/register", f.register)
	srv := &http.Server{Handler: mux, TLSConfig: tlsCfg}
	f.logf("FAKE_BRIDGE_READY port=%d backend_server=127.0.0.1:%d", f.port, f.port)
	_ = srv.ServeTLS(ln, filepath.Join(*dir, "server.crt"), filepath.Join(*dir, "server.key"))
}
