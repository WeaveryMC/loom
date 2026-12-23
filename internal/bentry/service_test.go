package bentry

import (
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

func (f *bFixture) admit(client, peer, name string, headers map[string]string) (AdmissionResponse, []byte) {
	f.t.Helper()
	nonce := randomNonce(f.t)
	req := f.admission(name, peer, nonce)
	resp, raw := f.do(client, "/v1/entry/admit", req, headers)
	if resp.StatusCode != http.StatusOK {
		f.t.Fatalf("admit status=%d body=%s", resp.StatusCode, raw)
	}
	return decodeInto[AdmissionResponse](f.t, raw), raw
}

func (f *bFixture) mustRoute(client, peer, name string) (AdmissionResponse, GrantPayload) {
	f.t.Helper()
	resp, raw := f.admit(client, peer, name, nil)
	if resp.Decision != "route" || resp.SelectionGrant == nil {
		f.t.Fatalf("admit not routed: %+v raw=%s", resp, raw)
	}
	grantRaw, err := f.verifier.VerifyEnvelope(*resp.SelectionGrant, SchemaSelectionGrant, DomainSelection)
	if err != nil {
		f.t.Fatalf("verify grant: %v", err)
	}
	var g GrantPayload
	if err := DecodeStrictJSON(grantRaw, &g); err != nil {
		f.t.Fatalf("decode grant: %v", err)
	}
	return resp, g
}

func TestAdmissionRevalidateNodeGateEndToEnd(t *testing.T) {
	f := newBFixture(t)
	resp, g := f.mustRoute("front", "203.0.113.7", "PlayerOne")
	if g.PlayerUUID != f.playerUID || g.EntryWorld != "w8-lab" || g.PRAWorld != "w8-lab" || g.MappingRevision != 1 || g.Mode != ModeUnitized {
		t.Fatalf("grant identity/world fields: %+v", g)
	}
	if g.OwnerNode != "node-a" || g.UnitID != "U1" || g.OwnershipEpoch != 1 || g.AuthorityVersion != 10 || g.RouteVersion != 7 || g.SessionEpoch != 1 {
		t.Fatalf("grant unit/session fields: %+v", g)
	}
	if g.BackendServer != "127.0.0.1:25575" || g.IngressEndpointID != "front-1" || g.ControlEpoch != f.service.ControlEpoch() || g.Revision == 0 {
		t.Fatalf("grant routing/epoch fields: %+v", g)
	}
	if g.GlobalAnchor.OwnerNode != "global-node" || g.GlobalAnchor.OwnerEpoch != 21 || g.GlobalAnchor.LeaseTerm != 5 || g.GlobalAnchor.OwnerNode == g.OwnerNode {
		t.Fatalf("grant global anchor must be raw PR A and distinct from unit owner: %+v", g.GlobalAnchor)
	}
	if resp.OwnerNode != "node-a" || resp.UnitID != "U1" || resp.BackendServer != g.BackendServer || resp.ExpiresAtMs != g.ExpiresAtMs {
		t.Fatalf("admission response mismatch: %+v", resp)
	}
	now := f.clock.Now()
	conn := strings.Repeat("b", 32)
	reval := RevalidateRequest{RequestID: "reval-1", BridgeID: "bridge-1", Grant: *resp.SelectionGrant, NodeID: "node-a", ConnectionID: conn, ObservedAtMs: now.Add(24 * time.Hour).UnixMilli()}
	r, raw := f.do("bridge", "/v1/entry/revalidate", reval, nil)
	if r.StatusCode != http.StatusOK {
		t.Fatalf("revalidate status=%d body=%s", r.StatusCode, raw)
	}
	rr := decodeInto[RevalidateResponse](t, raw)
	if !rr.OK || rr.RouteView == nil || rr.ExpiresAtMs <= now.UnixMilli() || rr.ExpiresAtMs > now.Add(MaxRouteTTL).UnixMilli() {
		t.Fatalf("revalidate response: %+v raw=%s", rr, raw)
	}
	rvRaw, err := f.verifier.VerifyEnvelope(*rr.RouteView, SchemaRouteView, DomainRouteView)
	if err != nil {
		t.Fatalf("verify route view: %v", err)
	}
	var rv RouteViewPayload
	if err := DecodeStrictJSON(rvRaw, &rv); err != nil {
		t.Fatalf("decode route view: %v", err)
	}
	if rv.ControlEpoch != g.ControlEpoch || rv.Revision <= g.Revision || rv.ObservedAtMs != now.UnixMilli() {
		t.Fatalf("route view revision/epoch/observed: %+v", rv)
	}
	if rv.TTLMs <= 0 || rv.TTLMs > MaxRouteTTL.Milliseconds() || rv.PlayerUUID != g.PlayerUUID || rv.OwnerNode != "node-a" || rv.GlobalAnchor.OwnerNode != "global-node" {
		t.Fatalf("route view fields: %+v", rv)
	}
	if !rv.NodeReady || !rv.PRAReady || rv.SessionState != "ACTIVE" || rv.SessionOwnerNode != "node-a" || rv.PRAObservedAtMs != now.UnixMilli() || rv.PRALastSuccessMs != now.Add(-500*time.Millisecond).UnixMilli() || rv.BackendServer != g.BackendServer {
		t.Fatalf("route view readiness/session/backend fields: %+v", rv)
	}
	gate := NodeGateRequest{RequestID: "gate-1", NodeID: "node-a", BridgeID: "bridge-1", ConnectionID: conn, TunnelProtocol: TunnelProtocolB, Grant: *resp.SelectionGrant, ObservedAtMs: now.Add(-24 * time.Hour).UnixMilli()}
	gr, graw := f.do("node-a", "/v1/entry/node-gate", gate, nil)
	if gr.StatusCode != http.StatusOK {
		t.Fatalf("node-gate status=%d body=%s", gr.StatusCode, graw)
	}
	ngr := decodeInto[NodeGateResponse](t, graw)
	if !ngr.OK || ngr.NodeGate == nil {
		t.Fatalf("node-gate response: %+v raw=%s", ngr, graw)
	}
	ngRaw, err := f.verifier.VerifyEnvelope(*ngr.NodeGate, SchemaNodeGate, DomainNodeGate)
	if err != nil {
		t.Fatalf("verify node gate: %v", err)
	}
	var ng NodeGatePayload
	if err := DecodeStrictJSON(ngRaw, &ng); err != nil {
		t.Fatalf("decode node gate: %v", err)
	}
	if ng.NodeID != "node-a" || ng.OwnerNode != "node-a" || ng.GlobalAnchor.OwnerNode != "global-node" || ng.OwnerNode == ng.GlobalAnchor.OwnerNode {
		t.Fatalf("node gate owner/global anchor separation: %+v", ng)
	}
	if ng.BridgeID != "bridge-1" || ng.ConnectionID != conn || ng.GrantID != g.GrantID || ng.GrantNonceHash != GrantNonceHash(g.Nonce) {
		t.Fatalf("node gate grant binding: %+v", ng)
	}
	if ng.ControlEpoch != g.ControlEpoch || ng.Revision <= rv.Revision || ng.ObservedAtMs != now.UnixMilli() || ng.IssuedAtMs != now.UnixMilli() || ng.ExpiresAtMs <= now.UnixMilli() {
		t.Fatalf("node gate epoch/revision/time: %+v", ng)
	}
	if !ng.NodeReady || !ng.PRAReady || ng.BackendServer != g.BackendServer || ng.SessionState != "ACTIVE" || ng.SessionOwnerNode != "node-a" {
		t.Fatalf("node gate readiness/session/backend: %+v", ng)
	}
}

func TestAdmissionInputFailuresAndReplay(t *testing.T) {
	f := newBFixture(t)
	// Valid route first consumes one nonce.
	_, g := f.mustRoute("front", "203.0.113.7", "PlayerOne")
	_ = g
	baseReq := f.admission("PlayerOne", "203.0.113.7", randomNonce(t))
	// Replay the exact nonce with a new request.
	resp, _ := f.admit("front", "203.0.113.7", "PlayerOne", nil)
	if resp.Decision != "route" {
		t.Fatalf("setup admission failed: %+v", resp)
	}
	// Replay test: same nonce as the just-accepted request is not available from helper; build one.
	replay := f.admission("PlayerOne", "203.0.113.7", randomNonce(t))
	first, raw := f.do("front", "/v1/entry/admit", replay, nil)
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first status: %s", raw)
	}
	if ar := decodeInto[AdmissionResponse](t, raw); ar.Decision != "route" {
		t.Fatalf("first admission: %+v", ar)
	}
	dup, raw := f.do("front", "/v1/entry/admit", replay, nil)
	if dup.StatusCode != http.StatusOK {
		t.Fatalf("duplicate status: %s", raw)
	}
	if ar := decodeInto[AdmissionResponse](t, raw); ar.Decision != "reject" || ar.Reason != "replay" || ar.SelectionGrant != nil {
		t.Fatalf("duplicate admission: %+v", ar)
	}
	// Offline UUID mismatch.
	bad := baseReq
	bad.RequestNonce = randomNonce(t)
	bad.PlayerUUID, _ = OfflineUUID("alice")
	r, raw := f.do("front", "/v1/entry/admit", bad, nil)
	if r.StatusCode != http.StatusOK {
		t.Fatalf("bad uuid status: %s", raw)
	}
	if ar := decodeInto[AdmissionResponse](t, raw); ar.Decision != "reject" || ar.Reason != "invalid_request" || ar.SelectionGrant != nil {
		t.Fatalf("offline UUID mismatch: %+v", ar)
	}
	// Whitelist deny.
	if ar, raw := f.admit("front", "203.0.113.7", "Steve", nil); ar.Decision != "reject" || ar.Reason != "whitelist_denied" || ar.SelectionGrant != nil {
		t.Fatalf("whitelist deny: %+v raw=%s", ar, raw)
	}
	// Source IP denied (XFF cannot help).
	if ar, _ := f.admit("front", "8.8.8.8", "PlayerOne", map[string]string{"X-Forwarded-For": "203.0.113.7", "Forwarded": "for=203.0.113.7", "X-Real-IP": "203.0.113.7"}); ar.Decision != "reject" || ar.Reason != "source_ip_denied" || ar.SelectionGrant != nil {
		t.Fatalf("source IP deny: %+v", ar)
	}
	// The socket/front-reported peer_ip is allowed even with a hostile XFF header.
	if ar, _ := f.admit("front", "203.0.113.7", "PlayerOne", map[string]string{"X-Forwarded-For": "8.8.8.8"}); ar.Decision != "route" || ar.SelectionGrant == nil {
		t.Fatalf("allowed peer_ip must ignore XFF: %+v", ar)
	}
	// Expiry / clock / TTL / protocol / mode.
	now := f.clock.Now()
	cases := []struct {
		name   string
		mutate func(*AdmissionRequest)
	}{
		{"expired", func(r *AdmissionRequest) {
			r.IssuedAtMs = now.Add(-2 * time.Second).UnixMilli()
			r.ExpiresAtMs = now.UnixMilli()
		}},
		{"future", func(r *AdmissionRequest) {
			r.IssuedAtMs = now.Add(3 * time.Second).UnixMilli()
			r.ExpiresAtMs = now.Add(4 * time.Second).UnixMilli()
		}},
		{"ttl", func(r *AdmissionRequest) { r.ExpiresAtMs = now.Add(3 * time.Second).UnixMilli() }},
		{"protocol", func(r *AdmissionRequest) { r.ClientProtocol = 778 }},
		{"mode", func(r *AdmissionRequest) { r.Mode = "legacy" }},
		{"schema", func(r *AdmissionRequest) { r.Schema = "wrong" }},
		{"peer-missing", func(r *AdmissionRequest) { r.PeerIP = "" }},
	}
	for _, tc := range cases {
		req := f.admission("PlayerOne", "203.0.113.7", randomNonce(t))
		tc.mutate(&req)
		resp, raw := f.do("front", "/v1/entry/admit", req, nil)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("%s status=%d body=%s", tc.name, resp.StatusCode, raw)
		}
		if ar := decodeInto[AdmissionResponse](t, raw); ar.Decision != "reject" || ar.Reason != "invalid_request" || ar.SelectionGrant != nil {
			t.Fatalf("%s: %+v", tc.name, ar)
		}
	}
	// Untrusted client identity and wrong role are rejected at the mTLS/allowlist/role gate.
	if resp, raw := f.do("rogue", "/v1/entry/admit", baseReq, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("rogue identity status=%d body=%s", resp.StatusCode, raw)
	}
	if resp, raw := f.do("front", "/v1/entry/revalidate", map[string]any{}, nil); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("wrong role status=%d body=%s", resp.StatusCode, raw)
	}
}

func TestRevalidateNodeGateRejections(t *testing.T) {
	f := newBFixture(t)
	resp, g := f.mustRoute("front", "203.0.113.7", "PlayerOne")
	conn := strings.Repeat("c", 32)
	now := f.clock.Now()
	doReval := func(node string) RevalidateResponse {
		req := RevalidateRequest{RequestID: "reval-x", BridgeID: "bridge-1", Grant: *resp.SelectionGrant, NodeID: node, ConnectionID: conn, ObservedAtMs: now.UnixMilli()}
		r, raw := f.do("bridge", "/v1/entry/revalidate", req, nil)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("revalidate status: %d %s", r.StatusCode, raw)
		}
		return decodeInto[RevalidateResponse](t, raw)
	}
	doGate := func(node, bridge string) NodeGateResponse {
		req := NodeGateRequest{RequestID: "gate-x", NodeID: node, BridgeID: bridge, ConnectionID: conn, TunnelProtocol: TunnelProtocolB, Grant: *resp.SelectionGrant, ObservedAtMs: now.UnixMilli()}
		r, raw := f.do(node, "/v1/entry/node-gate", req, nil)
		if r.StatusCode != http.StatusOK {
			t.Fatalf("node-gate status: %d %s", r.StatusCode, raw)
		}
		return decodeInto[NodeGateResponse](t, raw)
	}
	if rr := doReval("node-b"); rr.OK || rr.Reason != "node_mismatch" {
		t.Fatalf("revalidate node-b: %+v", rr)
	}
	if ng := doGate("node-b", "bridge-1"); ng.OK || ng.Reason != "owner_node_mismatch" {
		t.Fatalf("node-gate node-b: %+v", ng)
	}
	if ng := doGate("node-a", "bridge-rogue"); ng.OK || ng.Reason != "unknown_bridge" {
		t.Fatalf("node-gate unknown bridge: %+v", ng)
	}
	// Tampered grant signature/TTL/fields.
	badGrant := *resp.SelectionGrant
	badGrant.SignatureB64 = "AAAA"
	req := RevalidateRequest{RequestID: "reval-bad", BridgeID: "bridge-1", Grant: badGrant, NodeID: "node-a", ConnectionID: conn}
	_, raw := f.do("bridge", "/v1/entry/revalidate", req, nil)
	if rr := decodeInto[RevalidateResponse](t, raw); rr.OK || rr.Reason == "" {
		t.Fatalf("tampered grant accepted: %+v", rr)
	}
	// Global anchor from raw PR A changes (owner epoch) => old grant fails closed even within TTL.
	f.pra.set(func(p *fakePRA) { p.ownerEpoch = 22 })
	if rr := doReval("node-a"); rr.OK || rr.Reason != "grant_global_anchor_mismatch" {
		t.Fatalf("global anchor change: %+v", rr)
	}
	if ng := doGate("node-a", "bridge-1"); ng.OK || ng.Reason != "grant_global_anchor_mismatch" {
		t.Fatalf("global anchor change gate: %+v", ng)
	}
	_ = g
}

func TestControlRestartEpochRevisionAndReplay(t *testing.T) {
	f := newBFixture(t)
	oldResp, oldGrant := f.mustRoute("front", "203.0.113.7", "PlayerOne")
	oldEpoch := f.service.ControlEpoch()
	oldRev := oldGrant.Revision
	oldRequest := f.admission("PlayerOne", "203.0.113.7", randomNonce(t))
	if _, raw := f.do("front", "/v1/entry/admit", oldRequest, nil); len(raw) == 0 {
		t.Fatal("old request setup failed")
	}
	f.restartControl()
	if f.service.ControlEpoch() == oldEpoch || f.service.ControlEpoch() == "" {
		t.Fatal("control epoch did not change across restart")
	}
	conn := strings.Repeat("d", 32)
	now := f.clock.Now()
	reval := RevalidateRequest{RequestID: "reval-old", BridgeID: "bridge-1", Grant: *oldResp.SelectionGrant, NodeID: "node-a", ConnectionID: conn, ObservedAtMs: now.UnixMilli()}
	_, raw := f.do("bridge", "/v1/entry/revalidate", reval, nil)
	if rr := decodeInto[RevalidateResponse](t, raw); rr.OK || rr.Reason != "control_epoch_mismatch" {
		t.Fatalf("old grant after restart: %+v", rr)
	}
	// Nonce replay survives durable store reopen.
	dup, raw := f.do("front", "/v1/entry/admit", oldRequest, nil)
	if dup.StatusCode != http.StatusOK {
		t.Fatalf("replay status=%d body=%s", dup.StatusCode, raw)
	}
	if ar := decodeInto[AdmissionResponse](t, raw); ar.Decision != "reject" || ar.Reason != "replay" {
		t.Fatalf("replay after restart: %+v", ar)
	}
	newResp, newGrant := f.mustRoute("front", "203.0.113.7", "PlayerOne")
	if newGrant.ControlEpoch == oldEpoch || newGrant.Revision <= oldRev {
		t.Fatalf("fresh grant after restart: %+v old rev=%d", newGrant, oldRev)
	}
	reval2 := RevalidateRequest{RequestID: "reval-new", BridgeID: "bridge-1", Grant: *newResp.SelectionGrant, NodeID: "node-a", ConnectionID: conn, ObservedAtMs: now.UnixMilli()}
	_, raw = f.do("bridge", "/v1/entry/revalidate", reval2, nil)
	if rr := decodeInto[RevalidateResponse](t, raw); !rr.OK || rr.RouteView == nil {
		t.Fatalf("fresh grant after restart: %+v", rr)
	}
}

// T199-F2: an owner node from W1/W2 that is not in the approved node identity
// allowlist must fail closed before AdmissionService signs any grant.
func TestAdmissionRejectsUnapprovedOwnerNode(t *testing.T) {
	f := newBFixture(t)
	f.w6.mu.Lock()
	f.w6.units[0].Owner = "node-x"
	r := f.w6.routes["U1"]
	r.OwnerNode = "node-x"
	f.w6.routes["U1"] = r
	s := f.w6.sessions[f.playerUID]
	s.OwnerNodeID = "node-x"
	f.w6.sessions[f.playerUID] = s
	f.w6.mu.Unlock()
	ar, raw := f.admit("front", "203.0.113.7", "PlayerOne", nil)
	if ar.Decision != "reject" || ar.Reason != "owner_node_not_allowed" || ar.SelectionGrant != nil {
		t.Fatalf("unapproved owner node: %+v raw=%s", ar, raw)
	}
}

// T199-F4: an explicitly missing/invalid W2 route TTL must fail closed instead
// of being inferred from StaleAfter.
func TestAdmissionRejectsZeroRouteTTL(t *testing.T) {
	f := newBFixture(t)
	f.w6.mu.Lock()
	r := f.w6.routes["U1"]
	r.TTLMS = 0
	f.w6.routes["U1"] = r
	f.w6.mu.Unlock()
	ar, raw := f.admit("front", "203.0.113.7", "PlayerOne", nil)
	if ar.Decision != "retry" || ar.Reason != "route_ttl_invalid" || ar.SelectionGrant != nil {
		t.Fatalf("zero route TTL: %+v raw=%s", ar, raw)
	}
}

func TestControlBindAndPolicy(t *testing.T) {
	for _, good := range []string{"127.0.0.1:0", "[::1]:0", "10.0.0.5:0", "[fd00::1]:0", "100.64.0.2:0"} {
		if err := ValidateControlBind(good); err != nil {
			t.Fatalf("valid bind %q: %v", good, err)
		}
	}
	for _, bad := range []string{"0.0.0.0:0", "[::]:0", ":0", "8.8.8.8:0", "localhost:0", "127.0.0.1:25565", "127.0.0.1:70000"} {
		if err := ValidateControlBind(bad); err == nil {
			t.Fatalf("bad bind %q accepted", bad)
		}
	}
	if _, err := NewIPAllowlist(IPScopePublic, []string{"0.0.0.0/0"}); err == nil {
		t.Fatal("public /0 accepted")
	}
}

// nonTerminatingTCPRelay forwards bytes without inspecting or terminating TLS.
type nonTerminatingTCPRelay struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	closed bool
}

func newNonTerminatingTCPRelay(t *testing.T, target string) *nonTerminatingTCPRelay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	r := &nonTerminatingTCPRelay{ln: ln, target: target}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				back, err := net.Dial("tcp", r.target)
				if err != nil {
					return
				}
				defer back.Close()
				done := make(chan struct{}, 2)
				go func() { _, _ = io.Copy(back, c); done <- struct{}{} }()
				go func() { _, _ = io.Copy(c, back); done <- struct{}{} }()
				<-done
			}(conn)
		}
	}()
	t.Cleanup(func() { _ = r.Close() })
	return r
}

func (r *nonTerminatingTCPRelay) Addr() string { return r.ln.Addr().String() }
func (r *nonTerminatingTCPRelay) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	return r.ln.Close()
}

func TestControlRelayPathWorksEndToEnd(t *testing.T) {
	f := newBFixture(t)
	relay := newNonTerminatingTCPRelay(t, f.server.Addr())
	nonce := randomNonce(t)
	req := f.admission("PlayerOne", "203.0.113.7", nonce)
	base := "https://" + relay.Addr()
	resp, raw := f.doAt(base, "front", http.MethodPost, "/v1/entry/admit", req, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("relay admission status=%d body=%s", resp.StatusCode, raw)
	}
	ar := decodeInto[AdmissionResponse](t, raw)
	if ar.Decision != "route" || ar.SelectionGrant == nil {
		t.Fatalf("relay admission: %+v raw=%s", ar, raw)
	}
	// A rogue mTLS identity through the same relay is still rejected: TLS is
	// end-to-end and the relay cannot terminate/inspect it.
	bad, raw := f.doAt(base, "rogue", http.MethodPost, "/v1/entry/admit", f.admission("PlayerOne", "203.0.113.7", randomNonce(t)), nil)
	if bad.StatusCode != http.StatusForbidden {
		t.Fatalf("relay rogue status=%d body=%s", bad.StatusCode, raw)
	}
}
