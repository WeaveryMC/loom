package bentry

import (
	"bytes"
	"encoding/base64"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestOfflineUUIDKnownVectors(t *testing.T) {
	cases := map[string]string{
		"Notch":     "b50ad385-829d-3141-a216-7e7d7539ba7f",
		"PlayerOne": "9fcfeca6-a915-30ca-b4d5-90473e8e3017",
		"Steve":     "5627dd98-e6be-3c21-b8a8-e92344183641",
		"alice":     "40f5db53-a47a-33ee-b1f6-db0e20deded4",
		"P1":        "99f7b67d-ff4a-3921-ab18-55d7abaafc82",
		"SpikeP1":   "0f108f32-520e-349c-81c4-3784941977eb",
	}
	for name, want := range cases {
		got, err := OfflineUUID(name)
		if err != nil || got != want {
			t.Fatalf("OfflineUUID(%q) = %q, %v; want %q", name, got, err, want)
		}
	}
	alice, _ := OfflineUUID("alice")
	Alice, _ := OfflineUUID("Alice")
	if alice == Alice {
		t.Fatal("case variants must derive distinct offline UUIDs")
	}
	for _, bad := range []string{"", "toolongusername17", "bad-name", " alice", "alice ", "名字", "a\n"} {
		if _, err := OfflineUUID(bad); err == nil {
			t.Fatalf("OfflineUUID(%q) accepted invalid name", bad)
		}
	}
}

func TestGrantNonceHashKnownVector(t *testing.T) {
	if got, want := GrantNonceHash("0123456789abcdef0123456789abcdef"), "3eb1bd439947eb762998e566ccc2e099c791118b2f40579cc4f7da2b5061b7f9"; got != want {
		t.Fatalf("GrantNonceHash known vector = %s, want %s", got, want)
	}

}

func TestDecodeStrictJSON(t *testing.T) {
	type value struct {
		A int            `json:"a"`
		B int            `json:"b"`
		C map[string]any `json:"c"`
	}
	var v value
	if err := DecodeStrictJSON([]byte(`{"a":1,"b":2,"c":{"x":1}}`), &v); err != nil || v.A != 1 {
		t.Fatalf("valid strict json: %v %+v", err, v)
	}
	for _, raw := range []string{
		`{"a":1,"a":2,"b":2}`,
		`{"a":1,"b":2,"unknown":3}`,
		`{"a":1,"b":2,"c":{"x":1,"x":2}}`,
		`{"a":1,"b":2}{`,
		`{"a":1,"b":2} trailing`,
		`{"a":"wrong","b":2}`,
	} {
		if err := DecodeStrictJSON([]byte(raw), &v); err == nil {
			t.Fatalf("DecodeStrictJSON(%s) accepted", raw)
		}
	}
}

func TestWhitelistIdentityModeAndReload(t *testing.T) {
	offlineUUID, _ := OfflineUUID("PlayerOne")
	onlineUUID := "11111111-2222-3333-4444-555555555555"
	w, err := NewWhitelist(IdentityOffline, []WhitelistEntry{{PlayerUUID: offlineUUID, EntryWorld: "w8-lab"}})
	if err != nil {
		t.Fatal(err)
	}
	if !w.AllowedForMode(IdentityOffline, offlineUUID, "w8-lab") || w.AllowedForMode(IdentityOnline, offlineUUID, "w8-lab") || w.AllowedForMode(IdentityOffline, offlineUUID, "other") {
		t.Fatal("identity-mode-scoped whitelist failed")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "whitelist.json")
	write := func(body string) {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"schema":"loom.entry.b.whitelist/v1","identity_mode":"offline","entries":[{"player_uuid":"` + offlineUUID + `","entry_world":"w8-lab"}]}`)
	fw, err := LoadWhitelistFile(path)
	if err != nil || fw.Mode() != IdentityOffline || !fw.AllowedForMode(IdentityOffline, offlineUUID, "w8-lab") {
		t.Fatalf("load whitelist: %v mode=%s", err, fw.Mode())
	}
	write(`{"schema":"loom.entry.b.whitelist/v1","identity_mode":"online","entries":[{"player_uuid":"` + onlineUUID + `","entry_world":"w8-lab"}]}`)
	if err := fw.Reload(); err != nil || fw.Mode() != IdentityOnline || fw.AllowedForMode(IdentityOffline, onlineUUID, "w8-lab") || !fw.AllowedForMode(IdentityOnline, onlineUUID, "w8-lab") {
		t.Fatalf("reload mode switch: %v mode=%s", err, fw.Mode())
	}
	write(`{"schema":"loom.entry.b.whitelist/v1","identity_mode":"offline","entries":[{"player_uuid":"` + offlineUUID + `","entry_world":"w8-lab"}]}`)
	if err := fw.Reload(); err != nil {
		t.Fatal(err)
	}
	write(`{"bad":true}`)
	if err := fw.Reload(); err == nil {
		t.Fatal("invalid reload accepted")
	}
	if fw.Mode() != "" || fw.AllowedForMode(IdentityOffline, offlineUUID, "w8-lab") || fw.AllowedForMode(IdentityOnline, offlineUUID, "w8-lab") {
		t.Fatal("invalid reload must fail closed")
	}
}

func TestIPAllowlistStrictAndReload(t *testing.T) {
	valid, err := NewIPAllowlist(IPScopePublic, []string{"8.8.8.0/24", "2606:4700::/32"})
	if err != nil {
		t.Fatal(err)
	}
	if !valid.AllowedString(IPScopePublic, "8.8.8.8") || !valid.AllowedString(IPScopePublic, "2606:4700::1") || valid.AllowedString(IPScopeLab, "8.8.8.8") {
		t.Fatal("public allowlist matching/scope failed")
	}
	for _, bad := range []string{
		"0.0.0.0/0", "::/0", "10.0.0.0/8", "127.0.0.1", "100.64.0.0/10", "169.254.0.0/16", "172.16.0.0/12",
		"192.0.2.0/24", "198.18.0.0/15", "198.51.100.0/24", "203.0.113.0/24", "224.0.0.0/4", "240.0.0.0/4",
		"::1", "fc00::/7", "fe80::/10", "ff00::/8", "2001:db8::/32", "::ffff:0:0/96", "::ffff:8.8.8.8",
		"example.com", "8.8.8.8 ", "8.8.8.8/33", "8.8.8.0/-1", "8.8.8.0/255.255.255.0",
	} {
		if _, err := NewIPAllowlist(IPScopePublic, []string{bad}); err == nil {
			t.Fatalf("public allowlist accepted %q", bad)
		}
	}
	if _, err := NewIPAllowlist(IPScopePublic, nil); err == nil {
		t.Fatal("empty allowlist accepted")
	}
	if _, err := NewIPAllowlist(IPScopePublic, []string{"8.8.8.8", "8.8.8.8"}); err == nil {
		t.Fatal("duplicate entry accepted")
	}
	if _, err := NewIPAllowlist(IPScopePublic, []string{"8.8.8.0/24", "8.8.8.128/25"}); err == nil {
		t.Fatal("overlapping entries accepted")
	}
	lab, err := NewIPAllowlist(IPScopeLab, []string{"127.0.0.1", "::1", "10.0.0.0/8", "203.0.113.7"})
	if err != nil {
		t.Fatal(err)
	}
	if !lab.AllowedString(IPScopeLab, "127.0.0.1") || !lab.AllowedString(IPScopeLab, "10.1.2.3") || lab.AllowedString(IPScopeLab, "8.8.8.8") {
		t.Fatal("lab matching failed")
	}
	if lab.AllowedString(IPScopeLab, "example.com") || lab.AllowedString(IPScopeLab, "::ffff:127.0.0.1") || lab.AllowedString(IPScopeLab, "127.0.0.1, 10.0.0.1") {
		t.Fatal("hostname/mapped/list input accepted")
	}
	if !lab.AllowedRemoteAddr(IPScopeLab, &net.TCPAddr{IP: net.ParseIP("::ffff:10.1.2.3")}) {
		t.Fatal("socket IPv4-mapped address should normalize to IPv4")
	}
	if lab.AllowedRemoteAddr(IPScopeLab, nil) || lab.AllowedRemoteAddr(IPScopeLab, &net.UDPAddr{IP: net.ParseIP("127.0.0.1")}) {
		t.Fatal("non-TCP remote accepted")
	}
	if lab.AllowedString(IPScopeLab, "127.0.0.1") && lab.AllowedString(IPScopePublic, "127.0.0.1") {
		t.Fatal("lab/public scope confusion")
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "ips.json")
	write := func(body string) {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(`{"schema":"loom.entry.b.ip-allowlist/v1","scope":"lab","cidrs":["127.0.0.1"]}`)
	fl, err := LoadIPAllowlistFile(path)
	if err != nil || !fl.AllowedString(IPScopeLab, "127.0.0.1") {
		t.Fatalf("load ip allowlist: %v", err)
	}
	write(`{bad}`)
	if err := fl.Reload(); err == nil {
		t.Fatal("invalid ip reload accepted")
	}
	if fl.Scope() != "" || fl.AllowedString(IPScopeLab, "127.0.0.1") {
		t.Fatal("invalid ip reload must fail closed")
	}
	write(`{"schema":"loom.entry.b.ip-allowlist/v1","scope":"lab","cidrs":["127.0.0.2"]}`)
	if err := fl.Reload(); err != nil || !fl.AllowedString(IPScopeLab, "127.0.0.2") || fl.AllowedString(IPScopeLab, "127.0.0.1") {
		t.Fatalf("ip reload atomic: %v", err)
	}
}

func TestStoreDurableRevisionReplayAndLastSeen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "control.db")
	const nowMs = int64(1_800_000_000_000)
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("store mode: %v %v", info, err)
	}
	if _, err := OpenStore(path); !errors.Is(err, ErrStoreUnavailable) {
		t.Fatalf("second store open (HA fencing) = %v, want ErrStoreUnavailable", err)
	}
	if rev, err := store.NextRevision(); err != nil || rev != 1 {
		t.Fatalf("revision 1: %d %v", rev, err)
	}
	if rev, err := store.NextRevision(); err != nil || rev != 2 {
		t.Fatalf("revision 2: %d %v", rev, err)
	}
	if got, err := store.CurrentRevision(); err != nil || got != 2 {
		t.Fatalf("current revision: %d %v", got, err)
	}
	if ok, err := store.ConsumeNonce("admit", "n1", nowMs+AdmissionReplayRetention.Milliseconds(), nowMs); err != nil || !ok {
		t.Fatalf("first nonce: %v %v", ok, err)
	}
	if ok, err := store.ConsumeNonce("admit", "n1", nowMs+AdmissionReplayRetention.Milliseconds(), nowMs+1); err != nil || ok {
		t.Fatalf("duplicate nonce: %v %v", ok, err)
	}
	epoch1 := "11111111111111111111111111111111"
	if ok, err := store.AcceptLastSeen("bridge-1", epoch1, 1); err != nil || !ok {
		t.Fatalf("last seen 1: %v %v", ok, err)
	}
	if ok, _ := store.AcceptLastSeen("bridge-1", epoch1, 1); ok {
		t.Fatal("equal last seen accepted")
	}
	if ok, err := store.AcceptLastSeen("bridge-1", epoch1, 2); err != nil || !ok {
		t.Fatalf("last seen 2: %v %v", ok, err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if rev, err := store.NextRevision(); err != nil || rev != 3 {
		t.Fatalf("revision after restart: %d %v", rev, err)
	}
	if ok, err := store.ConsumeNonce("admit", "n1", nowMs+AdmissionReplayRetention.Milliseconds(), nowMs+2); err != nil || ok {
		t.Fatalf("nonce persisted replay: %v %v", ok, err)
	}
	expiredNow := nowMs + AdmissionReplayRetention.Milliseconds() + 1
	if ok, err := store.ConsumeNonce("admit", "n1", expiredNow+AdmissionReplayRetention.Milliseconds(), expiredNow); err != nil || !ok {
		t.Fatalf("expired nonce: %v %v", ok, err)
	}
	if ok, _ := store.AcceptLastSeen("bridge-1", epoch1, 2); ok {
		t.Fatal("persisted last seen replay accepted")
	}
	if ok, err := store.AcceptLastSeen("bridge-1", "22222222222222222222222222222222", 3); err != nil || !ok {
		t.Fatalf("last seen 3 after reopen: %v %v", ok, err)
	}
	if _, err := store.ConsumeNonce("", "x", nowMs+1000, nowMs); err == nil {
		t.Fatal("empty nonce namespace accepted")
	}
}

func TestKeysetRotationRevocationAndDomains(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	root, err := NewRootKeyFromSeed(bytes.Repeat([]byte{1}, 32))
	if err != nil {
		t.Fatal(err)
	}
	key1, _ := NewSigningKeyFromSeed(DomainSelection, bytes.Repeat([]byte{2}, 32))
	key2, _ := NewSigningKeyFromSeed(DomainSelection, bytes.Repeat([]byte{3}, 32))
	routeKey, _ := NewSigningKeyFromSeed(DomainRouteView, bytes.Repeat([]byte{4}, 32))
	ks1, err := SignKeyset(root, 1, now.UnixMilli(), []KeysetKey{key1.Entry(), routeKey.Entry()})
	if err != nil {
		t.Fatal(err)
	}
	trust := TrustRoot{RootKeyID: root.KeyID, RootPublicKey: root.Public, MinRevision: 1}
	v, err := NewVerifier(trust, *ks1, now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte(`{"x":1}`)
	env, err := SignEnvelope(SchemaSelectionGrant, DomainSelection, payload, key1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := v.VerifyEnvelope(env, SchemaSelectionGrant, DomainSelection); err != nil {
		t.Fatalf("verify envelope: %v", err)
	}
	if _, err := v.VerifyEnvelope(env, SchemaRouteView, DomainSelection); err == nil {
		t.Fatal("wrong schema accepted")
	}
	if _, err := v.VerifyEnvelope(env, SchemaSelectionGrant, DomainRouteView); err == nil {
		t.Fatal("wrong domain accepted")
	}
	tampered := env
	tampered.SignatureB64 = base64Pad([]byte("bad"))
	if _, err := v.VerifyEnvelope(tampered, SchemaSelectionGrant, DomainSelection); err == nil {
		t.Fatal("tampered signature accepted")
	}
	ks2, err := SignKeyset(root, 2, now.UnixMilli()+1, []KeysetKey{entryRevoked(key1), key2.Entry(), routeKey.Entry()})
	if err != nil {
		t.Fatal(err)
	}
	if err := v.UpdateKeyset(*ks2, now.UnixMilli()+1); err != nil {
		t.Fatalf("rotate keyset: %v", err)
	}
	if _, err := v.VerifyEnvelope(env, SchemaSelectionGrant, DomainSelection); err == nil {
		t.Fatal("revoked key accepted")
	}
	env2, _ := SignEnvelope(SchemaSelectionGrant, DomainSelection, payload, key2)
	if _, err := v.VerifyEnvelope(env2, SchemaSelectionGrant, DomainSelection); err != nil {
		t.Fatalf("new key rejected: %v", err)
	}
	if err := v.UpdateKeyset(*ks1, now.UnixMilli()); !errors.Is(err, ErrKeysetStale) {
		t.Fatalf("keyset rollback = %v, want ErrKeysetStale", err)
	}
	if err := v.UpdateKeyset(*ks2, now.UnixMilli()); err != nil {
		t.Fatalf("idempotent same revision: %v", err)
	}
	wrongRoot, _ := NewRootKeyFromSeed(bytes.Repeat([]byte{9}, 32))
	if _, err := NewVerifier(TrustRoot{RootKeyID: wrongRoot.KeyID, RootPublicKey: wrongRoot.Public}, *ks1, now.UnixMilli()); err == nil {
		t.Fatal("wrong root accepted")
	}
	if _, err := VerifyKeyset(*ks1, trust, now.UnixMilli(), 2); !errors.Is(err, ErrKeysetStale) {
		t.Fatalf("min revision = %v", err)
	}
}

func base64Pad(raw []byte) string {
	return base64.StdEncoding.EncodeToString(raw)
}

func TestBackendMapBindings(t *testing.T) {
	e1 := BackendEntry{OwnerNode: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, MappingRevision: 1, BackendServer: "127.0.0.1:25575"}
	e2 := BackendEntry{OwnerNode: "node-b", UnitID: "U2", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 2, AuthorityVersion: 11, RouteVersion: 8, MappingRevision: 1, BackendServer: "127.0.0.1:25576"}
	m, err := NewBackendMap(3, []BackendEntry{e1, e2})
	if err != nil {
		t.Fatal(err)
	}
	q1 := BackendQuery{OwnerNode: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 1, AuthorityVersion: 10, RouteVersion: 7, MappingRevision: 1}
	q2 := BackendQuery{OwnerNode: "node-b", UnitID: "U2", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 2, AuthorityVersion: 11, RouteVersion: 8, MappingRevision: 1}
	if got, err := m.Resolve(q1); err != nil || got.BackendServer != e1.BackendServer || got.MapRevision != 3 {
		t.Fatalf("resolve U1: %+v %v", got, err)
	}
	if got, err := m.Resolve(q2); err != nil || got.BackendServer != e2.BackendServer {
		t.Fatalf("resolve U2: %+v %v", got, err)
	}
	for _, q := range []BackendQuery{
		func() BackendQuery { q := q1; q.UnitID = "U2"; return q }(),
		func() BackendQuery { q := q1; q.OwnerNode = "node-b"; return q }(),
		func() BackendQuery { q := q1; q.RouteVersion = 8; return q }(),
		func() BackendQuery { q := q1; q.OwnershipEpoch = 2; return q }(),
		func() BackendQuery { q := q1; q.PRAWorld = "other"; return q }(),
		func() BackendQuery { q := q1; q.EntryWorld = "other"; return q }(),
	} {
		if _, err := m.Resolve(q); !errors.Is(err, ErrBackendUnavailable) {
			t.Fatalf("mismatch query %+v = %v", q, err)
		}
	}
	m.entries[backendKey("node-a", "U1")] = BackendEntry{e1.OwnerNode, e1.UnitID, e1.EntryWorld, e1.PRAWorld, e1.OwnershipEpoch, e1.AuthorityVersion, e1.RouteVersion, e1.MappingRevision, "127.0.0.1:1"}
	if _, err := m.Resolve(q1); !errors.Is(err, ErrBackendUnavailable) {
		t.Fatalf("tampered backend map = %v", err)
	}
	for _, bad := range []BackendEntry{
		{OwnerNode: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, MappingRevision: 1, BackendServer: "0.0.0.0:25575"},
		{OwnerNode: "node-a", UnitID: "U1", EntryWorld: "w8-lab", PRAWorld: "w8-lab", OwnershipEpoch: 1, AuthorityVersion: 1, RouteVersion: 1, MappingRevision: 1, BackendServer: "localhost:25575"},
	} {
		if _, err := NewBackendMap(1, []BackendEntry{bad}); err == nil {
			t.Fatalf("bad backend entry accepted: %+v", bad)
		}
	}
	if _, err := NewBackendMap(1, []BackendEntry{e1, e1}); err == nil {
		t.Fatal("duplicate backend entry accepted")
	}
	for _, badPort := range []string{"127.0.0.1:65536", "127.0.0.1:-1", "127.0.0.1:abc", "127.0.0.1:+80", "127.0.0.1: 80"} {
		bad := e1
		bad.BackendServer = badPort
		if _, err := NewBackendMap(1, []BackendEntry{bad}); err == nil {
			t.Fatalf("backend map accepted invalid port %q", badPort)
		}
	}
}

func TestValidateLoopbackBackend(t *testing.T) {
	for _, good := range []string{"127.0.0.1:1", "127.0.0.1:65535", "[::1]:443"} {
		if err := ValidateLoopbackBackend(good); err != nil {
			t.Fatalf("valid backend %q: %v", good, err)
		}
	}
	for _, bad := range []string{
		"", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:65536", "127.0.0.1:-1", "127.0.0.1:abc", "127.0.0.1:+80",
		"127.0.0.1: 80", "127.0.0.1:80 ", " 127.0.0.1:80", "localhost:80", "0.0.0.0:80", "8.8.8.8:80",
	} {
		if err := ValidateLoopbackBackend(bad); err == nil {
			t.Fatalf("invalid backend %q accepted", bad)
		}
	}
}

func TestTTLConfigRejectsSubMillisecond(t *testing.T) {
	for _, d := range []time.Duration{time.Nanosecond, time.Microsecond, 500 * time.Microsecond} {
		if _, err := ttlOrDefault(d, MaxGrantTTL, "grant TTL"); err == nil {
			t.Fatalf("sub-millisecond TTL %s accepted", d)
		}
	}
	if got, err := ttlOrDefault(time.Millisecond, MaxGrantTTL, "grant TTL"); err != nil || got != time.Millisecond {
		t.Fatalf("1ms TTL rejected: %v %v", got, err)
	}
}

func TestVerifierConcurrentRotation(t *testing.T) {
	now := time.UnixMilli(1_800_000_000_000)
	root, _ := NewRootKeyFromSeed(bytes.Repeat([]byte{1}, 32))
	key1, _ := NewSigningKeyFromSeed(DomainSelection, bytes.Repeat([]byte{2}, 32))
	key2, _ := NewSigningKeyFromSeed(DomainSelection, bytes.Repeat([]byte{3}, 32))
	routeKey, _ := NewSigningKeyFromSeed(DomainRouteView, bytes.Repeat([]byte{4}, 32))
	ks1, _ := SignKeyset(root, 1, now.UnixMilli(), []KeysetKey{key1.Entry(), routeKey.Entry()})
	ks2, _ := SignKeyset(root, 2, now.UnixMilli()+1, []KeysetKey{entryRevoked(key1), key2.Entry(), routeKey.Entry()})
	trust := TrustRoot{RootKeyID: root.KeyID, RootPublicKey: root.Public, MinRevision: 1}
	v, err := NewVerifier(trust, *ks1, now.UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	env2, _ := SignEnvelope(SchemaSelectionGrant, DomainSelection, []byte(`{"x":1}`), key2)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if err := v.UpdateKeyset(*ks2, now.UnixMilli()+1); err != nil {
					t.Errorf("concurrent update: %v", err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				_ = v.Revision()
				_, _ = v.VerifyEnvelope(env2, SchemaSelectionGrant, DomainSelection)
				_, _ = v.KeyFor(key2.KeyID, DomainSelection)
			}
		}()
	}
	wg.Wait()
	if _, err := v.VerifyEnvelope(env2, SchemaSelectionGrant, DomainSelection); err != nil {
		t.Fatalf("final rotated verification: %v", err)
	}
}
