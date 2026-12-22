package unitauthority

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func testClaims(now time.Time, leaseID, unitID, owner string, epoch, authVersion uint64) TokenClaims {
	return TokenClaims{FormatVersion: 1, LeaseID: leaseID, UnitID: unitID, OwnerNode: owner, OwnershipEpoch: epoch,
		AuthorityVersion: authVersion, IssuedAtMs: now.UnixMilli(), ExpiresAtMs: now.Add(30 * time.Second).UnixMilli(), TTLMs: 30000}
}

func TestTokenCanonicalFieldsKeyIDAndTamper(t *testing.T) {
	now := time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)
	signer, err := NewTokenSigner("authority-a", []byte("key-one-seed"))
	if err != nil {
		t.Fatal(err)
	}
	leaseID := "00112233445566778899aabbccddeeff"
	token, err := signer.Sign(testClaims(now, leaseID, "U1", "node-a", 1, 2))
	if err != nil {
		t.Fatal(err)
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(token), &obj); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"format_version", "authority_id", "lease_id", "unit_id", "owner_node", "ownership_epoch", "authority_version", "issued_at_ms", "expires_at_ms", "ttl_ms", "key_id", "signature_hex"} {
		if _, ok := obj[k]; !ok {
			t.Fatalf("token missing field %s: %s", k, token)
		}
	}
	keyID, _ := obj["key_id"].(string)
	if len(keyID) != 64 {
		t.Fatalf("key_id must be sha256 hex 64, got %q", keyID)
	}
	if _, err := hex.DecodeString(keyID); err != nil {
		t.Fatal(err)
	}
	sig, _ := obj["signature_hex"].(string)
	if len(sig) != 128 {
		t.Fatalf("signature_hex must be 128 hex chars, got %d", len(sig))
	}
	claims, err := signer.Verify(token, now)
	if err != nil || claims.LeaseID != leaseID || claims.OwnershipEpoch != 1 || claims.AuthorityVersion != 2 {
		t.Fatalf("verify: %+v %v", claims, err)
	}
	// Tamper signature.
	bad := strings.Replace(token, sig[:2], sig[:2], 1)
	var m map[string]any
	_ = json.Unmarshal([]byte(token), &m)
	s := sig
	if s[:1] == "0" {
		s = "1" + s[1:]
	} else {
		s = "0" + s[1:]
	}
	m["signature_hex"] = s
	b, _ := json.Marshal(m)
	bad = string(b)
	if _, err := signer.Verify(bad, now); err == nil {
		t.Fatal("tampered signature accepted")
	}
	// Tamper a signed field.
	m["owner_node"] = "node-b"
	b, _ = json.Marshal(m)
	if _, err := signer.Verify(string(b), now); err == nil {
		t.Fatal("tampered owner accepted")
	}
	// Unknown key and expired token fail.
	m = map[string]any{}
	_ = json.Unmarshal([]byte(token), &m)
	m["key_id"] = strings.Repeat("0", 64)
	b, _ = json.Marshal(m)
	if _, err := signer.Verify(string(b), now); err == nil {
		t.Fatal("unknown key accepted")
	}
	if _, err := signer.Verify(token, now.Add(31*time.Second)); !errors.Is(err, ErrLeaseExpired) {
		t.Fatalf("expected expired token, got %v", err)
	}
	// Token from another authority with same seed does not verify (authority_id differs).
	other, _ := NewTokenSigner("authority-b", []byte("key-one-seed"))
	otherToken, _ := other.Sign(testClaims(now, leaseID, "U1", "node-a", 1, 2))
	if _, err := signer.Verify(otherToken, now); err == nil {
		t.Fatal("token from different authority accepted")
	}
	_ = ed25519.SignatureSize
	_ = sha256.Size
}

func TestTokenKeyRotationAndRevocation(t *testing.T) {
	now := time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)
	signer, err := NewTokenSigner("authority-a", []byte("key-one"))
	if err != nil {
		t.Fatal(err)
	}
	k1 := signer.CurrentKeyID()
	v1 := signer.KeysetVersion()
	token1, err := signer.Sign(testClaims(now, "00112233445566778899aabbccddeeff", "U1", "node-a", 1, 1))
	if err != nil {
		t.Fatal(err)
	}
	k2, err := signer.Rotate([]byte("key-two"))
	if err != nil {
		t.Fatal(err)
	}
	if k2 == k1 || signer.KeysetVersion() <= v1 {
		t.Fatalf("rotation failed k1=%s k2=%s", k1, k2)
	}
	if signer.KeyStatus(k1) != "verify_only" || signer.KeyStatus(k2) != "active" {
		t.Fatalf("statuses k1=%s k2=%s", signer.KeyStatus(k1), signer.KeyStatus(k2))
	}
	if _, err := signer.Verify(token1, now); err != nil {
		t.Fatalf("old key token before revocation/expiry: %v", err)
	}
	token2, err := signer.Sign(testClaims(now, "ffeeddccbbaa99887766554433221100", "U1", "node-b", 1, 2))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := signer.Verify(token2, now); err != nil {
		t.Fatalf("new key token: %v", err)
	}
	if err := signer.RevokeKey(k1); err != nil {
		t.Fatal(err)
	}
	if signer.KeyStatus(k1) != "revoked" {
		t.Fatalf("status after revoke: %s", signer.KeyStatus(k1))
	}
	if _, err := signer.Verify(token1, now); err == nil {
		t.Fatal("revoked key token accepted")
	}
	if _, err := signer.Verify(token2, now); err != nil {
		t.Fatalf("new key token after old revoke: %v", err)
	}
	if signer.KeyStatus("0000000000000000000000000000000000000000000000000000000000000000") != "unknown" {
		t.Fatal("unknown key status wrong")
	}
}

func TestLeaseCacheStubTTLEvictNoMint(t *testing.T) {
	base := time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)
	now := base
	signer, err := NewTokenSigner("authority-a", []byte("cache-key"))
	if err != nil {
		t.Fatal(err)
	}
	cache := NewLeaseCacheStub(signer, func() time.Time { return now }, 5*time.Second)
	claims := testClaims(base, "00112233445566778899aabbccddeeff", "U1", "node-a", 1, 3)
	token, err := signer.Sign(claims)
	if err != nil {
		t.Fatal(err)
	}
	lease := Lease{LeaseID: claims.LeaseID, UnitID: "U1", Owner: "node-a", Epoch: 1, ExpiresAt: base.Add(30 * time.Second), KeyID: signer.CurrentKeyID(), Token: token, AuthorityVersion: 3}
	if err := cache.Put(lease); err != nil {
		t.Fatal(err)
	}
	if got, ok := cache.Get("U1"); !ok || got.LeaseID != lease.LeaseID {
		t.Fatalf("cache get: %+v %v", got, ok)
	}
	now = base.Add(4 * time.Second)
	if _, ok := cache.Get("U1"); !ok {
		t.Fatal("cache evicted before cache TTL")
	}
	now = base.Add(6 * time.Second)
	if _, ok := cache.Get("U1"); ok {
		t.Fatal("cache served after cache TTL")
	}
	// Forged/unsigned or mismatched token must not enter cache.
	forged := lease
	forged.Token = "not-a-token"
	if err := cache.Put(forged); err == nil {
		t.Fatal("forged token cached")
	}
	forged = lease
	forged.Token = token
	forged.AuthorityVersion = 99
	if err := cache.Put(forged); err == nil {
		t.Fatal("mismatched authority version cached")
	}
	// Authority version mismatch evicts.
	now = base
	if err := cache.Put(lease); err != nil {
		t.Fatal(err)
	}
	cache.Reconcile("U1", 4)
	if _, ok := cache.Get("U1"); ok {
		t.Fatal("stale authority version stayed cached")
	}
	if err := cache.Put(lease); err != nil {
		t.Fatal(err)
	}
	cache.Invalidate("U1")
	if _, ok := cache.Get("U1"); ok {
		t.Fatal("invalidated lease stayed cached")
	}
	// Cache TTL must not outlive token expiry.
	cache2 := NewLeaseCacheStub(signer, func() time.Time { return now }, time.Minute)
	shortClaims := testClaims(now, "11112222333344445555666677778888", "U2", "node-b", 1, 1)
	shortClaims.ExpiresAtMs = now.Add(2 * time.Second).UnixMilli()
	shortToken, _ := signer.Sign(shortClaims)
	shortLease := Lease{LeaseID: shortClaims.LeaseID, UnitID: "U2", Owner: "node-b", Epoch: 1, ExpiresAt: now.Add(2 * time.Second), Token: shortToken, AuthorityVersion: 1}
	if err := cache2.Put(shortLease); err != nil {
		t.Fatal(err)
	}
	now = now.Add(3 * time.Second)
	if _, ok := cache2.Get("U2"); ok {
		t.Fatal("cache outlived token expiry")
	}
}
