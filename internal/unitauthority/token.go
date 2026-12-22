package unitauthority

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

type signingKey struct {
	priv        ed25519.PrivateKey
	pub         ed25519.PublicKey
	status      string // active | verify_only | revoked
	seed        []byte
	notBeforeMs int64
	notAfterMs  int64
}

// TokenSigner implements the W0 token format: key_id is the lower-case hex
// SHA-256 of the raw Ed25519 public key, and the signature covers the fixed
// ASCII signing bytes in logs/t110-b1-w0-contract.md §1.2.
type TokenSigner struct {
	mu            sync.Mutex
	authorityID   string
	current       string
	keys          map[string]*signingKey
	keysetVersion uint64
	root          string // empty for in-memory test signer; non-empty persists keyring/keyset
	rootPriv      ed25519.PrivateKey
	rootPub       ed25519.PublicKey
	rootKeyID     string
	rootSeed      []byte
}

func NewTokenSigner(authorityID string, seed []byte) (*TokenSigner, error) {
	if authorityID == "" {
		authorityID = "b1-w05-authority"
	}
	rootPriv, rootPub, rootID := deriveRoot(seed)
	s := &TokenSigner{authorityID: authorityID, keys: map[string]*signingKey{}, rootPriv: rootPriv, rootPub: rootPub, rootKeyID: rootID, rootSeed: append([]byte(nil), seed...)}
	if err := s.addKey(seed, true); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *TokenSigner) addKey(seed []byte, current bool) error {
	if len(seed) == 0 {
		sum := sha256.Sum256([]byte(time.Now().String()))
		seed = sum[:]
	}
	priv, pub, id := deriveKey(seed)
	s.mu.Lock()
	defer s.mu.Unlock()
	if current {
		for _, k := range s.keys {
			if k.status == "active" {
				k.status = "verify_only"
			}
		}
	}
	now := time.Now()
	s.keys[id] = &signingKey{priv: priv, pub: pub, status: func() string {
		if current {
			return "active"
		}
		return "verify_only"
	}(), seed: append([]byte(nil), seed...), notBeforeMs: now.Add(-24 * time.Hour).UnixMilli(), notAfterMs: now.Add(365 * 24 * time.Hour).UnixMilli()}
	if current {
		s.current = id
	}
	s.keysetVersion++
	if s.root != "" {
		if err := s.persistLocked(); err != nil {
			return err
		}
	}
	return nil
}

// Rotate adds a new active key and keeps old keys as verify_only.
func (s *TokenSigner) Rotate(seed []byte) (string, error) {
	if err := s.addKey(seed, true); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current, nil
}

// RevokeKey marks a key revoked; tokens signed by it are rejected immediately.
func (s *TokenSigner) RevokeKey(keyID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	k, ok := s.keys[keyID]
	if !ok {
		return ErrTokenInvalid
	}
	k.status = "revoked"
	s.keysetVersion++
	if s.root != "" {
		if err := s.persistLocked(); err != nil {
			return err
		}
	}
	return nil
}

func (s *TokenSigner) CurrentKeyID() string { s.mu.Lock(); defer s.mu.Unlock(); return s.current }
func (s *TokenSigner) KeyStatus(keyID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if k, ok := s.keys[keyID]; ok {
		return k.status
	}
	return "unknown"
}
func (s *TokenSigner) KeysetVersion() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keysetVersion
}
func (s *TokenSigner) AuthorityID() string { return s.authorityID }

func signingBytes(c TokenClaims) ([]byte, error) {
	fields := []string{c.AuthorityID, c.LeaseID, c.UnitID, c.OwnerNode, c.KeyID}
	for _, f := range fields {
		if strings.ContainsAny(f, "\r\n") || f == "" {
			return nil, ErrTokenInvalid
		}
	}
	// The caller fills key_id; it is part of the signed bytes.
	lines := []string{
		"loom.lease.v1",
		"authority_id=" + c.AuthorityID,
		"lease_id=" + c.LeaseID,
		"unit_id=" + c.UnitID,
		"owner_node=" + c.OwnerNode,
		fmt.Sprintf("ownership_epoch=%d", c.OwnershipEpoch),
		fmt.Sprintf("authority_version=%d", c.AuthorityVersion),
		fmt.Sprintf("issued_at_ms=%d", c.IssuedAtMs),
		fmt.Sprintf("expires_at_ms=%d", c.ExpiresAtMs),
		fmt.Sprintf("ttl_ms=%d", c.TTLMs),
		"key_id=" + c.KeyID,
	}
	return []byte(strings.Join(lines, "\n") + "\n"), nil
}

func (s *TokenSigner) Sign(claims TokenClaims) (string, error) {
	s.mu.Lock()
	key := s.keys[s.current]
	keyID := s.current
	authorityID := s.authorityID
	s.mu.Unlock()
	if key == nil || key.status != "active" {
		return "", fmt.Errorf("no active signing key")
	}
	claims.FormatVersion = 1
	claims.AuthorityID = authorityID
	claims.KeyID = keyID
	claims.SignatureHex = ""
	if claims.TTLMs == 0 && claims.ExpiresAtMs >= claims.IssuedAtMs {
		claims.TTLMs = claims.ExpiresAtMs - claims.IssuedAtMs
	}
	message, err := signingBytes(claims)
	if err != nil {
		return "", err
	}
	sig := ed25519.Sign(key.priv, message)
	claims.SignatureHex = hex.EncodeToString(sig)
	encoded, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	return string(encoded), nil
}

func (s *TokenSigner) Verify(token string, now time.Time) (TokenClaims, error) {
	var claims TokenClaims
	if err := json.Unmarshal([]byte(token), &claims); err != nil {
		return claims, ErrTokenInvalid
	}
	if claims.FormatVersion != 1 || claims.AuthorityID != s.authorityID {
		return claims, ErrTokenInvalid
	}
	s.mu.Lock()
	key, ok := s.keys[claims.KeyID]
	authorityID := s.authorityID
	s.mu.Unlock()
	if !ok || key.status == "revoked" || authorityID != claims.AuthorityID {
		return claims, ErrTokenInvalid
	}
	nowMs := now.UnixMilli()
	if (key.notBeforeMs > 0 && nowMs < key.notBeforeMs) || (key.notAfterMs > 0 && nowMs > key.notAfterMs) {
		return claims, ErrTokenInvalid
	}
	sig, err := hex.DecodeString(claims.SignatureHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return claims, ErrTokenInvalid
	}
	message, err := signingBytes(claims)
	if err != nil {
		return claims, ErrTokenInvalid
	}
	if !ed25519.Verify(key.pub, message, sig) {
		return claims, ErrTokenInvalid
	}
	if claims.LeaseID == "" || claims.UnitID == "" || claims.OwnerNode == "" || claims.OwnershipEpoch == 0 || claims.ExpiresAtMs <= 0 {
		return claims, ErrTokenInvalid
	}
	if now.UnixMilli() >= claims.ExpiresAtMs {
		return claims, ErrLeaseExpired
	}
	return claims, nil
}
