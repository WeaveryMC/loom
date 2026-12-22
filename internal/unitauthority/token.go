package unitauthority

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"
)

type TokenSigner struct {
	mu      sync.Mutex
	current string
	priv    map[string]ed25519.PrivateKey
	pub     map[string]ed25519.PublicKey
}

func NewTokenSigner(seed []byte) (*TokenSigner, error) {
	s := &TokenSigner{priv: map[string]ed25519.PrivateKey{}, pub: map[string]ed25519.PublicKey{}}
	if err := s.addKey(seed); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *TokenSigner) addKey(seed []byte) error {
	if len(seed) == 0 {
		sum := sha256.Sum256([]byte(time.Now().String()))
		seed = sum[:]
	}
	keySeed := sha256.Sum256(append([]byte("b1-w05-token-key:"), seed...))
	priv := ed25519.NewKeyFromSeed(keySeed[:])
	pub := priv.Public().(ed25519.PublicKey)
	sum := sha256.Sum256(pub)
	id := "ed25519:" + hex.EncodeToString(sum[:8])
	s.mu.Lock()
	defer s.mu.Unlock()
	s.priv[id] = priv
	s.pub[id] = pub
	s.current = id
	return nil
}

// Rotate adds a new signing key and makes it current; old public keys remain
// available to verify outstanding tokens until expiry/revocation.
func (s *TokenSigner) Rotate(seed []byte) (string, error) {
	if err := s.addKey(seed); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current, nil
}

func (s *TokenSigner) CurrentKeyID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current
}

func (s *TokenSigner) Sign(claims TokenClaims) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	priv, ok := s.priv[s.current]
	if !ok {
		return "", fmt.Errorf("no current signing key")
	}
	claims.KeyID = s.current
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	signature := ed25519.Sign(priv, payload)
	return base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

func (s *TokenSigner) Verify(token string, now time.Time) (TokenClaims, error) {
	var claims TokenClaims
	parts := strings.Split(token, ".")
	if len(parts) != 2 {
		return claims, ErrTokenInvalid
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return claims, ErrTokenInvalid
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return claims, ErrTokenInvalid
	}
	var keyID string
	var envelope struct {
		KeyID string `json:"key_id"`
	}
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return claims, ErrTokenInvalid
	}
	keyID = envelope.KeyID
	s.mu.Lock()
	pub, ok := s.pub[keyID]
	s.mu.Unlock()
	if !ok || !ed25519.Verify(pub, payload, signature) {
		return claims, ErrTokenInvalid
	}
	if err := json.Unmarshal(payload, &claims); err != nil {
		return claims, ErrTokenInvalid
	}
	if claims.KeyID != keyID || claims.LeaseID == "" || claims.UnitID == "" || claims.Owner == "" || claims.Epoch == 0 {
		return claims, ErrTokenInvalid
	}
	if now.UnixMilli() >= claims.ExpiresAtMs {
		return claims, ErrLeaseExpired
	}
	return claims, nil
}
