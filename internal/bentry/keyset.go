package bentry

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"sync"
)

var allowedDomains = map[string]struct{}{
	DomainSelection: {},
	DomainRouteView: {},
	DomainNodeGate:  {},
}

type KeysetKey struct {
	KeyID        string `json:"key_id"`
	Domain       string `json:"domain"`
	PublicKeyB64 string `json:"public_key_b64"`
	Revoked      bool   `json:"revoked,omitempty"`
}

type KeysetPayload struct {
	Schema     string      `json:"schema"`
	Revision   uint64      `json:"revision"`
	IssuedAtMs int64       `json:"issued_at_ms"`
	Keys       []KeysetKey `json:"keys"`
}

type SignedKeyset struct {
	Schema           string `json:"schema"`
	PayloadB64       string `json:"payload_b64"`
	RootKeyID        string `json:"root_key_id"`
	RootSignatureB64 string `json:"root_signature_b64"`
}

type TrustRoot struct {
	RootKeyID     string
	RootPublicKey ed25519.PublicKey
	// MinRevision is the inclusive minimum keyset revision accepted at pin time.
	MinRevision uint64
}

type RootKey struct {
	KeyID   string
	Private ed25519.PrivateKey
	Public  ed25519.PublicKey
}

type SigningKey struct {
	KeyID   string
	Domain  string
	Private ed25519.PrivateKey
	Public  ed25519.PublicKey
}

// KeyID is the frozen lowercase hex SHA-256 of the raw 32-byte public key.
func KeyID(public ed25519.PublicKey) string {
	sum := sha256.Sum256(public)
	return hex.EncodeToString(sum[:])
}

func NewRootKeyFromSeed(seed []byte) (*RootKey, error) {
	if len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("%w: root seed must be 32 bytes", ErrInvalid)
	}
	priv := ed25519.NewKeyFromSeed(append([]byte(nil), seed...))
	pub := priv.Public().(ed25519.PublicKey)
	return &RootKey{KeyID: KeyID(pub), Private: priv, Public: pub}, nil
}

func GenerateRootKey(r io.Reader) (*RootKey, error) {
	if r == nil {
		r = rand.Reader
	}
	_, priv, err := ed25519.GenerateKey(r)
	if err != nil {
		return nil, err
	}
	pub := priv.Public().(ed25519.PublicKey)
	return &RootKey{KeyID: KeyID(pub), Private: priv, Public: pub}, nil
}

func allowedKeyDomain(domain string) bool {
	_, ok := allowedDomains[domain]
	return ok
}

func NewSigningKeyFromSeed(domain string, seed []byte) (*SigningKey, error) {
	if !allowedKeyDomain(domain) || len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("%w: signing domain or seed", ErrInvalid)
	}
	priv := ed25519.NewKeyFromSeed(append([]byte(nil), seed...))
	pub := priv.Public().(ed25519.PublicKey)
	return &SigningKey{KeyID: KeyID(pub), Domain: domain, Private: priv, Public: pub}, nil
}

func GenerateSigningKey(domain string, r io.Reader) (*SigningKey, error) {
	if !allowedKeyDomain(domain) {
		return nil, fmt.Errorf("%w: signing domain", ErrInvalid)
	}
	if r == nil {
		r = rand.Reader
	}
	_, priv, err := ed25519.GenerateKey(r)
	if err != nil {
		return nil, err
	}
	pub := priv.Public().(ed25519.PublicKey)
	return &SigningKey{KeyID: KeyID(pub), Domain: domain, Private: priv, Public: pub}, nil
}

func (k *SigningKey) Entry() KeysetKey {
	return KeysetKey{KeyID: k.KeyID, Domain: k.Domain, PublicKeyB64: base64.StdEncoding.EncodeToString(k.Public)}
}

func entryRevoked(key *SigningKey) KeysetKey {
	e := key.Entry()
	e.Revoked = true
	return e
}

// SignInput is the frozen signature input: domain UTF-8 bytes, one NUL byte,
// then the exact payload bytes. No canonicalization is performed or implied.
func SignInput(domain string, payload []byte) []byte {
	out := make([]byte, 0, len(domain)+1+len(payload))
	out = append(out, domain...)
	out = append(out, 0)
	out = append(out, payload...)
	return out
}

func validateKeysetKeys(keys []KeysetKey) error {
	if len(keys) == 0 {
		return fmt.Errorf("%w: empty keyset", ErrKeysetInvalid)
	}
	seen := map[string]struct{}{}
	for _, key := range keys {
		if !validHex256(key.KeyID) || !allowedKeyDomain(key.Domain) {
			return fmt.Errorf("%w: key id/domain", ErrKeysetInvalid)
		}
		if _, dup := seen[key.KeyID]; dup {
			return fmt.Errorf("%w: duplicate key id", ErrKeysetInvalid)
		}
		seen[key.KeyID] = struct{}{}
		pub, err := decodeB64Strict(key.PublicKeyB64)
		if err != nil || len(pub) != ed25519.PublicKeySize || KeyID(ed25519.PublicKey(pub)) != key.KeyID {
			return fmt.Errorf("%w: public key/key id", ErrKeysetInvalid)
		}
	}
	return nil
}

func SignKeyset(root *RootKey, revision uint64, issuedAtMs int64, keys []KeysetKey) (*SignedKeyset, error) {
	if root == nil || len(root.Private) != ed25519.PrivateKeySize || revision == 0 || issuedAtMs <= 0 {
		return nil, fmt.Errorf("%w: keyset signer/revision/time", ErrKeysetInvalid)
	}
	copyKeys := append([]KeysetKey(nil), keys...)
	sort.Slice(copyKeys, func(i, j int) bool {
		if copyKeys[i].Domain != copyKeys[j].Domain {
			return copyKeys[i].Domain < copyKeys[j].Domain
		}
		return copyKeys[i].KeyID < copyKeys[j].KeyID
	})
	if err := validateKeysetKeys(copyKeys); err != nil {
		return nil, err
	}
	payload := KeysetPayload{Schema: SchemaKeyset, Revision: revision, IssuedAtMs: issuedAtMs, Keys: copyKeys}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	sig := ed25519.Sign(root.Private, SignInput(DomainKeyset, raw))
	return &SignedKeyset{Schema: SchemaKeyset, PayloadB64: base64.StdEncoding.EncodeToString(raw), RootKeyID: root.KeyID, RootSignatureB64: base64.StdEncoding.EncodeToString(sig)}, nil
}

func trustID(trust TrustRoot) (string, error) {
	if len(trust.RootPublicKey) != ed25519.PublicKeySize {
		return "", fmt.Errorf("%w: root public key", ErrKeysetInvalid)
	}
	computed := KeyID(trust.RootPublicKey)
	if trust.RootKeyID != "" && trust.RootKeyID != computed {
		return "", fmt.Errorf("%w: root key id mismatch", ErrKeysetInvalid)
	}
	if !validHex256(computed) {
		return "", fmt.Errorf("%w: root key id", ErrKeysetInvalid)
	}
	return computed, nil
}

func decodeSignedKeyset(signed SignedKeyset, trust TrustRoot, nowMs int64) (KeysetPayload, error) {
	rootID, err := trustID(trust)
	if err != nil {
		return KeysetPayload{}, err
	}
	if signed.Schema != SchemaKeyset || signed.RootKeyID != rootID {
		return KeysetPayload{}, fmt.Errorf("%w: keyset schema/root", ErrKeysetInvalid)
	}
	raw, err := decodeB64Strict(signed.PayloadB64)
	if err != nil {
		return KeysetPayload{}, fmt.Errorf("%w: keyset payload", ErrKeysetInvalid)
	}
	sig, err := decodeB64Strict(signed.RootSignatureB64)
	if err != nil || len(sig) != ed25519.SignatureSize || !ed25519.Verify(trust.RootPublicKey, SignInput(DomainKeyset, raw), sig) {
		return KeysetPayload{}, fmt.Errorf("%w: root signature", ErrKeysetInvalid)
	}
	var payload KeysetPayload
	if err := DecodeStrictJSON(raw, &payload); err != nil {
		return KeysetPayload{}, fmt.Errorf("%w: keyset payload: %v", ErrKeysetInvalid, err)
	}
	if payload.Schema != SchemaKeyset || payload.Revision == 0 || payload.IssuedAtMs <= 0 {
		return KeysetPayload{}, fmt.Errorf("%w: keyset fields", ErrKeysetInvalid)
	}
	if nowMs > 0 && payload.IssuedAtMs > nowMs+MaxClockSkew.Milliseconds() {
		return KeysetPayload{}, fmt.Errorf("%w: keyset issued in future", ErrKeysetInvalid)
	}
	if err := validateKeysetKeys(payload.Keys); err != nil {
		return KeysetPayload{}, err
	}
	return payload, nil
}

// VerifyKeyset verifies the pinned root signature and requires revision >=
// minRevision (inclusive). Revoked keys remain listed but are never accepted.
func VerifyKeyset(signed SignedKeyset, trust TrustRoot, nowMs int64, minRevision uint64) (KeysetPayload, error) {
	payload, err := decodeSignedKeyset(signed, trust, nowMs)
	if err != nil {
		return KeysetPayload{}, err
	}
	if payload.Revision < minRevision || payload.Revision < trust.MinRevision {
		return KeysetPayload{}, fmt.Errorf("%w: keyset revision", ErrKeysetStale)
	}
	return payload, nil
}

type Verifier struct {
	mu       sync.RWMutex
	trust    TrustRoot
	signed   SignedKeyset
	payload  KeysetPayload
	revision uint64
}

func NewVerifier(trust TrustRoot, signed SignedKeyset, nowMs int64) (*Verifier, error) {
	payload, err := VerifyKeyset(signed, trust, nowMs, trust.MinRevision)
	if err != nil {
		return nil, err
	}
	return &Verifier{trust: trust, signed: signed, payload: payload, revision: payload.Revision}, nil
}

// UpdateKeyset accepts a new root-signed keyset revision. Equal revision is
// idempotent only for identical payload; lower or conflicting revisions fail.
func (v *Verifier) UpdateKeyset(signed SignedKeyset, nowMs int64) error {
	if v == nil {
		return fmt.Errorf("%w: nil verifier", ErrKeysetInvalid)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	payload, err := decodeSignedKeyset(signed, v.trust, nowMs)
	if err != nil {
		return err
	}
	if payload.Revision < v.revision || payload.Revision < v.trust.MinRevision {
		return fmt.Errorf("%w: keyset revision", ErrKeysetStale)
	}
	if payload.Revision == v.revision {
		if signed.PayloadB64 != v.signed.PayloadB64 || signed.RootSignatureB64 != v.signed.RootSignatureB64 {
			return fmt.Errorf("%w: same revision different keyset", ErrKeysetStale)
		}
		return nil
	}
	v.signed = signed
	v.payload = payload
	v.revision = payload.Revision
	return nil
}

func (v *Verifier) Revision() uint64 {
	if v == nil {
		return 0
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.revision
}

// KeyFor returns a non-revoked verification key for domain, or nil.
func (v *Verifier) KeyFor(keyID, domain string) (ed25519.PublicKey, error) {
	if v == nil {
		return nil, fmt.Errorf("%w: nil verifier", ErrKeysetInvalid)
	}
	v.mu.RLock()
	defer v.mu.RUnlock()
	for _, key := range v.payload.Keys {
		if key.KeyID != keyID {
			continue
		}
		if key.Revoked || key.Domain != domain {
			return nil, fmt.Errorf("%w: key revoked or wrong domain", ErrKeysetInvalid)
		}
		raw, err := decodeB64Strict(key.PublicKeyB64)
		if err != nil || len(raw) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("%w: key public bytes", ErrKeysetInvalid)
		}
		return ed25519.PublicKey(raw), nil
	}
	return nil, fmt.Errorf("%w: unknown key id", ErrKeysetInvalid)
}

// SignEnvelope signs payload bytes with a domain-separated Ed25519 key.
func SignEnvelope(schema, domain string, payload []byte, key *SigningKey) (Envelope, error) {
	if key == nil || key.Domain != domain || len(payload) == 0 || schema == "" {
		return Envelope{}, fmt.Errorf("%w: envelope signer", ErrInvalid)
	}
	sig := ed25519.Sign(key.Private, SignInput(domain, payload))
	return Envelope{Schema: schema, PayloadB64: base64.StdEncoding.EncodeToString(payload), KeyID: key.KeyID, SignatureB64: base64.StdEncoding.EncodeToString(sig)}, nil
}

// VerifyEnvelope verifies envelope schema, key/domain/revocation and signature
// and returns the exact decoded payload bytes.
func (v *Verifier) VerifyEnvelope(env Envelope, expectedSchema, domain string) ([]byte, error) {
	if v == nil || env.Schema != expectedSchema || !validHex256(env.KeyID) {
		return nil, fmt.Errorf("%w: envelope schema/key", ErrInvalid)
	}
	pub, err := v.KeyFor(env.KeyID, domain)
	if err != nil {
		return nil, err
	}
	payload, err := decodeB64Strict(env.PayloadB64)
	if err != nil {
		return nil, fmt.Errorf("%w: envelope payload", ErrInvalid)
	}
	sig, err := decodeB64Strict(env.SignatureB64)
	if err != nil || len(sig) != ed25519.SignatureSize || !ed25519.Verify(pub, SignInput(domain, payload), sig) {
		return nil, fmt.Errorf("%w: envelope signature", ErrGrantInvalid)
	}
	return payload, nil
}

// ValidateEnvelopeShape checks schema/base64/canonical encoding and signature
// size without verifying a keyset signature. Used for strict wire framing.
func ValidateEnvelopeShape(env Envelope, expectedSchema string) error {
	if env.Schema != expectedSchema || !validHex256(env.KeyID) {
		return fmt.Errorf("%w: envelope schema/key", ErrInvalid)
	}
	if _, err := decodeB64Strict(env.PayloadB64); err != nil {
		return fmt.Errorf("%w: envelope payload", ErrInvalid)
	}
	sig, err := decodeB64Strict(env.SignatureB64)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("%w: envelope signature", ErrInvalid)
	}
	return nil
}

// GrantSHA256 is SHA-256 over decoded payload_b64 bytes, per B0.
func GrantSHA256(payloadB64 string) (string, []byte, error) {
	raw, err := decodeB64Strict(payloadB64)
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), raw, nil
}

// GrantNonceHash is SHA-256 over UTF-8 bytes of grant.nonce, per t189 ack.
func GrantNonceHash(nonce string) string {
	sum := sha256.Sum256([]byte(nonce))
	return hex.EncodeToString(sum[:])
}
