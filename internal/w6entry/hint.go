package w6entry

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

const HintDomain = "loom.entry.hint.v1"
const hintSkew = 2 * time.Second
const defaultHintTTL = 5 * time.Second

type HintKeyInfo struct {
	KeyID        string `json:"key_id"`
	PublicKeyHex string `json:"public_key_hex"`
	Status       string `json:"status"`
	NotBeforeMs  int64  `json:"not_before_ms"`
	NotAfterMs   int64  `json:"not_after_ms"`
}

type HintKeySet struct {
	Version      uint64        `json:"version"`
	Issuer       string        `json:"issuer"`
	SignedAtMs   int64         `json:"signed_at_ms"`
	Keys         []HintKeyInfo `json:"keys"`
	SignatureHex string        `json:"signature_hex"`
}

// HintTrustRoot is the out-of-band pinned entry-hint root; it is deliberately
// separate from the W1 authority token keyset.
type HintTrustRoot struct {
	Issuer        string `json:"issuer"`
	RootKeyID     string `json:"root_key_id"`
	RootPublicHex string `json:"root_public_hex"`
}

type hintSigningKey struct {
	priv        ed25519.PrivateKey
	pub         ed25519.PublicKey
	status      string
	notBeforeMs int64
	notAfterMs  int64
}

type HintIssuer struct {
	mu       sync.Mutex
	issuer   string
	current  string
	keys     map[string]*hintSigningKey
	version  uint64
	rootPriv ed25519.PrivateKey
	rootPub  ed25519.PublicKey
	rootID   string
	now      func() time.Time
}

func hintDerive(label string, seed []byte) (ed25519.PrivateKey, ed25519.PublicKey, string) {
	sum := sha256.Sum256(append([]byte(label), seed...))
	priv := ed25519.NewKeyFromSeed(sum[:])
	pub := priv.Public().(ed25519.PublicKey)
	id := sha256.Sum256(pub)
	return priv, pub, hex.EncodeToString(id[:])
}

func NewHintIssuer(issuer string, seed []byte) (*HintIssuer, error) {
	if issuer == "" || len(seed) == 0 {
		return nil, ErrHintInvalid
	}
	rootPriv, rootPub, rootID := hintDerive("loom.entry.hint.root.v1:", seed)
	h := &HintIssuer{issuer: issuer, keys: map[string]*hintSigningKey{}, rootPriv: rootPriv, rootPub: rootPub, rootID: rootID, now: time.Now}
	priv, pub, id := hintDerive("loom.entry.hint.key.v1:", seed)
	if err := h.addKey(priv, pub, id, true, h.now()); err != nil {
		return nil, err
	}
	return h, nil
}

func (h *HintIssuer) addKey(priv ed25519.PrivateKey, pub ed25519.PublicKey, id string, current bool, now time.Time) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if current {
		for _, k := range h.keys {
			if k.status == "active" {
				k.status = "verify_only"
			}
		}
	}
	status := "verify_only"
	if current {
		status = "active"
	}
	h.keys[id] = &hintSigningKey{priv: priv, pub: pub, status: status, notBeforeMs: now.Add(-time.Hour).UnixMilli(), notAfterMs: now.Add(365 * 24 * time.Hour).UnixMilli()}
	if current {
		h.current = id
	}
	h.version++
	return nil
}

func (h *HintIssuer) RootTrust() HintTrustRoot {
	h.mu.Lock()
	defer h.mu.Unlock()
	return HintTrustRoot{Issuer: h.issuer, RootKeyID: h.rootID, RootPublicHex: hex.EncodeToString(h.rootPub)}
}

func (h *HintIssuer) keySetLocked(now time.Time) HintKeySet {
	ks := HintKeySet{Version: h.version, Issuer: h.issuer, SignedAtMs: now.UnixMilli()}
	for id, k := range h.keys {
		ks.Keys = append(ks.Keys, HintKeyInfo{KeyID: id, PublicKeyHex: hex.EncodeToString(k.pub), Status: k.status, NotBeforeMs: k.notBeforeMs, NotAfterMs: k.notAfterMs})
	}
	sort.Slice(ks.Keys, func(i, j int) bool { return ks.Keys[i].KeyID < ks.Keys[j].KeyID })
	return ks
}

func (h *HintIssuer) KeySet() HintKeySet {
	h.mu.Lock()
	defer h.mu.Unlock()
	ks := h.keySetLocked(h.now())
	signHintKeySet(&ks, h.rootPriv)
	return ks
}

// Rotate adds a new active signing key and keeps old keys verify-only; old
// unexpired hints remain verifiable until revoked/expired.
func (h *HintIssuer) Rotate(seed []byte) error {
	if len(seed) == 0 {
		return ErrHintInvalid
	}
	priv, pub, id := hintDerive("loom.entry.hint.key.v1:", seed)
	return h.addKey(priv, pub, id, true, h.now())
}

func (h *HintIssuer) Revoke(keyID string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	k, ok := h.keys[keyID]
	if !ok {
		return ErrHintInvalid
	}
	k.status = "revoked"
	h.version++
	return nil
}

// Hint is the non-authoritative reconnect hint.
type Hint struct {
	Version          int    `json:"version"`
	Issuer           string `json:"issuer"`
	KeyID            string `json:"key_id"`
	PlayerID         string `json:"player_id"`
	WorldID          string `json:"world_id"`
	Mode             Mode   `json:"mode"`
	UnitID           string `json:"unit_id"`
	OwnerNode        string `json:"owner_node"`
	OwnershipEpoch   uint64 `json:"ownership_epoch"`
	AuthorityVersion uint64 `json:"authority_version"`
	RouteVersion     uint64 `json:"route_version"`
	SessionEpoch     uint64 `json:"session_epoch"`
	IssuedAtMs       int64  `json:"issued_at_ms"`
	ExpiresAtMs      int64  `json:"expires_at_ms"`
	Nonce            string `json:"nonce"`
	SignatureHex     string `json:"signature_hex"`
}

// RouteHint is the public name for the non-authoritative reconnect hint.
type RouteHint = Hint

func hintSigningBytes(h Hint) ([]byte, error) {
	if h.Issuer == "" || strings.ContainsAny(h.Issuer, "\r\n") {
		return nil, ErrHintInvalid
	}
	cp := h
	cp.SignatureHex = ""
	b, err := json.Marshal(cp)
	if err != nil {
		return nil, ErrHintInvalid
	}
	return append([]byte(HintDomain+"\n"), b...), nil
}

func (h *HintIssuer) SignHint(hint Hint) (Hint, error) {
	h.mu.Lock()
	key := h.keys[h.current]
	issuer := h.issuer
	h.mu.Unlock()
	if key == nil || key.status != "active" {
		return Hint{}, fmt.Errorf("%w: no active hint key", ErrHintInvalid)
	}
	hint.Version = 1
	hint.Issuer = issuer
	hint.KeyID = h.CurrentKeyID()
	hint.SignatureHex = ""
	msg, err := hintSigningBytes(hint)
	if err != nil {
		return Hint{}, err
	}
	hint.SignatureHex = hex.EncodeToString(ed25519.Sign(key.priv, msg))
	return hint, nil
}

func (h *HintIssuer) CurrentKeyID() string { h.mu.Lock(); defer h.mu.Unlock(); return h.current }

func signHintKeySet(ks *HintKeySet, root ed25519.PrivateKey) {
	cp := *ks
	cp.SignatureHex = ""
	b, _ := json.Marshal(cp)
	ks.SignatureHex = hex.EncodeToString(ed25519.Sign(root, b))
}

// VerifyHintKeySet verifies a signed entry hint keyset against the pinned root.
func VerifyHintKeySet(trust HintTrustRoot, ks HintKeySet) error {
	if trust.Issuer == "" || trust.RootKeyID == "" || trust.RootPublicHex == "" {
		return fmt.Errorf("%w: trust root incomplete", ErrHintInvalid)
	}
	if ks.Issuer != trust.Issuer || ks.Version == 0 || ks.SignedAtMs <= 0 || ks.SignatureHex == "" || len(ks.Keys) == 0 {
		return fmt.Errorf("%w: keyset header", ErrHintInvalid)
	}
	pub, err := hex.DecodeString(trust.RootPublicHex)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("%w: root key", ErrHintInvalid)
	}
	idsum := sha256.Sum256(pub)
	if hex.EncodeToString(idsum[:]) != trust.RootKeyID {
		return fmt.Errorf("%w: root key id", ErrHintInvalid)
	}
	sig, err := hex.DecodeString(ks.SignatureHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("%w: keyset signature encoding", ErrHintInvalid)
	}
	cp := ks
	cp.SignatureHex = ""
	b, err := json.Marshal(cp)
	if err != nil || !ed25519.Verify(ed25519.PublicKey(pub), b, sig) {
		return fmt.Errorf("%w: keyset signature", ErrHintInvalid)
	}
	seen := map[string]bool{}
	for _, k := range ks.Keys {
		if k.KeyID == "" || k.PublicKeyHex == "" || seen[k.KeyID] {
			return fmt.Errorf("%w: hint key metadata", ErrHintInvalid)
		}
		decoded, err := hex.DecodeString(k.PublicKeyHex)
		if err != nil || len(decoded) != ed25519.PublicKeySize {
			return fmt.Errorf("%w: hint public key", ErrHintInvalid)
		}
		sum := sha256.Sum256(decoded)
		if hex.EncodeToString(sum[:]) != k.KeyID {
			return fmt.Errorf("%w: hint key id", ErrHintInvalid)
		}
		if k.Status != "active" && k.Status != "verify_only" && k.Status != "revoked" {
			return fmt.Errorf("%w: hint key status", ErrHintInvalid)
		}
		if k.NotBeforeMs <= 0 || k.NotAfterMs <= k.NotBeforeMs {
			return fmt.Errorf("%w: hint key time", ErrHintInvalid)
		}
		seen[k.KeyID] = true
	}
	return nil
}

// HintVerifier holds a pinned root and the latest valid keyset. It rejects
// forged, expired, wrong-issuer/key hints and never treats a hint as authority.
type HintVerifier struct {
	mu     sync.RWMutex
	trust  HintTrustRoot
	ks     HintKeySet
	keys   map[string]HintKeyInfo
	maxTTL time.Duration
}

func NewHintVerifier(trust HintTrustRoot, ks HintKeySet, maxTTL time.Duration) (*HintVerifier, error) {
	if maxTTL <= 0 {
		maxTTL = defaultHintTTL
	}
	v := &HintVerifier{trust: trust, maxTTL: maxTTL}
	if err := v.UpdateKeySet(ks); err != nil {
		return nil, err
	}
	return v, nil
}

func (v *HintVerifier) UpdateKeySet(ks HintKeySet) error {
	if err := VerifyHintKeySet(v.trust, ks); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.ks.Version != 0 && ks.Version < v.ks.Version {
		return fmt.Errorf("%w: keyset rollback", ErrHintInvalid)
	}
	keys := make(map[string]HintKeyInfo, len(ks.Keys))
	for _, k := range ks.Keys {
		keys[k.KeyID] = k
	}
	v.ks = ks
	v.keys = keys
	return nil
}

func (v *HintVerifier) Verify(h Hint, now time.Time) error {
	if h.Version != 1 || h.Issuer == "" || h.KeyID == "" || h.SignatureHex == "" || h.PlayerID == "" || h.WorldID == "" || !h.Mode.valid() || h.UnitID == "" || h.OwnerNode == "" {
		return fmt.Errorf("%w: hint fields", ErrHintInvalid)
	}
	if h.IssuedAtMs <= 0 || h.ExpiresAtMs <= h.IssuedAtMs || h.ExpiresAtMs-h.IssuedAtMs > v.maxTTL.Milliseconds() {
		return fmt.Errorf("%w: hint ttl", ErrHintExpired)
	}
	nowMs := now.UnixMilli()
	if nowMs >= h.ExpiresAtMs || h.IssuedAtMs > nowMs+hintSkew.Milliseconds() {
		return fmt.Errorf("%w: hint time window", ErrHintExpired)
	}
	v.mu.RLock()
	issuer := v.ks.Issuer
	key, ok := v.keys[h.KeyID]
	v.mu.RUnlock()
	if issuer != v.trust.Issuer || h.Issuer != issuer || !ok {
		return fmt.Errorf("%w: hint issuer/key", ErrHintInvalid)
	}
	if key.Status == "revoked" || (key.Status != "active" && key.Status != "verify_only") {
		return fmt.Errorf("%w: hint key status", ErrHintInvalid)
	}
	if nowMs < key.NotBeforeMs || nowMs > key.NotAfterMs {
		return fmt.Errorf("%w: hint key time", ErrHintInvalid)
	}
	sig, err := hex.DecodeString(h.SignatureHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("%w: hint signature encoding", ErrHintInvalid)
	}
	msg, err := hintSigningBytes(h)
	if err != nil {
		return err
	}
	pub, err := hex.DecodeString(key.PublicKeyHex)
	if err != nil || len(pub) != ed25519.PublicKeySize || !ed25519.Verify(ed25519.PublicKey(pub), msg, sig) {
		return fmt.Errorf("%w: hint signature", ErrHintInvalid)
	}
	return nil
}
