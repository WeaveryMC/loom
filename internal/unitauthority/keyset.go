package unitauthority

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
)

const (
	keyringFile     = "authority-keys.json"
	keysetFile      = "authority-keyset.json"
	rootPrivateFile = "authority-root.json"
	rootPublicFile  = "authority-root-public.json"
)

type AuthorityKeyInfo struct {
	KeyID        string `json:"key_id"`
	PublicKeyHex string `json:"public_key_hex"`
	Status       string `json:"status"`
	NotBeforeMs  int64  `json:"not_before_ms"`
	NotAfterMs   int64  `json:"not_after_ms"`
}

// AuthorityKeySet is signed by the pinned authority root key. RootKeyID is the
// trust anchor id; SignatureHex covers the canonical JSON of this message with
// SignatureHex empty. Keyset Version/RootKeyID/SignedAtMs are signed too.
type AuthorityKeySet struct {
	Version      uint64             `json:"version"`
	AuthorityID  string             `json:"authority_id"`
	RootKeyID    string             `json:"root_key_id"`
	SignedAtMs   int64              `json:"signed_at_ms"`
	Keys         []AuthorityKeyInfo `json:"keys"`
	SignatureHex string             `json:"signature_hex"`
}

type rootPublicInfo struct {
	RootKeyID    string `json:"root_key_id"`
	PublicKeyHex string `json:"public_key_hex"`
}

type rootPrivateInfo struct {
	RootKeyID    string `json:"root_key_id"`
	PublicKeyHex string `json:"public_key_hex"`
	SeedHex      string `json:"seed_hex"`
}

type keyringEntry struct {
	KeyID       string `json:"key_id"`
	SeedHex     string `json:"seed_hex"`
	Status      string `json:"status"`
	NotBeforeMs int64  `json:"not_before_ms"`
	NotAfterMs  int64  `json:"not_after_ms"`
}

type keyringFileData struct {
	Version       int            `json:"version"`
	AuthorityID   string         `json:"authority_id"`
	Current       string         `json:"current"`
	KeysetVersion uint64         `json:"keyset_version"`
	Keys          []keyringEntry `json:"keys"`
}

func deriveKey(seed []byte) (ed25519.PrivateKey, ed25519.PublicKey, string) {
	keySeed := sha256.Sum256(append([]byte("b1-w05-token-key:"), seed...))
	priv := ed25519.NewKeyFromSeed(keySeed[:])
	pub := priv.Public().(ed25519.PublicKey)
	sum := sha256.Sum256(pub)
	return priv, pub, hex.EncodeToString(sum[:])
}

func deriveRoot(seed []byte) (ed25519.PrivateKey, ed25519.PublicKey, string) {
	if len(seed) == 0 {
		sum := sha256.Sum256([]byte(fmt.Sprintf("root-seed-%d", time.Now().UnixNano())))
		seed = sum[:]
	}
	keySeed := sha256.Sum256(append([]byte("b1-w05-root-key:"), seed...))
	priv := ed25519.NewKeyFromSeed(keySeed[:])
	pub := priv.Public().(ed25519.PublicKey)
	sum := sha256.Sum256(pub)
	return priv, pub, hex.EncodeToString(sum[:])
}

func (s *TokenSigner) keySetLocked(now time.Time) AuthorityKeySet {
	ks := AuthorityKeySet{Version: s.keysetVersion, AuthorityID: s.authorityID, RootKeyID: s.rootKeyID, SignedAtMs: now.UnixMilli()}
	ids := make([]string, 0, len(s.keys))
	for id := range s.keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		k := s.keys[id]
		ks.Keys = append(ks.Keys, AuthorityKeyInfo{KeyID: id, PublicKeyHex: hex.EncodeToString(k.pub), Status: k.status, NotBeforeMs: k.notBeforeMs, NotAfterMs: k.notAfterMs})
	}
	if len(s.rootPriv) == ed25519.PrivateKeySize {
		copyKS := ks
		copyKS.SignatureHex = ""
		b, _ := json.Marshal(copyKS)
		ks.SignatureHex = hex.EncodeToString(ed25519.Sign(s.rootPriv, b))
	}
	return ks
}

func (s *TokenSigner) KeySet() AuthorityKeySet {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keySetLocked(time.Now())
}

// VerifyAuthorityKeySet verifies the signed keyset against a pinned root key
// (independent trust anchor file). Unknown root/version/key or bad signature
// fails closed.
func VerifyAuthorityKeySet(ks AuthorityKeySet, pinnedRootID, pinnedRootPublicHex string) error {
	if ks.AuthorityID == "" || ks.RootKeyID == "" || ks.RootKeyID != pinnedRootID || ks.SignedAtMs <= 0 || ks.SignatureHex == "" {
		return ErrTokenInvalid
	}
	pub, err := hex.DecodeString(pinnedRootPublicHex)
	if err != nil || len(pub) != ed25519.PublicKeySize {
		return ErrTokenInvalid
	}
	sum := sha256.Sum256(pub)
	if hex.EncodeToString(sum[:]) != pinnedRootID {
		return ErrTokenInvalid
	}
	sig, err := hex.DecodeString(ks.SignatureHex)
	if err != nil || len(sig) != ed25519.SignatureSize {
		return ErrTokenInvalid
	}
	copyKS := ks
	copyKS.SignatureHex = ""
	b, err := json.Marshal(copyKS)
	if err != nil {
		return ErrTokenInvalid
	}
	if !ed25519.Verify(ed25519.PublicKey(pub), b, sig) {
		return ErrTokenInvalid
	}
	if len(ks.Keys) == 0 {
		return ErrTokenInvalid
	}
	seen := map[string]bool{}
	for _, k := range ks.Keys {
		if k.KeyID == "" || k.KeyID != hex.EncodeToString(sha256Bytes(mustHex(k.PublicKeyHex))) || k.NotBeforeMs <= 0 || k.NotAfterMs <= k.NotBeforeMs {
			return ErrTokenInvalid
		}
		if k.Status != "active" && k.Status != "verify_only" && k.Status != "revoked" {
			return ErrTokenInvalid
		}
		if seen[k.KeyID] {
			return ErrTokenInvalid
		}
		seen[k.KeyID] = true
	}
	return nil
}

func mustHex(s string) []byte     { b, _ := hex.DecodeString(s); return b }
func sha256Bytes(b []byte) []byte { sum := sha256.Sum256(b); return sum[:] }

func (s *TokenSigner) persistLocked() error {
	if s.root == "" {
		return nil
	}
	ring := keyringFileData{Version: 1, AuthorityID: s.authorityID, Current: s.current, KeysetVersion: s.keysetVersion}
	ids := make([]string, 0, len(s.keys))
	for id := range s.keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		k := s.keys[id]
		ring.Keys = append(ring.Keys, keyringEntry{KeyID: id, SeedHex: hex.EncodeToString(k.seed), Status: k.status, NotBeforeMs: k.notBeforeMs, NotAfterMs: k.notAfterMs})
	}
	if err := persist.WriteJSON(filepath.Join(s.root, keyringFile), ring); err != nil {
		return err
	}
	rootPriv := rootPrivateInfo{RootKeyID: s.rootKeyID, PublicKeyHex: hex.EncodeToString(s.rootPub), SeedHex: hex.EncodeToString(s.rootSeed)}
	if err := persist.WriteJSON(filepath.Join(s.root, rootPrivateFile), rootPriv); err != nil {
		return err
	}
	if err := persist.WriteJSON(filepath.Join(s.root, rootPublicFile), rootPublicInfo{RootKeyID: s.rootKeyID, PublicKeyHex: hex.EncodeToString(s.rootPub)}); err != nil {
		return err
	}
	if err := os.Chmod(filepath.Join(s.root, rootPublicFile), 0o644); err != nil {
		return err
	}
	ks := s.keySetLocked(time.Now())
	if err := persist.WriteJSON(filepath.Join(s.root, keysetFile), ks); err != nil {
		return err
	}
	return os.Chmod(filepath.Join(s.root, keysetFile), 0o644)
}

func loadOrCreateTokenSigner(root, authorityID string, seed []byte) (*TokenSigner, error) {
	if root == "" {
		return NewTokenSigner(authorityID, seed)
	}
	if authorityID == "" {
		authorityID = "b1-w05-authority"
	}
	paths := []string{filepath.Join(root, keyringFile), filepath.Join(root, keysetFile), filepath.Join(root, rootPrivateFile), filepath.Join(root, rootPublicFile)}
	present := 0
	for _, p := range paths {
		if fileExists(p) {
			present++
		}
	}
	if present != 0 && present != len(paths) {
		return nil, fmt.Errorf("authority key material incomplete: %d/%d files present", present, len(paths))
	}
	if present == 0 {
		rootPriv, rootPub, rootID := deriveRoot(seed)
		s := &TokenSigner{authorityID: authorityID, keys: map[string]*signingKey{}, root: root, rootPriv: rootPriv, rootPub: rootPub, rootKeyID: rootID, rootSeed: append([]byte(nil), seed...)}
		if len(s.rootSeed) == 0 {
			s.rootSeed = []byte("root-generated")
		}
		if err := s.addKey(seed, true); err != nil {
			return nil, err
		}
		return s, nil
	}
	var rootPub rootPublicInfo
	if err := persist.ReadJSON(filepath.Join(root, rootPublicFile), &rootPub); err != nil {
		return nil, err
	}
	var rootPriv rootPrivateInfo
	if err := persist.ReadJSON(filepath.Join(root, rootPrivateFile), &rootPriv); err != nil {
		return nil, err
	}
	rootSeed, err := hex.DecodeString(rootPriv.SeedHex)
	if err != nil {
		return nil, ErrTokenInvalid
	}
	priv, pub, id := deriveRoot(rootSeed)
	if id != rootPriv.RootKeyID || id != rootPub.RootKeyID || hex.EncodeToString(pub) != rootPriv.PublicKeyHex || hex.EncodeToString(pub) != rootPub.PublicKeyHex {
		return nil, ErrTokenInvalid
	}
	var ring keyringFileData
	if err := persist.ReadJSON(filepath.Join(root, keyringFile), &ring); err != nil {
		return nil, err
	}
	if ring.Version != 1 || ring.AuthorityID != authorityID || ring.Current == "" || len(ring.Keys) == 0 {
		return nil, ErrTokenInvalid
	}
	s := &TokenSigner{authorityID: authorityID, keys: map[string]*signingKey{}, current: ring.Current, keysetVersion: ring.KeysetVersion, root: root,
		rootPriv: priv, rootPub: pub, rootKeyID: id, rootSeed: rootSeed}
	for _, e := range ring.Keys {
		seedBytes, err := hex.DecodeString(e.SeedHex)
		if err != nil {
			return nil, ErrTokenInvalid
		}
		kpriv, kpub, kid := deriveKey(seedBytes)
		if kid != e.KeyID || (e.Status != "active" && e.Status != "verify_only" && e.Status != "revoked") || e.NotBeforeMs <= 0 || e.NotAfterMs <= e.NotBeforeMs {
			return nil, ErrTokenInvalid
		}
		s.keys[kid] = &signingKey{priv: kpriv, pub: kpub, status: e.Status, seed: seedBytes, notBeforeMs: e.NotBeforeMs, notAfterMs: e.NotAfterMs}
	}
	cur, ok := s.keys[s.current]
	if !ok || cur.status != "active" {
		return nil, ErrTokenInvalid
	}
	var ks AuthorityKeySet
	if err := persist.ReadJSON(filepath.Join(root, keysetFile), &ks); err != nil {
		return nil, err
	}
	if err := VerifyAuthorityKeySet(ks, rootPub.RootKeyID, rootPub.PublicKeyHex); err != nil {
		return nil, err
	}
	if ks.AuthorityID != authorityID || ks.Version != s.keysetVersion || len(ks.Keys) != len(s.keys) {
		return nil, ErrTokenInvalid
	}
	for _, p := range ks.Keys {
		k, ok := s.keys[p.KeyID]
		if !ok || p.PublicKeyHex != hex.EncodeToString(k.pub) || p.Status != k.status || p.NotBeforeMs != k.notBeforeMs || p.NotAfterMs != k.notAfterMs {
			return nil, ErrTokenInvalid
		}
	}
	return s, nil
}

func fileExists(path string) bool { _, err := os.Stat(path); return err == nil }
