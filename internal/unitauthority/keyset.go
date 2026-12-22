package unitauthority

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
)

const (
	keyringFile = "authority-keys.json"
	keysetFile  = "authority-keyset.json"
)

type AuthorityKeyInfo struct {
	KeyID        string `json:"key_id"`
	PublicKeyHex string `json:"public_key_hex"`
	Status       string `json:"status"`
	NotBeforeMs  int64  `json:"not_before_ms"`
	NotAfterMs   int64  `json:"not_after_ms"`
}

type AuthorityKeySet struct {
	Version     uint64             `json:"version"`
	AuthorityID string             `json:"authority_id"`
	Keys        []AuthorityKeyInfo `json:"keys"`
}

type keyringEntry struct {
	KeyID   string `json:"key_id"`
	SeedHex string `json:"seed_hex"`
	Status  string `json:"status"`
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

func (s *TokenSigner) keySetLocked() AuthorityKeySet {
	ks := AuthorityKeySet{Version: s.keysetVersion, AuthorityID: s.authorityID}
	ids := make([]string, 0, len(s.keys))
	for id := range s.keys {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		k := s.keys[id]
		ks.Keys = append(ks.Keys, AuthorityKeyInfo{KeyID: id, PublicKeyHex: hex.EncodeToString(k.pub), Status: k.status, NotBeforeMs: 0, NotAfterMs: 0})
	}
	return ks
}

func (s *TokenSigner) KeySet() AuthorityKeySet {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.keySetLocked()
}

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
		ring.Keys = append(ring.Keys, keyringEntry{KeyID: id, SeedHex: hex.EncodeToString(k.seed), Status: k.status})
	}
	if err := persist.WriteJSON(filepath.Join(s.root, keyringFile), ring); err != nil {
		return err
	}
	// Public keyset contains no private material.
	ks := s.keySetLocked()
	return persist.WriteJSON(filepath.Join(s.root, keysetFile), ks)
}

func loadOrCreateTokenSigner(root, authorityID string, seed []byte) (*TokenSigner, error) {
	if root == "" {
		return NewTokenSigner(authorityID, seed)
	}
	if authorityID == "" {
		authorityID = "b1-w05-authority"
	}
	ringPath := filepath.Join(root, keyringFile)
	keysetPath := filepath.Join(root, keysetFile)
	ringExists := fileExists(ringPath)
	keysetExists := fileExists(keysetPath)
	if ringExists != keysetExists {
		return nil, fmt.Errorf("authority key material incomplete: keyring=%v keyset=%v", ringExists, keysetExists)
	}
	if !ringExists {
		s := &TokenSigner{authorityID: authorityID, keys: map[string]*signingKey{}, root: root}
		if err := s.addKey(seed, true); err != nil {
			return nil, err
		}
		return s, nil
	}
	var ring keyringFileData
	if err := persist.ReadJSON(ringPath, &ring); err != nil {
		return nil, err
	}
	if ring.Version != 1 || ring.AuthorityID != authorityID || ring.Current == "" || len(ring.Keys) == 0 {
		return nil, ErrTokenInvalid
	}
	s := &TokenSigner{authorityID: authorityID, keys: map[string]*signingKey{}, current: ring.Current, keysetVersion: ring.KeysetVersion, root: root}
	for _, e := range ring.Keys {
		seedBytes, err := hex.DecodeString(e.SeedHex)
		if err != nil {
			return nil, ErrTokenInvalid
		}
		priv, pub, id := deriveKey(seedBytes)
		if id != e.KeyID || (e.Status != "active" && e.Status != "verify_only" && e.Status != "revoked") {
			return nil, ErrTokenInvalid
		}
		s.keys[id] = &signingKey{priv: priv, pub: pub, status: e.Status, seed: seedBytes}
	}
	cur, ok := s.keys[s.current]
	if !ok || cur.status != "active" {
		return nil, ErrTokenInvalid
	}
	// Verify public keyset matches keyring.
	var ks AuthorityKeySet
	if err := persist.ReadJSON(keysetPath, &ks); err != nil {
		return nil, err
	}
	if ks.Version != s.keysetVersion || ks.AuthorityID != authorityID || len(ks.Keys) != len(s.keys) {
		return nil, ErrTokenInvalid
	}
	for _, k := range s.keys {
		found := false
		for _, p := range ks.Keys {
			if p.KeyID == hex.EncodeToString(sha256Sum(k.pub)) && p.PublicKeyHex == hex.EncodeToString(k.pub) && p.Status == k.status {
				found = true
			}
		}
		if !found {
			return nil, ErrTokenInvalid
		}
	}
	return s, nil
}

func fileExists(path string) bool { _, err := os.Stat(path); return err == nil }

func sha256Sum(pub []byte) []byte { sum := sha256.Sum256(pub); return sum[:] }

// Remove unused time import if no timestamp fields are populated yet.
var _ = time.Now
