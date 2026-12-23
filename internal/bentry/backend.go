package bentry

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
)

// BackendEntry explicitly binds one approved loopback backend to a node/unit and
// the current world/ownership/authority/route/mapping identity. There are no
// wildcards or owner guesses; a stale/ambiguous/absent entry fails closed.
type BackendEntry struct {
	OwnerNode        string `json:"owner_node"`
	UnitID           string `json:"unit_id"`
	EntryWorld       string `json:"entry_world"`
	PRAWorld         string `json:"pr_a_world"`
	OwnershipEpoch   uint64 `json:"ownership_epoch"`
	AuthorityVersion uint64 `json:"authority_version"`
	RouteVersion     uint64 `json:"route_version"`
	MappingRevision  uint64 `json:"mapping_revision"`
	BackendServer    string `json:"backend_server"`
}

type BackendQuery struct {
	OwnerNode        string
	UnitID           string
	EntryWorld       string
	PRAWorld         string
	OwnershipEpoch   uint64
	AuthorityVersion uint64
	RouteVersion     uint64
	MappingRevision  uint64
}

type BackendBinding struct {
	BackendServer string
	MapRevision   uint64
	MapHash       string
	Entry         BackendEntry
}

type BackendMap struct {
	mu       sync.RWMutex
	revision uint64
	entries  map[string]BackendEntry
	hash     string
}

func backendKey(ownerNode, unitID string) string { return ownerNode + "\x00" + unitID }

func backendMapHash(revision uint64, entries map[string]BackendEntry) string {
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	fmt.Fprintf(h, "loom.entry.b.backendmap.v1\x00%d\x00", revision)
	for _, k := range keys {
		e := entries[k]
		fmt.Fprintf(h, "%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%d\x00%d\x00%d\x00%s\x00",
			k, e.OwnerNode, e.UnitID, e.EntryWorld, e.PRAWorld, e.OwnershipEpoch, e.AuthorityVersion, e.RouteVersion, e.MappingRevision, e.BackendServer)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// NewBackendMap validates all explicit entries, rejects duplicates/ambiguity,
// invalid loopback backends or zero binding epochs, and computes the map hash.
func NewBackendMap(revision uint64, entries []BackendEntry) (*BackendMap, error) {
	if revision == 0 || len(entries) == 0 {
		return nil, fmt.Errorf("%w: backend map revision/entries", ErrInvalid)
	}
	built := make(map[string]BackendEntry, len(entries))
	for _, entry := range entries {
		if !validID(entry.OwnerNode) || !validID(entry.UnitID) || !validWorld(entry.EntryWorld) || !validWorld(entry.PRAWorld) ||
			entry.OwnershipEpoch == 0 || entry.AuthorityVersion == 0 || entry.RouteVersion == 0 || entry.MappingRevision == 0 {
			return nil, fmt.Errorf("%w: backend entry binding", ErrInvalid)
		}
		if err := ValidateLoopbackBackend(entry.BackendServer); err != nil {
			return nil, err
		}
		key := backendKey(entry.OwnerNode, entry.UnitID)
		if _, dup := built[key]; dup {
			return nil, fmt.Errorf("%w: duplicate/ambiguous backend entry for node/unit", ErrInvalid)
		}
		built[key] = entry
	}
	return &BackendMap{revision: revision, entries: built, hash: backendMapHash(revision, built)}, nil
}

// Resolve requires an exact world/owner/unit/epoch/authority/route/mapping match
// and a matching map hash. It never falls back to another node/unit entry.
func (m *BackendMap) Resolve(q BackendQuery) (BackendBinding, error) {
	if m == nil {
		return BackendBinding{}, fmt.Errorf("%w: nil backend map", ErrBackendUnavailable)
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.revision == 0 || !validID(q.OwnerNode) || !validID(q.UnitID) || !validWorld(q.EntryWorld) || !validWorld(q.PRAWorld) ||
		q.OwnershipEpoch == 0 || q.AuthorityVersion == 0 || q.RouteVersion == 0 || q.MappingRevision == 0 {
		return BackendBinding{}, fmt.Errorf("%w: backend query incomplete", ErrBackendUnavailable)
	}
	if backendMapHash(m.revision, m.entries) != m.hash {
		return BackendBinding{}, fmt.Errorf("%w: backend map hash/tamper", ErrBackendUnavailable)
	}
	entry, ok := m.entries[backendKey(q.OwnerNode, q.UnitID)]
	if !ok {
		return BackendBinding{}, fmt.Errorf("%w: no entry for node/unit", ErrBackendUnavailable)
	}
	if entry != (BackendEntry{
		OwnerNode: q.OwnerNode, UnitID: q.UnitID, EntryWorld: q.EntryWorld, PRAWorld: q.PRAWorld,
		OwnershipEpoch: q.OwnershipEpoch, AuthorityVersion: q.AuthorityVersion, RouteVersion: q.RouteVersion, MappingRevision: q.MappingRevision,
		BackendServer: entry.BackendServer,
	}) {
		return BackendBinding{}, fmt.Errorf("%w: backend entry binding mismatch", ErrBackendUnavailable)
	}
	if err := ValidateLoopbackBackend(entry.BackendServer); err != nil {
		return BackendBinding{}, fmt.Errorf("%w: %v", ErrBackendUnavailable, err)
	}
	return BackendBinding{BackendServer: entry.BackendServer, MapRevision: m.revision, MapHash: m.hash, Entry: entry}, nil
}

func (m *BackendMap) Revision() uint64 {
	if m == nil {
		return 0
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.revision
}

func (m *BackendMap) Hash() string {
	if m == nil {
		return ""
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.hash
}

// RefreshEntry advances only the authority/route projection versions of an
// existing binding after a same-owner, same-epoch lease renewal. It refuses to
// change owner, unit, world, ownership epoch, mapping revision or backend
// server (those still require an explicit launcher rebuild/restart) and refuses
// stale authority/route versions. The map hash is recomputed atomically.
func (m *BackendMap) RefreshEntry(entry BackendEntry) error {
	if m == nil {
		return fmt.Errorf("%w: nil backend map", ErrBackendUnavailable)
	}
	if !validID(entry.OwnerNode) || !validID(entry.UnitID) || !validWorld(entry.EntryWorld) || !validWorld(entry.PRAWorld) ||
		entry.OwnershipEpoch == 0 || entry.AuthorityVersion == 0 || entry.RouteVersion == 0 || entry.MappingRevision == 0 {
		return fmt.Errorf("%w: refresh entry binding", ErrInvalid)
	}
	if err := ValidateLoopbackBackend(entry.BackendServer); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	key := backendKey(entry.OwnerNode, entry.UnitID)
	old, ok := m.entries[key]
	if !ok {
		return fmt.Errorf("%w: refresh requires an existing binding", ErrBackendUnavailable)
	}
	if old.OwnerNode != entry.OwnerNode || old.UnitID != entry.UnitID || old.EntryWorld != entry.EntryWorld || old.PRAWorld != entry.PRAWorld ||
		old.OwnershipEpoch != entry.OwnershipEpoch || old.MappingRevision != entry.MappingRevision || old.BackendServer != entry.BackendServer {
		return fmt.Errorf("%w: static backend binding changed", ErrBackendUnavailable)
	}
	if entry.AuthorityVersion < old.AuthorityVersion || entry.RouteVersion < old.RouteVersion {
		return fmt.Errorf("%w: stale backend version refresh", ErrBackendUnavailable)
	}
	m.entries[key] = entry
	m.hash = backendMapHash(m.revision, m.entries)
	return nil
}
