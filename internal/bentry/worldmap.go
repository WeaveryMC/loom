package bentry

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
)

// WorldMap is the LV1 explicit versioned entry_world -> pr_a_world mapping.
// No alias, wildcard, prefix, case-folding or client-selected mapping exists.
type WorldMap struct {
	revision uint64
	entries  map[string]string
	hash     string
}

func worldMapHash(revision uint64, entries map[string]string) string {
	keys := make([]string, 0, len(entries))
	for k := range entries {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	h := sha256.New()
	fmt.Fprintf(h, "loom.entry.b.worldmap.v1\x00%d\x00", revision)
	for _, k := range keys {
		fmt.Fprintf(h, "%s\x00%s\x00", k, entries[k])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// NewWorldMap validates an explicit mapping; duplicate/alias targets and any
// wildcard/glob token are rejected.
func NewWorldMap(revision uint64, mapping map[string]string) (*WorldMap, error) {
	if revision == 0 || len(mapping) == 0 {
		return nil, fmt.Errorf("%w: world map revision/entries", ErrInvalid)
	}
	entries := make(map[string]string, len(mapping))
	targets := map[string]string{}
	for entryWorld, prAWorld := range mapping {
		if !validWorld(entryWorld) || !validWorld(prAWorld) {
			return nil, fmt.Errorf("%w: world map entry", ErrInvalid)
		}
		if _, exists := entries[entryWorld]; exists {
			return nil, fmt.Errorf("%w: duplicate entry world", ErrInvalid)
		}
		if previous, exists := targets[prAWorld]; exists && previous != entryWorld {
			return nil, fmt.Errorf("%w: alias entry worlds %q and %q to same PR A world", ErrInvalid, previous, entryWorld)
		}
		targets[prAWorld] = entryWorld
		entries[entryWorld] = prAWorld
	}
	return &WorldMap{revision: revision, entries: entries, hash: worldMapHash(revision, entries)}, nil
}

func (m *WorldMap) Resolve(entryWorld string) (prAWorld string, revision uint64, ok bool) {
	if m == nil || m.revision == 0 || !validWorld(entryWorld) || m.hash != worldMapHash(m.revision, m.entries) {
		return "", 0, false
	}
	prAWorld, ok = m.entries[entryWorld]
	if !ok || !validWorld(prAWorld) {
		return "", 0, false
	}
	return prAWorld, m.revision, true
}

func (m *WorldMap) Revision() uint64 {
	if m == nil {
		return 0
	}
	return m.revision
}

func (m *WorldMap) Hash() string {
	if m == nil {
		return ""
	}
	return m.hash
}
