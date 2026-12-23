package bentry

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

const SchemaWhitelist = "loom.entry.b.whitelist/v1"

const maxWhitelistBytes = 1 << 20

type WhitelistEntry struct {
	PlayerUUID string `json:"player_uuid"`
	EntryWorld string `json:"entry_world"`
}

type whitelistFile struct {
	Schema       string           `json:"schema"`
	IdentityMode string           `json:"identity_mode"`
	Entries      []WhitelistEntry `json:"entries"`
}

// Whitelist is a read-only, default-deny UUID+entry_world allowlist with atomic
// reload. It is bound to one identity_mode namespace (offline canonical UUIDs
// or optional online Mojang UUIDs); cross-mode authorization is impossible. A
// reload/parse failure invalidates the snapshot (fail closed); it never falls
// back to a previous, empty, or other-mode allowlist.
type Whitelist struct {
	mu      sync.RWMutex
	entries map[string]map[string]struct{}
	path    string
	mode    IdentityMode
	valid   bool
}

func buildWhitelist(entries []WhitelistEntry) (map[string]map[string]struct{}, error) {
	if len(entries) == 0 {
		return nil, fmt.Errorf("%w: empty whitelist", ErrInvalid)
	}
	out := map[string]map[string]struct{}{}
	for _, entry := range entries {
		if !validUUID(entry.PlayerUUID) || !validWorld(entry.EntryWorld) {
			return nil, fmt.Errorf("%w: whitelist entry", ErrInvalid)
		}
		if out[entry.PlayerUUID] == nil {
			out[entry.PlayerUUID] = map[string]struct{}{}
		}
		out[entry.PlayerUUID][entry.EntryWorld] = struct{}{}
	}
	return out, nil
}

// NewWhitelist constructs an in-memory whitelist bound to mode (tests/reload
// snapshots).
func NewWhitelist(mode IdentityMode, entries []WhitelistEntry) (*Whitelist, error) {
	if mode != IdentityOffline && mode != IdentityOnline {
		return nil, fmt.Errorf("%w: whitelist identity mode", ErrInvalid)
	}
	built, err := buildWhitelist(entries)
	if err != nil {
		return nil, err
	}
	return &Whitelist{entries: built, mode: mode, valid: true}, nil
}

// LoadWhitelistFile loads a whitelist JSON snapshot. The file must be a
// regular non-symlink file; malformed/unknown/duplicate JSON fails closed.
func LoadWhitelistFile(path string) (*Whitelist, error) {
	w := &Whitelist{path: filepath.Clean(path)}
	if err := w.Reload(); err != nil {
		return nil, err
	}
	return w, nil
}

func readWhitelistSnapshot(path string) (IdentityMode, []WhitelistEntry, error) {
	if path == "" {
		return "", nil, fmt.Errorf("%w: whitelist path required", ErrInvalid)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return "", nil, fmt.Errorf("whitelist unavailable: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return "", nil, fmt.Errorf("whitelist must be a regular non-symlink file")
	}
	if info.Size() <= 0 || info.Size() > maxWhitelistBytes {
		return "", nil, fmt.Errorf("whitelist size out of bounds")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", nil, fmt.Errorf("whitelist unreadable: %w", err)
	}
	var file whitelistFile
	if err := DecodeStrictJSON(raw, &file); err != nil {
		return "", nil, fmt.Errorf("whitelist malformed: %w", err)
	}
	if file.Schema != SchemaWhitelist {
		return "", nil, fmt.Errorf("whitelist schema mismatch")
	}
	mode := IdentityMode(file.IdentityMode)
	if mode != IdentityOffline && mode != IdentityOnline {
		return "", nil, fmt.Errorf("whitelist identity_mode must be offline or online")
	}
	if _, err := buildWhitelist(file.Entries); err != nil {
		return "", nil, err
	}
	return mode, file.Entries, nil
}

// Reload atomically swaps in a newly parsed whitelist. On any error it marks
// the whitelist invalid so all subsequent checks fail closed; callers may
// retry Reload after fixing the source.
func (w *Whitelist) Reload() error {
	if w == nil {
		return fmt.Errorf("%w: nil whitelist", ErrInvalid)
	}
	mode, entries, err := readWhitelistSnapshot(w.path)
	if err != nil {
		w.mu.Lock()
		w.valid = false
		w.entries = nil
		w.mu.Unlock()
		return err
	}
	built, err := buildWhitelist(entries)
	if err != nil {
		w.mu.Lock()
		w.valid = false
		w.entries = nil
		w.mu.Unlock()
		return err
	}
	w.mu.Lock()
	w.entries = built
	w.mode = mode
	w.valid = true
	w.mu.Unlock()
	return nil
}

// Mode reports the identity-mode namespace of the current snapshot (or empty
// when invalid/unavailable).
func (w *Whitelist) Mode() IdentityMode {
	if w == nil {
		return ""
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if !w.valid {
		return ""
	}
	return w.mode
}

// AllowedForMode is exact UUID+entry_world membership in the requested
// identity-mode namespace; default-deny and fail-closed when invalid or when
// the snapshot is for another mode (no cross-mode authorization/fallback).
func (w *Whitelist) AllowedForMode(mode IdentityMode, playerUUID, entryWorld string) bool {
	if w == nil || (mode != IdentityOffline && mode != IdentityOnline) {
		return false
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if !w.valid || w.entries == nil || w.mode != mode || !validUUID(playerUUID) || !validWorld(entryWorld) {
		return false
	}
	_, ok := w.entries[playerUUID][entryWorld]
	return ok
}

// Allowed keeps the simple offline-default convenience path for callers that
// already validated the service identity mode.
func (w *Whitelist) Allowed(playerUUID, entryWorld string) bool {
	return w.AllowedForMode(IdentityOffline, playerUUID, entryWorld)
}
