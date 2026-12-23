package bentry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/praglobal"
	"github.com/WeaveryMC/loom/internal/w6entry"
)

// RawPRSource returns the complete raw PR A JSON object from the same-host
// loopback endpoint (praglobal.Client.Raw is the production adapter). The B
// service never falls back to status files or global_save.
type RawPRSource interface {
	Raw(ctx context.Context) (map[string]any, error)
}

// PRARaw is the complete raw PR A readiness snapshot consumed by B. All anchor
// and readiness fields are decoded from raw JSON, not from a derived boolean.
type PRARaw struct {
	Schema               string         `json:"schema"`
	Source               string         `json:"source"`
	InstanceID           string         `json:"instance_id"`
	PID                  int64          `json:"pid"`
	RuntimeCommit        string         `json:"runtime_commit"`
	World                string         `json:"world"`
	NodeID               string         `json:"node_id"`
	ObservedAtMs         int64          `json:"observed_at_ms"`
	Ready                bool           `json:"ready"`
	ConfigOK             bool           `json:"config_ok"`
	StartupState         string         `json:"startup_state"`
	StartupAttempts      int            `json:"startup_attempts"`
	StartupError         string         `json:"startup_error"`
	OwnerNode            string         `json:"owner_node"`
	OwnerEpoch           uint64         `json:"owner_epoch"`
	LeaseTerm            uint64         `json:"lease_term"`
	LeaseEpoch           uint64         `json:"lease_epoch"`
	LeaseSequence        uint64         `json:"lease_sequence"`
	LeaseState           string         `json:"lease_state"`
	LeaseExpiresAtMs     int64          `json:"lease_expires_at_ms"`
	LeaseLostCount       int64          `json:"lease_lost_count"`
	Pending              int            `json:"pending"`
	Redirty              int            `json:"redirty"`
	Unconfirmed          int            `json:"unconfirmed"`
	QueueDepth           int            `json:"queue_depth"`
	PendingBytes         int64          `json:"pending_bytes"`
	InFlightPublishes    int            `json:"in_flight_publishes"`
	QueuedFlushPublishes int            `json:"queued_flush_publishes"`
	RejectedPublishes    int64          `json:"rejected_publishes"`
	CoalescedPublishes   int64          `json:"coalesced_publishes"`
	LastSuccessMs        int64          `json:"last_success_ms"`
	LastError            string         `json:"last_error"`
	Config               map[string]any `json:"config"`
	Compat               map[string]any `json:"compat"`
}

var requiredPRARawFields = []string{
	"schema", "source", "instance_id", "pid", "runtime_commit", "world", "node_id",
	"observed_at_ms", "ready", "config_ok", "startup_state", "startup_attempts", "startup_error",
	"owner_node", "owner_epoch", "lease_term", "lease_epoch", "lease_sequence", "lease_state",
	"lease_expires_at_ms", "lease_lost_count", "pending", "redirty", "unconfirmed",
	"queue_depth", "pending_bytes", "in_flight_publishes", "queued_flush_publishes",
	"rejected_publishes", "coalesced_publishes", "last_success_ms", "last_error", "config", "compat",
}

func numberField(value any) (int64, bool) {
	switch v := value.(type) {
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	case float64:
		if v != float64(int64(v)) {
			return 0, false
		}
		return int64(v), true
	case int:
		return int64(v), true
	case int64:
		return v, true
	case uint64:
		if v > uint64(^uint64(0)>>1) {
			return 0, false
		}
		return int64(v), true
	default:
		return 0, false
	}
}

func parseBoolMap(m map[string]any, key string) (bool, bool) {
	value, exists := m[key]
	if !exists {
		return false, false
	}
	b, ok := value.(bool)
	return b, ok
}

// ParsePRARaw independently decodes and validates every raw PR A field needed
// by B. It checks pinned world/commit/node, raw global anchor, confirmed
// last_success freshness, startup/config, lease, pending/redirty/unconfirmed
// and all six raw queue counters. Missing/aggregated-only data is rejected.
func ParsePRARaw(raw map[string]any, expectedWorld, expectedCommit, expectedNode string, now time.Time) (PRARaw, error) {
	if raw == nil {
		return PRARaw{}, fmt.Errorf("%w: nil raw PR A", ErrPRAInvalid)
	}
	for _, key := range requiredPRARawFields {
		if _, ok := raw[key]; !ok {
			return PRARaw{}, fmt.Errorf("%w: missing raw PR A field %s", ErrPRAInvalid, key)
		}
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return PRARaw{}, fmt.Errorf("%w: raw PR A encode", ErrPRAInvalid)
	}
	var fields PRARaw
	if err := DecodeStrictJSON(encoded, &fields); err != nil {
		return PRARaw{}, fmt.Errorf("%w: raw PR A decode: %v", ErrPRAInvalid, err)
	}
	if fields.Schema != praglobal.Schema || fields.Source != praglobal.Source {
		return PRARaw{}, fmt.Errorf("%w: schema/source", ErrPRAInvalid)
	}
	if !validHexBits(expectedCommit) || expectedWorld == "" || expectedNode == "" {
		return PRARaw{}, fmt.Errorf("%w: PR A pins incomplete", ErrPRAInvalid)
	}
	if fields.RuntimeCommit != expectedCommit || fields.World != expectedWorld || fields.NodeID != expectedNode || fields.OwnerNode != fields.NodeID {
		return PRARaw{}, fmt.Errorf("%w: pinned commit/world/node or global owner mismatch", ErrPRAInvalid)
	}
	if fields.InstanceID == "" || fields.PID <= 0 {
		return PRARaw{}, fmt.Errorf("%w: runtime identity missing", ErrPRAInvalid)
	}
	if !fields.Ready || !fields.ConfigOK || fields.StartupState != string(w6entry.StartupReady) || fields.StartupError != "" {
		return PRARaw{}, fmt.Errorf("%w: startup/config not ready", ErrPRAInvalid)
	}
	nowMs := now.UnixMilli()
	if fields.ObservedAtMs <= 0 || fields.ObservedAtMs > nowMs+praglobal.MaxObservedAge.Milliseconds() || nowMs-fields.ObservedAtMs > praglobal.MaxObservedAge.Milliseconds() {
		return PRARaw{}, fmt.Errorf("%w: observed_at stale or future", ErrPRAInvalid)
	}
	if fields.OwnerNode == "" || fields.OwnerEpoch == 0 || fields.LeaseTerm == 0 || fields.LeaseEpoch == 0 || fields.LeaseState != "LEADER" {
		return PRARaw{}, fmt.Errorf("%w: global lease identity incomplete/non-leader", ErrPRAInvalid)
	}
	if fields.Pending != 0 || fields.Redirty != 0 || fields.Unconfirmed != 0 || fields.LastError != "" {
		return PRARaw{}, fmt.Errorf("%w: global WorldData not settled", ErrPRAInvalid)
	}
	if fields.QueueDepth < 0 || fields.PendingBytes < 0 || fields.InFlightPublishes < 0 || fields.QueuedFlushPublishes < 0 || fields.RejectedPublishes < 0 || fields.CoalescedPublishes < 0 {
		return PRARaw{}, fmt.Errorf("%w: negative queue counters", ErrPRAInvalid)
	}
	if fields.LastSuccessMs <= 0 || fields.LastSuccessMs > nowMs+praglobal.MaxObservedAge.Milliseconds() || nowMs-fields.LastSuccessMs > praglobal.MaxLastSuccessAge.Milliseconds() {
		return PRARaw{}, fmt.Errorf("%w: last_success missing or stale", ErrPRAInvalid)
	}
	if fields.Config == nil || fields.Compat == nil {
		return PRARaw{}, fmt.Errorf("%w: config/compat raw fields missing", ErrPRAInvalid)
	}
	for key, want := range map[string]bool{
		"world_data_enabled": true, "saveddata_enabled": true, "restore_fallback_enabled": false,
	} {
		got, ok := parseBoolMap(fields.Config, key)
		if !ok || got != want {
			return PRARaw{}, fmt.Errorf("%w: config %s", ErrPRAInvalid, key)
		}
	}
	if world, ok := fields.Config["world_data_world"].(string); !ok || world != fields.World {
		return PRARaw{}, fmt.Errorf("%w: config world mismatch", ErrPRAInvalid)
	}
	if node, ok := fields.Config["node_id"].(string); !ok || node != fields.NodeID {
		return PRARaw{}, fmt.Errorf("%w: config node mismatch", ErrPRAInvalid)
	}
	threads, ok := numberField(fields.Config["publish_threads"])
	if !ok || threads < 1 {
		return PRARaw{}, fmt.Errorf("%w: config publish_threads", ErrPRAInvalid)
	}
	margin, ok := numberField(fields.Config["renewal_margin_ms"])
	if !ok || margin < 0 {
		return PRARaw{}, fmt.Errorf("%w: config renewal_margin_ms", ErrPRAInvalid)
	}
	if fields.LeaseExpiresAtMs <= nowMs+margin {
		return PRARaw{}, fmt.Errorf("%w: global lease expired/inside renewal margin", ErrPRAInvalid)
	}
	for _, key := range []string{"saveddata_enabled", "strict", "require_saved_data", "check_world_data", "parallel_publish", "batch_publish", "lease_fast_path", "startup_retry"} {
		value, ok := fields.Compat[key].(bool)
		if !ok || !value {
			return PRARaw{}, fmt.Errorf("%w: compat %s not enabled", ErrPRAInvalid, key)
		}
	}
	return fields, nil
}

func validHexBits(value string) bool {
	if len(value) != 40 {
		return false
	}
	for i := 0; i < len(value); i++ {
		c := value[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// Anchor returns the raw PR A global anchor, independent of unit fields.
func (p PRARaw) Anchor() GlobalAnchor {
	return GlobalAnchor{OwnerNode: p.OwnerNode, OwnerEpoch: p.OwnerEpoch, LeaseTerm: p.LeaseTerm, LeaseExpiresAtMs: p.LeaseExpiresAtMs}
}

// W6Status projects this raw snapshot into the W6 global gate input. The same
// raw fetch is used for both the W6 gate and global_anchor (single snapshot).
func (p PRARaw) W6Status(now time.Time) w6entry.GlobalWorldDataStatus {
	return w6entry.GlobalWorldDataStatus{
		Ready: true, ConfigOK: true, StartupState: w6entry.StartupReady,
		OwnerNode: p.OwnerNode, OwnerEpoch: p.OwnerEpoch, LeaseTerm: p.LeaseTerm,
		Pending: p.Pending, Redirty: p.Redirty, Unconfirmed: p.Unconfirmed,
		LeaseExpiresAtMs: p.LeaseExpiresAtMs, LastSuccessMs: p.LastSuccessMs,
		Source: p.Source, ObservedAt: now,
	}
}

func (p PRARaw) PRAReady() bool {
	return p.Ready && p.ConfigOK && p.StartupState == string(w6entry.StartupReady) && p.StartupError == "" &&
		p.Pending == 0 && p.Redirty == 0 && p.Unconfirmed == 0 && p.LastError == ""
}

// ErrAsPRA maps an arbitrary raw fetch error to the fail-closed PR A error.
func ErrAsPRA(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrPRAInvalid) || errors.Is(err, ErrPRAUnavailable) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrPRAUnavailable, err)
}
