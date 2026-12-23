package bentry

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func cloneRawMap(in map[string]any) map[string]any {
	out := make(map[string]any, len(in))
	for k, v := range in {
		if m, ok := v.(map[string]any); ok {
			out[k] = cloneRawMap(m)
		} else {
			out[k] = v
		}
	}
	return out
}

func TestParsePRARawFailClosed(t *testing.T) {
	clock := &testClock{t: time.Now().UTC().Truncate(time.Millisecond)}
	commit := strings.Repeat("a", 40)
	p := newFakePRA(t, clock, "w8-lab", commit, "global-node")
	defer p.close()
	cl := p.client(t, clock)
	raw, err := cl.Raw(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	now := clock.Now()
	if _, err := ParsePRARaw(raw, "w8-lab", commit, "global-node", now); err != nil {
		t.Fatalf("valid raw rejected: %v", err)
	}
	for _, key := range []string{
		"queue_depth", "pending_bytes", "in_flight_publishes", "queued_flush_publishes", "rejected_publishes", "coalesced_publishes",
		"owner_epoch", "lease_term", "lease_expires_at_ms", "last_success_ms", "observed_at_ms", "config", "compat", "startup_state", "ready", "node_id", "world", "runtime_commit",
	} {
		cp := cloneRawMap(raw)
		delete(cp, key)
		if _, err := ParsePRARaw(cp, "w8-lab", commit, "global-node", now); !errors.Is(err, ErrPRAInvalid) {
			t.Fatalf("missing raw field %s error=%v, want ErrPRAInvalid", key, err)
		}
	}
	mutations := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"pending", func(m map[string]any) { m["pending"] = int64(1) }},
		{"redirty", func(m map[string]any) { m["redirty"] = int64(1) }},
		{"unconfirmed", func(m map[string]any) { m["unconfirmed"] = int64(1) }},
		{"last-success-stale", func(m map[string]any) { m["last_success_ms"] = now.Add(-31 * time.Second).UnixMilli() }},
		{"last-success-future", func(m map[string]any) { m["last_success_ms"] = now.Add(3 * time.Second).UnixMilli() }},
		{"owner-epoch-zero", func(m map[string]any) { m["owner_epoch"] = uint64(0) }},
		{"lease-term-zero", func(m map[string]any) { m["lease_term"] = uint64(0) }},
		{"lease-state", func(m map[string]any) { m["lease_state"] = "FOLLOWER" }},
		{"lease-expiry", func(m map[string]any) { m["lease_expires_at_ms"] = now.Add(500 * time.Millisecond).UnixMilli() }},
		{"startup-state", func(m map[string]any) { m["startup_state"] = "RESTORING" }},
		{"startup-error", func(m map[string]any) { m["startup_error"] = "boom" }},
		{"ready-false", func(m map[string]any) { m["ready"] = false }},
		{"config-not-ok", func(m map[string]any) { m["config_ok"] = false }},
		{"observed-stale", func(m map[string]any) { m["observed_at_ms"] = now.Add(-3 * time.Second).UnixMilli() }},
		{"observed-future", func(m map[string]any) { m["observed_at_ms"] = now.Add(3 * time.Second).UnixMilli() }},
		{"node", func(m map[string]any) { m["node_id"] = "other"; m["owner_node"] = "other" }},
		{"owner-mismatch", func(m map[string]any) { m["owner_node"] = "other" }},
		{"world", func(m map[string]any) { m["world"] = "other" }},
		{"commit", func(m map[string]any) { m["runtime_commit"] = strings.Repeat("b", 40) }},
		{"last-error", func(m map[string]any) { m["last_error"] = "boom" }},
		{"negative-queue", func(m map[string]any) { m["queue_depth"] = int64(-1) }},
		{"config-flag", func(m map[string]any) { m["config"].(map[string]any)["restore_fallback_enabled"] = true }},
		{"config-world", func(m map[string]any) { m["config"].(map[string]any)["world_data_world"] = "other" }},
		{"config-threads", func(m map[string]any) { m["config"].(map[string]any)["publish_threads"] = int64(0) }},
		{"compat", func(m map[string]any) { m["compat"].(map[string]any)["strict"] = false }},
	}
	for _, tc := range mutations {
		cp := cloneRawMap(raw)
		tc.mutate(cp)
		if _, err := ParsePRARaw(cp, "w8-lab", commit, "global-node", now); !errors.Is(err, ErrPRAInvalid) {
			t.Fatalf("%s error=%v, want ErrPRAInvalid", tc.name, err)
		}
	}
}
