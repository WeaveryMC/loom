package praglobal

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const testCommit = "0123456789abcdef0123456789abcdef01234567"

func testStatus(now time.Time) map[string]any {
	compat := map[string]any{}
	for _, key := range []string{"saveddata_enabled", "strict", "require_saved_data", "check_world_data", "parallel_publish", "batch_publish", "lease_fast_path", "startup_retry"} {
		compat[key] = true
	}
	return map[string]any{
		"schema": Schema, "source": Source, "instance_id": "inst-1", "pid": 1234,
		"runtime_commit": testCommit, "world": "w8-lab", "node_id": "node-a", "observed_at_ms": now.UnixMilli(),
		"ready": true, "config_ok": true, "startup_state": "READY", "startup_attempts": 1, "startup_error": "",
		"owner_node": "node-a", "owner_epoch": 7, "lease_term": 7, "lease_epoch": 7, "lease_sequence": 70,
		"lease_state": "LEADER", "lease_expires_at_ms": now.Add(time.Minute).UnixMilli(), "lease_lost_count": 0,
		"pending": 0, "redirty": 0, "unconfirmed": 0, "queue_depth": 0, "pending_bytes": 0, "in_flight_publishes": 0, "queued_flush_publishes": 0, "rejected_publishes": 0, "coalesced_publishes": 0, "last_success_ms": now.UnixMilli(), "last_error": "",
		"config": map[string]any{"world_data_enabled": true, "saveddata_enabled": true, "restore_fallback_enabled": false, "world_data_world": "w8-lab", "node_id": "node-a", "publish_threads": 4, "renewal_margin_ms": 2000}, "compat": compat,
	}
}

func startServer(t *testing.T, status map[string]any) (*httptest.Server, func()) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != Path {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+strings.Repeat("a", 64) {
			w.WriteHeader(401)
			_, _ = w.Write([]byte(`{}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(status)
	}))
	return server, server.Close
}

func tokenFile(t *testing.T) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(p, []byte(strings.Repeat("a", 64)), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func newClient(t *testing.T, server *httptest.Server, now func() time.Time) *Client {
	t.Helper()
	c, err := New(Options{URL: server.URL + Path, TokenFile: tokenFile(t), ExpectedWorld: "w8-lab", ExpectedCommit: testCommit, ExpectedNode: "node-a", Now: now})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestFetchSuccessAndMapping(t *testing.T) {
	now := time.Now()
	server, closeFn := startServer(t, testStatus(now))
	defer closeFn()
	c := newClient(t, server, func() time.Time { return now })
	raw, status, err := c.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if raw["source"] != Source || status.OwnerNode != "node-a" || status.OwnerEpoch != 7 || status.LeaseTerm != 7 || status.LeaseExpiresAtMs <= now.UnixMilli() || status.LastSuccessMs <= 0 || !status.Ready {
		t.Fatalf("bad mapping raw=%v status=%+v", raw, status)
	}
	if _, _, err := c.Fetch(context.Background()); err != nil {
		t.Fatal(err)
	}
	rawOnly, err := c.Raw(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"queue_depth", "pending_bytes", "in_flight_publishes", "queued_flush_publishes", "rejected_publishes", "coalesced_publishes", "owner_epoch", "lease_term", "lease_expires_at_ms", "last_success_ms", "startup_state", "config", "compat"} {
		if _, ok := rawOnly[key]; !ok {
			t.Fatalf("raw PR A field %s missing: %v", key, rawOnly)
		}
	}
}

func TestFetchFailClosedCases(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"source", func(m map[string]any) { m["source"] = "pr-a-lab" }},
		{"schema", func(m map[string]any) { m["schema"] = "x" }},
		{"commit", func(m map[string]any) { m["runtime_commit"] = "f" + testCommit[1:] }},
		{"world", func(m map[string]any) { m["world"] = "minecraft:overworld" }},
		{"node", func(m map[string]any) { m["node_id"] = "node-b" }},
		{"observed_stale", func(m map[string]any) { m["observed_at_ms"] = now.Add(-3 * time.Second).UnixMilli() }},
		{"observed_future", func(m map[string]any) { m["observed_at_ms"] = now.Add(3 * time.Second).UnixMilli() }},
		{"startup", func(m map[string]any) { m["startup_state"] = "RESTORING" }},
		{"ready", func(m map[string]any) { m["ready"] = false }},
		{"config", func(m map[string]any) { m["config_ok"] = false }},
		{"lease_expired", func(m map[string]any) { m["lease_expires_at_ms"] = now.Add(-time.Second).UnixMilli() }},
		{"lease_state", func(m map[string]any) { m["lease_state"] = "FOLLOWER" }},
		{"last_success_stale", func(m map[string]any) { m["last_success_ms"] = now.Add(-31 * time.Second).UnixMilli() }},
		{"last_success_missing", func(m map[string]any) { m["last_success_ms"] = 0 }},
		{"pending", func(m map[string]any) { m["pending"] = 1 }},
		{"redirty", func(m map[string]any) { m["redirty"] = 1 }},
		{"unconfirmed", func(m map[string]any) { m["unconfirmed"] = 1 }},
		{"last_error", func(m map[string]any) { m["last_error"] = "x" }},
		{"compat", func(m map[string]any) { m["compat"].(map[string]any)["strict"] = false }},
		{"identity", func(m map[string]any) { m["instance_id"] = "" }},
		{"owner_mismatch", func(m map[string]any) { m["owner_node"] = "node-b" }},
		{"lease_inside_margin", func(m map[string]any) { m["lease_expires_at_ms"] = now.Add(1000 * time.Millisecond).UnixMilli() }},
		{"config_world", func(m map[string]any) { m["config"].(map[string]any)["world_data_world"] = "minecraft:overworld" }},
		{"config_node", func(m map[string]any) { m["config"].(map[string]any)["node_id"] = "node-b" }},
		{"config_margin_missing", func(m map[string]any) { delete(m["config"].(map[string]any), "renewal_margin_ms") }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			status := testStatus(now)
			tc.mutate(status)
			server, closeFn := startServer(t, status)
			defer closeFn()
			c := newClient(t, server, func() time.Time { return now })
			if _, _, err := c.Fetch(context.Background()); err == nil {
				t.Fatalf("expected failure for %s", tc.name)
			}
		})
	}
}

func TestNewRejectsUnsafeConfiguration(t *testing.T) {
	now := time.Now()
	server, closeFn := startServer(t, testStatus(now))
	defer closeFn()
	token := tokenFile(t)
	good := Options{URL: server.URL + Path, TokenFile: token, ExpectedWorld: "w8-lab", ExpectedCommit: testCommit}
	if _, err := New(good); err != nil {
		t.Fatal(err)
	}
	bad := good
	bad.URL = strings.Replace(good.URL, "127.0.0.1", "0.0.0.0", 1)
	if _, err := New(bad); err == nil {
		t.Fatal("non-loopback accepted")
	}
	bad = good
	bad.URL = "https://127.0.0.1:1" + Path
	if _, err := New(bad); err == nil {
		t.Fatal("https accepted")
	}
	bad = good
	bad.URL = server.URL + "/other"
	if _, err := New(bad); err == nil {
		t.Fatal("wrong path accepted")
	}
	bad = good
	bad.TokenFile = filepath.Join(t.TempDir(), "missing")
	if _, err := New(bad); err == nil {
		t.Fatal("missing token accepted")
	}
	bad = good
	bad.TokenFile = ""
	bad.Token = "short"
	if _, err := New(bad); err == nil {
		t.Fatal("short token accepted")
	}
	bad = good
	bad.Token = strings.Repeat("a", 64)
	if _, err := New(bad); err == nil {
		t.Fatal("both token sources accepted")
	}
	bad = good
	bad.ExpectedCommit = "not-a-commit"
	if _, err := New(bad); err == nil {
		t.Fatal("bad commit accepted")
	}
	bad = good
	bad.ExpectedWorld = ""
	if _, err := New(bad); err == nil {
		t.Fatal("empty world accepted")
	}
	bad = good
	bad.TokenFile = token
	if err := os.Chmod(token, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := New(bad); err == nil {
		t.Fatal("world-accessible token accepted")
	}
	if err := os.Chmod(token, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := New(good); err == nil {
		t.Fatal("owner-executable 0700 token accepted")
	}
	if err := os.Chmod(token, 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestFetchHTTPFailures(t *testing.T) {
	now := time.Now()
	server, closeFn := startServer(t, testStatus(now))
	defer closeFn()
	c := newClient(t, server, func() time.Time { return now })
	bad := *c
	bad.token = []byte(strings.Repeat("b", 64))
	if _, _, err := bad.Fetch(context.Background()); err == nil {
		t.Fatal("wrong token accepted")
	}
	malformed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte("{\"schema\":\"x\"}"))
	}))
	defer malformed.Close()
	c2, err := New(Options{URL: malformed.URL + Path, TokenFile: tokenFile(t), ExpectedWorld: "w8-lab", ExpectedCommit: testCommit})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c2.Fetch(context.Background()); err == nil {
		t.Fatal("malformed accepted")
	}
	big := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte(strings.Repeat("x", MaxResponseBytes+1)))
	}))
	defer big.Close()
	c3, err := New(Options{URL: big.URL + Path, TokenFile: tokenFile(t), ExpectedWorld: "w8-lab", ExpectedCommit: testCommit})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c3.Fetch(context.Background()); err == nil {
		t.Fatal("oversized accepted")
	}
	trailing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		_, _ = w.Write([]byte("{\"schema\":\"x\"} {\"schema\":\"x\"}"))
	}))
	defer trailing.Close()
	c4, err := New(Options{URL: trailing.URL + Path, TokenFile: tokenFile(t), ExpectedWorld: "w8-lab", ExpectedCommit: testCommit})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c4.Fetch(context.Background()); err == nil {
		t.Fatal("trailing JSON accepted")
	}
}
