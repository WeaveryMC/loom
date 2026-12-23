// Package praglobal is a read-only client for the PR A GlobalWorldDataReadiness
// loopback HTTP endpoint. It never writes, never accepts a status file, and fails
// closed on stale, malformed, wrong-commit or wrong-world responses.
package praglobal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/WeaveryMC/loom/internal/w6entry"
)

const (
	Schema            = "loom.pr-a.global-world-data-readiness/v1"
	Source            = "shreddedpaper-runtime"
	Path              = "/loom/v1/global-world-data-readiness"
	MaxObservedAge    = 2 * time.Second
	MaxLastSuccessAge = 30 * time.Second
	DefaultTimeout    = 500 * time.Millisecond
	MaxResponseBytes  = 64 * 1024
)

// Options configures a read-only PR A readiness client. ExpectedWorld and
// ExpectedCommit are required: callers must pin the approved runtime world and
// build commit rather than trusting a self-attested status file.
type Options struct {
	URL            string
	TokenFile      string
	Token          string
	ExpectedWorld  string
	ExpectedCommit string
	ExpectedNode   string
	Timeout        time.Duration
	HTTPClient     *http.Client
	Now            func() time.Time
}

// Client is a read-only PR A readiness client. The token is read once at
// construction; rotation requires restart/new client.
type Client struct {
	url            string
	token          []byte
	expectedWorld  string
	expectedCommit string
	expectedNode   string
	timeout        time.Duration
	http           *http.Client
	now            func() time.Time
}

// WireStatus is the strict decodable PR A response. Unknown fields fail closed.
type WireStatus struct {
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

// New validates the endpoint/token configuration and creates a read-only client.
func New(opts Options) (*Client, error) {
	u, err := url.Parse(opts.URL)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Host == "" || u.Path != Path || u.RawQuery != "" {
		return nil, errors.New("praglobal: URL must be loopback http://..." + Path)
	}
	host := u.Hostname()
	if host == "" {
		return nil, errors.New("praglobal: empty host")
	}
	ip := net.ParseIP(host)
	if ip == nil {
		if !strings.EqualFold(host, "localhost") {
			return nil, errors.New("praglobal: only loopback endpoint is allowed")
		}
		ips, err := net.LookupIP(host)
		if err != nil || len(ips) == 0 {
			return nil, errors.New("praglobal: cannot resolve loopback host")
		}
		for _, resolved := range ips {
			if !resolved.IsLoopback() {
				return nil, errors.New("praglobal: localhost resolved outside loopback")
			}
		}
	} else if !ip.IsLoopback() {
		return nil, errors.New("praglobal: only loopback endpoint is allowed")
	}
	if opts.TokenFile == "" && opts.Token == "" {
		return nil, errors.New("praglobal: token or token file required")
	}
	if opts.TokenFile != "" && opts.Token != "" {
		return nil, errors.New("praglobal: token and token file are mutually exclusive")
	}
	var token []byte
	if opts.TokenFile != "" {
		token, err = readTokenFile(opts.TokenFile)
		if err != nil {
			return nil, err
		}
	} else {
		token = []byte(strings.TrimSpace(opts.Token))
		if len(token) < 32 {
			return nil, errors.New("praglobal: token must be at least 32 characters")
		}
	}
	if !validCommit(opts.ExpectedCommit) {
		return nil, errors.New("praglobal: expected commit must be 40 lowercase hex")
	}
	if opts.ExpectedWorld == "" {
		return nil, errors.New("praglobal: expected world is required")
	}
	if opts.ExpectedNode != "" && strings.ContainsAny(opts.ExpectedNode, "\x00\r\n") {
		return nil, errors.New("praglobal: invalid expected node")
	}
	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	if timeout > 5*time.Second {
		return nil, errors.New("praglobal: timeout must be <= 5s")
	}
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: timeout}
	} else {
		copyClient := *httpClient
		if copyClient.Timeout == 0 || copyClient.Timeout > timeout {
			copyClient.Timeout = timeout
		}
		httpClient = &copyClient
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	return &Client{url: opts.URL, token: token, expectedWorld: opts.ExpectedWorld, expectedCommit: opts.ExpectedCommit, expectedNode: opts.ExpectedNode, timeout: timeout, http: httpClient, now: now}, nil
}

func readTokenFile(path string) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, errors.New("praglobal: token file unavailable")
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return nil, errors.New("praglobal: token file must be a regular non-symlink file")
	}
	if info.Mode().Perm() != 0o600 {
		return nil, errors.New("praglobal: token file must be exactly 0600")
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); ok && int(stat.Uid) != os.Getuid() {
		return nil, errors.New("praglobal: token file must be owned by current user")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.New("praglobal: cannot read token file")
	}
	value := strings.TrimSpace(string(raw))
	if len(value) < 32 {
		return nil, errors.New("praglobal: token must be at least 32 characters")
	}
	return []byte(value), nil
}

// Fetch performs one GET, validates the raw response, and returns both raw fields
// and the W6 GlobalWorldDataStatus projection.
func (c *Client) Fetch(ctx context.Context) (map[string]any, w6entry.GlobalWorldDataStatus, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return nil, w6entry.GlobalWorldDataStatus{}, err
	}
	req.Header.Set("Authorization", "Bearer "+string(c.token))
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, w6entry.GlobalWorldDataStatus{}, errors.New("praglobal: readiness endpoint unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, w6entry.GlobalWorldDataStatus{}, fmt.Errorf("praglobal: readiness endpoint status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil || len(body) > MaxResponseBytes {
		return nil, w6entry.GlobalWorldDataStatus{}, errors.New("praglobal: readiness response too large or unreadable")
	}
	var wire WireStatus
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&wire); err != nil {
		return nil, w6entry.GlobalWorldDataStatus{}, errors.New("praglobal: malformed readiness response")
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return nil, w6entry.GlobalWorldDataStatus{}, errors.New("praglobal: trailing readiness data")
	}
	var raw map[string]any
	rawDecoder := json.NewDecoder(bytes.NewReader(body))
	rawDecoder.UseNumber()
	if err := rawDecoder.Decode(&raw); err != nil {
		return nil, w6entry.GlobalWorldDataStatus{}, errors.New("praglobal: malformed readiness raw fields")
	}
	for _, key := range []string{"queue_depth", "pending_bytes", "in_flight_publishes", "queued_flush_publishes", "rejected_publishes", "coalesced_publishes"} {
		if _, ok := raw[key]; !ok {
			return nil, w6entry.GlobalWorldDataStatus{}, fmt.Errorf("praglobal: missing raw field %s", key)
		}
	}
	if err := c.validate(&wire); err != nil {
		return nil, w6entry.GlobalWorldDataStatus{}, err
	}
	now := c.now()
	status := w6entry.GlobalWorldDataStatus{
		Ready: true, ConfigOK: true, StartupState: w6entry.StartupReady,
		OwnerNode: wire.OwnerNode, OwnerEpoch: wire.OwnerEpoch, LeaseTerm: wire.LeaseTerm,
		Pending: wire.Pending, Redirty: wire.Redirty, Unconfirmed: wire.Unconfirmed,
		LeaseExpiresAtMs: wire.LeaseExpiresAtMs, LastSuccessMs: wire.LastSuccessMs,
		Source: wire.Source, ObservedAt: now,
	}
	return raw, status, nil
}

// Raw returns the complete raw PR A JSON fields (for B AdmissionService/other
// read-only consumers that need raw global_anchor/queue/config fields rather than
// only the derived W6 gate status). Fetch returns both raw and the W6 projection.
func (c *Client) Raw(ctx context.Context) (map[string]any, error) {
	raw, _, err := c.Fetch(ctx)
	return raw, err
}

// GlobalWorldDataReady implements w6entry.GlobalWorldDataReadySource.
func (c *Client) GlobalWorldDataReady() (w6entry.GlobalWorldDataStatus, error) {
	_, status, err := c.Fetch(context.Background())
	return status, err
}

func (c *Client) validate(w *WireStatus) error {
	if w.Schema != Schema || w.Source != Source {
		return errors.New("praglobal: wrong schema or source")
	}
	if w.RuntimeCommit != c.expectedCommit || !validCommit(w.RuntimeCommit) {
		return errors.New("praglobal: runtime commit mismatch")
	}
	if w.World != c.expectedWorld || w.World == "" {
		return errors.New("praglobal: world mismatch")
	}
	if w.NodeID == "" || (c.expectedNode != "" && w.NodeID != c.expectedNode) {
		return errors.New("praglobal: node mismatch")
	}
	if w.OwnerNode != w.NodeID || (c.expectedNode != "" && w.OwnerNode != c.expectedNode) {
		return errors.New("praglobal: global anchor owner mismatch")
	}
	if w.Config == nil {
		return errors.New("praglobal: config missing")
	}
	if value, ok := w.Config["world_data_enabled"].(bool); !ok || !value {
		return errors.New("praglobal: config world_data_enabled")
	}
	if value, ok := w.Config["saveddata_enabled"].(bool); !ok || !value {
		return errors.New("praglobal: config saveddata_enabled")
	}
	if value, ok := w.Config["restore_fallback_enabled"].(bool); !ok || value {
		return errors.New("praglobal: config restore_fallback_enabled")
	}
	if value, ok := w.Config["world_data_world"].(string); !ok || value != w.World {
		return errors.New("praglobal: config world mismatch")
	}
	if value, ok := w.Config["node_id"].(string); !ok || value != w.NodeID {
		return errors.New("praglobal: config node mismatch")
	}
	if threads, ok := numberValue(w.Config["publish_threads"]); !ok || threads < 1 {
		return errors.New("praglobal: config publish_threads")
	}
	marginMs, ok := numberValue(w.Config["renewal_margin_ms"])
	if !ok || marginMs < 0 {
		return errors.New("praglobal: config renewal_margin_ms")
	}
	if w.InstanceID == "" || w.PID <= 0 {
		return errors.New("praglobal: missing runtime identity")
	}
	nowMs := c.now().UnixMilli()
	if w.ObservedAtMs <= 0 || w.ObservedAtMs > nowMs+MaxObservedAge.Milliseconds() || nowMs-w.ObservedAtMs > MaxObservedAge.Milliseconds() {
		return errors.New("praglobal: observed_at stale or future")
	}
	if w.StartupState != string(w6entry.StartupReady) || w.StartupError != "" || !w.ConfigOK || !w.Ready {
		return errors.New("praglobal: startup/config not ready")
	}
	if w.OwnerNode == "" || w.OwnerEpoch == 0 || w.LeaseTerm == 0 || w.LeaseEpoch == 0 || w.LeaseState != "LEADER" {
		return errors.New("praglobal: incomplete or non-leader global lease")
	}
	if w.LeaseExpiresAtMs <= nowMs+marginMs {
		return errors.New("praglobal: global lease expired or inside renewal margin")
	}
	if w.Pending != 0 || w.Redirty != 0 || w.Unconfirmed != 0 || w.LastError != "" {
		return errors.New("praglobal: global WorldData has pending/redirty/unconfirmed/failure")
	}
	if w.LastSuccessMs <= 0 || w.LastSuccessMs > nowMs+MaxObservedAge.Milliseconds() || nowMs-w.LastSuccessMs > MaxLastSuccessAge.Milliseconds() {
		return errors.New("praglobal: last_success stale or missing")
	}
	if w.QueueDepth < 0 || w.PendingBytes < 0 || w.InFlightPublishes < 0 || w.QueuedFlushPublishes < 0 || w.RejectedPublishes < 0 || w.CoalescedPublishes < 0 {
		return errors.New("praglobal: negative queue counters")
	}
	for _, key := range []string{"saveddata_enabled", "strict", "require_saved_data", "check_world_data", "parallel_publish", "batch_publish", "lease_fast_path", "startup_retry"} {
		value, ok := w.Compat[key].(bool)
		if !ok || !value {
			return fmt.Errorf("praglobal: compat %s not enabled", key)
		}
	}
	return nil
}

func numberValue(value any) (int64, bool) {
	switch number := value.(type) {
	case float64:
		if number != float64(int64(number)) {
			return 0, false
		}
		return int64(number), true
	case json.Number:
		parsed, err := number.Int64()
		return parsed, err == nil
	case int:
		return int64(number), true
	case int64:
		return number, true
	default:
		return 0, false
	}
}

func validCommit(value string) bool {
	if len(value) != 40 {
		return false
	}
	for _, c := range value {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
