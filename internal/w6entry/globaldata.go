package w6entry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	ErrPRAModeInvalid   = errors.New("PR A mode/config protection is missing or disabled")
	ErrLeaseLost        = errors.New("global WorldData lease lost/fenced")
	ErrPermanentStartup = errors.New("startup restore failure is not retryable")
	ErrStartupFailed    = errors.New("startup restore failed")
)

// PRAModeConfig is the W6 lab surface for PR A #77/#78/#79 protection flags.
type PRAModeConfig struct {
	SavedDataEnabled bool `json:"saveddata_enabled"`
	Strict           bool `json:"strict"`
	RequireSavedData bool `json:"require_saved_data"`
	CheckWorldData   bool `json:"check_world_data"`
	ParallelPublish  bool `json:"parallel_publish"`
	BatchPublish     bool `json:"batch_publish"`
	LeaseFastPath    bool `json:"lease_fast_path"`
	StartupRetry     bool `json:"startup_retry"`
}

func ValidatePRAModeConfig(c PRAModeConfig) error {
	if !c.SavedDataEnabled || !c.Strict || !c.RequireSavedData || !c.CheckWorldData || !c.ParallelPublish || !c.BatchPublish || !c.LeaseFastPath || !c.StartupRetry {
		return ErrPRAModeInvalid
	}
	return nil
}

type StartupState string

const (
	StartupRestoring StartupState = "RESTORING"
	StartupReady     StartupState = "READY"
	StartupFailed    StartupState = "STARTUP_FAILED"
)

// GlobalWorldDataStatus is the read-only PR A readiness/status projection.
type GlobalWorldDataStatus struct {
	Ready            bool         `json:"ready"`
	ConfigOK         bool         `json:"config_ok"`
	StartupState     StartupState `json:"startup_state"`
	OwnerNode        string       `json:"owner_node,omitempty"`
	OwnerEpoch       uint64       `json:"owner_epoch,omitempty"`
	LeaseTerm        uint64       `json:"lease_term,omitempty"`
	Pending          int          `json:"pending"`
	Redirty          int          `json:"redirty"`
	Unconfirmed      int          `json:"unconfirmed"`
	LeaseExpiresAtMs int64        `json:"lease_expires_at_ms,omitempty"`
	LastSuccessMs    int64        `json:"last_success_ms,omitempty"`
	Source           string       `json:"source"`
	ObservedAt       time.Time    `json:"observed_at"`
	Err              string       `json:"err,omitempty"`
}

// GlobalMaxSuccessAge is the maximum age of the last successful global
// WorldData publication accepted by the W6 gate.
const GlobalMaxSuccessAge = 30 * time.Second

// globalStatusReady is the canonical W6 PR A global gate. It is deliberately
// stricter than the bare Ready flag: config, startup, pending/redirty/
// unconfirmed, owner/epoch/lease-term, live lease expiry and recent last
// success must all be consistent. now is the caller's authoritative clock.
func globalStatusReady(s GlobalWorldDataStatus, now time.Time) bool {
	if !(s.Ready && s.ConfigOK && s.StartupState == StartupReady && s.Pending == 0 && s.Redirty == 0 && s.Unconfirmed == 0 && s.OwnerNode != "" && s.OwnerEpoch > 0 && s.LeaseTerm > 0) {
		return false
	}
	nowMs := now.UnixMilli()
	if s.LeaseExpiresAtMs <= nowMs {
		return false
	}
	if s.LastSuccessMs <= 0 || s.LastSuccessMs > nowMs+readinessSkew.Milliseconds() {
		return false
	}
	return nowMs-s.LastSuccessMs <= GlobalMaxSuccessAge.Milliseconds()
}

// LabGlobalData is a lab PR A adapter; it exposes the read-only status and
// never modifies SavedData/WorldData. The real ShreddedPaper status interface
// is owned by the runtime/PR A side.
type LabGlobalData struct {
	mu     sync.RWMutex
	config PRAModeConfig
	status GlobalWorldDataStatus
	Now    func() time.Time
}

func NewLabGlobalData(config PRAModeConfig, now time.Time) (*LabGlobalData, error) {
	if err := ValidatePRAModeConfig(config); err != nil {
		return nil, err
	}
	return &LabGlobalData{config: config, status: GlobalWorldDataStatus{ConfigOK: true, StartupState: StartupRestoring, Source: "pr-a-lab", ObservedAt: now}}, nil
}

func (g *LabGlobalData) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}

func (g *LabGlobalData) SetStatus(s GlobalWorldDataStatus) {
	g.mu.Lock()
	defer g.mu.Unlock()
	s.Source = "pr-a-lab"
	s.ObservedAt = g.now()
	s.ConfigOK = true
	g.status = s
}

func (g *LabGlobalData) GlobalWorldDataReady() (GlobalWorldDataStatus, error) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	s := g.status
	if err := ValidatePRAModeConfig(g.config); err != nil {
		s.ConfigOK = false
		s.Ready = false
		s.Err = err.Error()
		return s, err
	}
	if !globalStatusReady(s, g.now()) {
		s.Ready = false
	}
	return s, nil
}

// PublishResult is the #77-style bounded SavedData publication result.
type PublishResult struct {
	Healthy     []string
	Failed      []string
	Redirty     []string
	Unconfirmed []string
	TimedOut    bool
	Ready       bool
}

// BoundedPublisher models PR A #77: all targets are enqueued in parallel and
// a single bounded deadline is awaited; per-target failures/timeouts are
// isolated as redirty/unconfirmed and never mark healthy targets dirty.
type BoundedPublisher struct {
	Deadline time.Duration
}

func uniqueTargets(in []string) []string {
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, t := range in {
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

func (p *BoundedPublisher) Publish(ctx context.Context, targets []string, save func(context.Context, string) error) PublishResult {
	d := p.Deadline
	if d <= 0 {
		d = 5 * time.Second
	}
	targets = uniqueTargets(targets)
	if save == nil || len(targets) == 0 {
		return PublishResult{Ready: false}
	}
	pctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	type result struct {
		target string
		err    error
	}
	ch := make(chan result, len(targets))
	for _, target := range targets {
		t := target
		go func() { ch <- result{target: t, err: save(pctx, t)} }()
	}
	out := PublishResult{}
	got := map[string]bool{}
	for len(got) < len(targets) {
		select {
		case r := <-ch:
			got[r.target] = true
			if r.err == nil {
				out.Healthy = append(out.Healthy, r.target)
			} else if errors.Is(r.err, context.DeadlineExceeded) || errors.Is(pctx.Err(), context.DeadlineExceeded) {
				out.Redirty = append(out.Redirty, r.target)
				out.Unconfirmed = append(out.Unconfirmed, r.target)
				out.TimedOut = true
			} else {
				out.Failed = append(out.Failed, r.target)
				out.Redirty = append(out.Redirty, r.target)
			}
		case <-pctx.Done():
			out.TimedOut = true
			for _, target := range targets {
				if !got[target] {
					got[target] = true
					out.Unconfirmed = append(out.Unconfirmed, target)
					out.Redirty = append(out.Redirty, target)
				}
			}
		}
		if pctx.Err() != nil {
			out.TimedOut = true
			for _, target := range targets {
				if !got[target] {
					got[target] = true
					out.Unconfirmed = append(out.Unconfirmed, target)
					out.Redirty = append(out.Redirty, target)
				}
			}
			break
		}
	}
	out.Ready = len(out.Failed) == 0 && len(out.Redirty) == 0 && len(out.Unconfirmed) == 0 && !out.TimedOut
	return out
}

// GlobalLease is the global WorldData anchor lease (PR A #78 model).
type GlobalLease struct {
	Key       string
	Node      string
	Term      uint64
	ExpiresAt time.Time
}

type LeaseAuthority interface {
	Acquire(ctx context.Context, key, node string, ttl time.Duration) (GlobalLease, error)
	Renew(ctx context.Context, key, node string, term uint64, ttl time.Duration) (GlobalLease, error)
}

// LeaseKeeper models PR A #78: fresh current is a zero-RPC fast path; near
// expiry renew-only; missing/expired/lost acquires then renews; all calls are
// single-flight under one lock; no local expiry extension.
type LeaseKeeper struct {
	mu      sync.Mutex
	api     LeaseAuthority
	key     string
	node    string
	now     func() time.Time
	ttl     time.Duration
	margin  time.Duration
	current *GlobalLease
}

func NewLeaseKeeper(api LeaseAuthority, key, node string, now func() time.Time, ttl, margin time.Duration) *LeaseKeeper {
	if now == nil {
		now = time.Now
	}
	return &LeaseKeeper{api: api, key: key, node: node, now: now, ttl: ttl, margin: margin}
}

func (k *LeaseKeeper) valid(l *GlobalLease) bool {
	if l == nil || k.api == nil || l.Key != k.key || l.Node != k.node || l.Term == 0 {
		return false
	}
	return k.now().Before(l.ExpiresAt)
}

func (k *LeaseKeeper) EnsureFresh(ctx context.Context) (GlobalLease, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	now := k.now()
	if k.current != nil && k.current.Key == k.key && k.current.Node == k.node && k.current.Term > 0 && now.Add(k.margin).Before(k.current.ExpiresAt) {
		return *k.current, nil
	}
	if k.current != nil && k.current.Key == k.key && k.current.Node == k.node && now.Before(k.current.ExpiresAt) {
		l, err := k.api.Renew(ctx, k.key, k.node, k.current.Term, k.ttl)
		if err != nil {
			if errors.Is(err, ErrLeaseLost) {
				k.current = nil
			}
			return GlobalLease{}, err
		}
		if !k.valid(&l) || l.Term != k.current.Term {
			k.current = nil
			return GlobalLease{}, ErrLeaseLost
		}
		k.current = &l
		return l, nil
	}
	k.current = nil
	acquired, err := k.api.Acquire(ctx, k.key, k.node, k.ttl)
	if err != nil {
		return GlobalLease{}, err
	}
	if !k.valid(&acquired) {
		return GlobalLease{}, ErrLeaseLost
	}
	renewed, err := k.api.Renew(ctx, k.key, k.node, acquired.Term, k.ttl)
	if err != nil {
		return GlobalLease{}, err
	}
	if !k.valid(&renewed) || renewed.Term != acquired.Term {
		return GlobalLease{}, ErrLeaseLost
	}
	k.current = &renewed
	return renewed, nil
}

// StartupRestorer models PR A #79: bounded attempts/backoff/deadline, each
// attempt returns a staged digest; commit only on success; permanent errors
// and exhausted attempts fail closed.
type StartupRestorer struct {
	Attempts int
	Backoff  func(attempt int) time.Duration
	Deadline time.Duration
	Restore  func(ctx context.Context, attempt int) ([]byte, error)
	Commit   func(ctx context.Context, digest []byte) error
}

func (r *StartupRestorer) Run(ctx context.Context) ([]byte, error) {
	attempts := r.Attempts
	if attempts <= 0 {
		attempts = 3
	}
	deadline := r.Deadline
	if deadline <= 0 {
		deadline = 30 * time.Second
	}
	backoff := r.Backoff
	if backoff == nil {
		backoff = func(a int) time.Duration { return time.Duration(a) * 500 * time.Millisecond }
	}
	if r.Restore == nil || r.Commit == nil {
		return nil, ErrStartupFailed
	}
	rctx, cancel := context.WithTimeout(ctx, deadline)
	defer cancel()
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if rctx.Err() != nil {
			lastErr = rctx.Err()
			break
		}
		digest, err := r.Restore(rctx, attempt)
		if err == nil {
			if err := r.Commit(rctx, digest); err != nil {
				return nil, fmt.Errorf("%w: commit: %v", ErrStartupFailed, err)
			}
			return append([]byte(nil), digest...), nil
		}
		lastErr = err
		if errors.Is(err, ErrPermanentStartup) {
			break
		}
		if attempt < attempts {
			timer := time.NewTimer(backoff(attempt))
			select {
			case <-rctx.Done():
				timer.Stop()
				return nil, fmt.Errorf("%w: %v", ErrStartupFailed, rctx.Err())
			case <-timer.C:
			}
		}
	}
	return nil, fmt.Errorf("%w: %v", ErrStartupFailed, lastErr)
}
