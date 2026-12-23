package w6entry

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestW6PRAModeConfigAndGlobalStatus(t *testing.T) {
	good := PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}
	if err := ValidatePRAModeConfig(good); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	for name, mutate := range map[string]func(*PRAModeConfig){
		"saveddata": func(c *PRAModeConfig) { c.SavedDataEnabled = false },
		"strict":    func(c *PRAModeConfig) { c.Strict = false },
		"require":   func(c *PRAModeConfig) { c.RequireSavedData = false },
		"check":     func(c *PRAModeConfig) { c.CheckWorldData = false },
		"parallel":  func(c *PRAModeConfig) { c.ParallelPublish = false },
		"batch":     func(c *PRAModeConfig) { c.BatchPublish = false },
		"fastpath":  func(c *PRAModeConfig) { c.LeaseFastPath = false },
		"startup":   func(c *PRAModeConfig) { c.StartupRetry = false },
	} {
		t.Run(name, func(t *testing.T) {
			c := good
			mutate(&c)
			if err := ValidatePRAModeConfig(c); !errors.Is(err, ErrPRAModeInvalid) {
				t.Fatalf("got %v", err)
			}
		})
	}
	now := time.Now()
	g, err := NewLabGlobalData(good, now)
	if err != nil {
		t.Fatal(err)
	}
	g.Now = func() time.Time { return now }
	s, err := g.GlobalWorldDataReady()
	if err != nil || s.Ready {
		t.Fatalf("initial global status: %+v %v", s, err)
	}
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 2, LeaseExpiresAtMs: now.Add(time.Hour).UnixMilli(), LastSuccessMs: now.UnixMilli(), Pending: 0, Redirty: 0, Unconfirmed: 0})
	s, err = g.GlobalWorldDataReady()
	if err != nil || !s.Ready {
		t.Fatalf("ready global status: %+v %v", s, err)
	}
	g.SetStatus(GlobalWorldDataStatus{Ready: true, StartupState: StartupReady, LeaseExpiresAtMs: now.Add(time.Hour).UnixMilli(), LastSuccessMs: now.UnixMilli(), Pending: 1})
	s, err = g.GlobalWorldDataReady()
	if err != nil || s.Ready {
		t.Fatalf("pending must fail ready: %+v %v", s, err)
	}
}

func TestW6BoundedPublisher(t *testing.T) {
	pub := &BoundedPublisher{Deadline: 40 * time.Millisecond}
	targets := []string{"good", "bad", "slow"}
	save := func(ctx context.Context, target string) error {
		switch target {
		case "good":
			return nil
		case "bad":
			return errors.New("write failed")
		case "slow":
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(300 * time.Millisecond):
				return nil
			}
		}
		return nil
	}
	start := time.Now()
	res := pub.Publish(context.Background(), targets, save)
	elapsed := time.Since(start)
	if elapsed > 250*time.Millisecond {
		t.Fatalf("publisher exceeded bounded wait: %v", elapsed)
	}
	if !res.TimedOut || res.Ready {
		t.Fatalf("expected bounded timeout/not ready: %+v", res)
	}
	contains := func(xs []string, want string) bool {
		for _, x := range xs {
			if x == want {
				return true
			}
		}
		return false
	}
	if !contains(res.Healthy, "good") || !contains(res.Failed, "bad") || !contains(res.Unconfirmed, "slow") || !contains(res.Redirty, "bad") || !contains(res.Redirty, "slow") {
		t.Fatalf("per-target isolation wrong: %+v", res)
	}
	if contains(res.Redirty, "good") {
		t.Fatalf("healthy target marked dirty: %+v", res)
	}
	ok := pub.Publish(context.Background(), []string{"a", "b"}, func(ctx context.Context, target string) error { return nil })
	if !ok.Ready || len(ok.Healthy) != 2 || len(ok.Redirty) != 0 {
		t.Fatalf("all-healthy publish: %+v", ok)
	}
}

type fakeLeaseAPI struct {
	mu                       sync.Mutex
	now                      func() time.Time
	current                  *GlobalLease
	acquireCalls, renewCalls int
	failRenew, failAcquire   error
	renewDelay               time.Duration
}

func (a *fakeLeaseAPI) Acquire(ctx context.Context, key, node string, ttl time.Duration) (GlobalLease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.acquireCalls++
	if a.failAcquire != nil {
		return GlobalLease{}, a.failAcquire
	}
	term := uint64(1)
	if a.current != nil {
		term = a.current.Term + 1
	}
	l := GlobalLease{Key: key, Node: node, Term: term, ExpiresAt: a.now().Add(ttl)}
	a.current = &l
	return l, nil
}
func (a *fakeLeaseAPI) Renew(ctx context.Context, key, node string, term uint64, ttl time.Duration) (GlobalLease, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.renewCalls++
	if a.renewDelay > 0 {
		time.Sleep(a.renewDelay)
	}
	if a.failRenew != nil {
		return GlobalLease{}, a.failRenew
	}
	if a.current == nil || a.current.Term != term || a.current.Node != node || a.current.Key != key {
		return GlobalLease{}, ErrLeaseLost
	}
	a.current.ExpiresAt = a.now().Add(ttl)
	return *a.current, nil
}

func TestW6BoundedPublisherDuplicateAndBlockedTarget(t *testing.T) {
	pub := &BoundedPublisher{Deadline: 30 * time.Millisecond}
	var mu sync.Mutex
	calls := map[string]int{}
	res := pub.Publish(context.Background(), []string{"a", "a", "b"}, func(ctx context.Context, target string) error {
		mu.Lock()
		calls[target]++
		mu.Unlock()
		return nil
	})
	mu.Lock()
	callsCopy := map[string]int{"a": calls["a"], "b": calls["b"]}
	mu.Unlock()
	if !res.Ready || len(res.Healthy) != 2 || callsCopy["a"] != 1 || callsCopy["b"] != 1 {
		t.Fatalf("duplicate target handling: %+v calls=%v", res, callsCopy)
	}
	block := make(chan struct{})
	start := time.Now()
	res = pub.Publish(context.Background(), []string{"blocked"}, func(ctx context.Context, target string) error { <-block; return nil })
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond || !res.TimedOut || res.Ready || len(res.Unconfirmed) != 1 {
		t.Fatalf("blocked target not bounded: %+v elapsed=%v", res, elapsed)
	}
	close(block)
	time.Sleep(10 * time.Millisecond)
}

func TestW6LabGlobalDataNormalizesMalformedStatus(t *testing.T) {
	good := PRAModeConfig{SavedDataEnabled: true, Strict: true, RequireSavedData: true, CheckWorldData: true, ParallelPublish: true, BatchPublish: true, LeaseFastPath: true, StartupRetry: true}
	now := time.Now()
	g, err := NewLabGlobalData(good, now)
	if err != nil {
		t.Fatal(err)
	}
	g.Now = func() time.Time { return now }
	for _, mutate := range []func(*GlobalWorldDataStatus){
		func(s *GlobalWorldDataStatus) { s.StartupState = StartupRestoring },
		func(s *GlobalWorldDataStatus) { s.Pending = 1 },
		func(s *GlobalWorldDataStatus) { s.OwnerNode = "" },
		func(s *GlobalWorldDataStatus) { s.OwnerEpoch = 0 },
		func(s *GlobalWorldDataStatus) { s.LeaseTerm = 0 },
		func(s *GlobalWorldDataStatus) { s.LeaseExpiresAtMs = 1 },
		func(s *GlobalWorldDataStatus) { s.LastSuccessMs = 1 },
		func(s *GlobalWorldDataStatus) { s.LastSuccessMs = 0 },
	} {
		s := GlobalWorldDataStatus{Ready: true, ConfigOK: true, StartupState: StartupReady, OwnerNode: "node-a", OwnerEpoch: 1, LeaseTerm: 1, LeaseExpiresAtMs: now.Add(time.Hour).UnixMilli(), LastSuccessMs: now.UnixMilli()}
		mutate(&s)
		g.SetStatus(s)
		out, err := g.GlobalWorldDataReady()
		if err != nil || out.Ready {
			t.Fatalf("malformed lab status accepted: %+v %v", out, err)
		}
	}
}

func TestW6LeaseKeeperFastPathRenewAndFencing(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	api := &fakeLeaseAPI{now: clock.Now}
	k := NewLeaseKeeper(api, "world", "node-a", clock.Now, 10*time.Second, 3*time.Second)
	l1, err := k.EnsureFresh(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if api.acquireCalls != 1 || api.renewCalls != 1 {
		t.Fatalf("initial acquire+renew: %+v", api)
	}
	l2, err := k.EnsureFresh(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if api.acquireCalls != 1 || api.renewCalls != 1 || l2.Term != l1.Term || !l2.ExpiresAt.Equal(l1.ExpiresAt) {
		t.Fatalf("fresh fast path made RPCs: %+v %+v", api, l2)
	}
	clock.Advance(8 * time.Second)
	l3, err := k.EnsureFresh(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if api.acquireCalls != 1 || api.renewCalls != 2 || l3.Term != l1.Term || !l3.ExpiresAt.After(l2.ExpiresAt) {
		t.Fatalf("near-expiry must renew only: calls=%+v l3=%+v", api, l3)
	}
	clock.Advance(20 * time.Second)
	l4, err := k.EnsureFresh(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if api.acquireCalls != 2 || api.renewCalls != 3 || l4.Term != 2 {
		t.Fatalf("expired acquire+renew: calls=%+v l4=%+v", api, l4)
	}
	api.failRenew = ErrLeaseLost
	clock.Advance(8 * time.Second)
	if _, err := k.EnsureFresh(context.Background()); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("lost renew: %v", err)
	}
	api.failRenew = nil
	if _, err := k.EnsureFresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if api.acquireCalls != 3 || api.renewCalls != 5 {
		t.Fatalf("after lost should acquire+renew: calls=%+v", api)
	}
}

func TestW6LeaseKeeperSingleFlightNearExpiry(t *testing.T) {
	clock := &testClock{t: time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)}
	api := &fakeLeaseAPI{now: clock.Now, renewDelay: 5 * time.Millisecond}
	k := NewLeaseKeeper(api, "world", "node-a", clock.Now, 10*time.Second, 3*time.Second)
	if _, err := k.EnsureFresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	clock.Advance(8 * time.Second)
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := k.EnsureFresh(context.Background()); err != nil {
				t.Errorf("concurrent ensure: %v", err)
			}
		}()
	}
	wg.Wait()
	if api.renewCalls != 2 {
		t.Fatalf("single-flight renew expected 2 total, got %d", api.renewCalls)
	}
}

func TestW6StartupRestorerBoundedRetryAndDigestStaging(t *testing.T) {
	attempts := 0
	commits := 0
	var committed []byte
	r := &StartupRestorer{Attempts: 3, Backoff: func(int) time.Duration { return time.Millisecond }, Deadline: time.Second,
		Restore: func(ctx context.Context, attempt int) ([]byte, error) {
			attempts++
			if attempt < 3 {
				return []byte("partial"), errors.New("transient")
			}
			return []byte("final-digest"), nil
		},
		Commit: func(ctx context.Context, digest []byte) error {
			commits++
			committed = append([]byte(nil), digest...)
			return nil
		},
	}
	digest, err := r.Run(context.Background())
	if err != nil || attempts != 3 || commits != 1 || string(digest) != "final-digest" || string(committed) != "final-digest" {
		t.Fatalf("retry/staging: digest=%q err=%v attempts=%d commits=%d committed=%q", digest, err, attempts, commits, committed)
	}
	attempts = 0
	commits = 0
	r.Restore = func(ctx context.Context, attempt int) ([]byte, error) { attempts++; return nil, ErrPermanentStartup }
	if _, err := r.Run(context.Background()); !errors.Is(err, ErrStartupFailed) {
		t.Fatalf("permanent startup: %v", err)
	}
	if attempts != 1 || commits != 0 {
		t.Fatalf("permanent must not retry/commit: attempts=%d commits=%d", attempts, commits)
	}
}
