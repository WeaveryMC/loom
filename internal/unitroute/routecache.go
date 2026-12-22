package unitroute

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// RouteCache projects W1 authority ownership/lease state into route entries.
// It is a cache/projection only: lookups consult authority and fail closed on
// TTL expiry, stale version, revocation, missing readiness, or authority loss.
type RouteCache struct {
	mu          sync.Mutex
	auth        Authority
	leases      *LeaseCache
	readiness   *ReadinessRegistry
	health      *NodeHealthRegistry
	cfg         Config
	now         func() time.Time
	entries     map[string]*RouteEntry
	players     map[string]string
	regions     map[regionKey]string
	versions    map[string]uint64
	recovered   bool
	lastSeq     uint64
	events      []RouteEvent
	eventSeq    uint64
	watchCancel context.CancelFunc
	watchDone   chan struct{}
}

func NewRouteCache(auth Authority, leases *LeaseCache, readiness *ReadinessRegistry, health *NodeHealthRegistry, cfg Config) *RouteCache {
	cfg = cfg.withDefaults()
	c := &RouteCache{
		auth: auth, leases: leases, readiness: readiness, health: health, cfg: cfg, now: cfg.Now,
		entries: map[string]*RouteEntry{}, players: map[string]string{}, regions: map[regionKey]string{}, versions: map[string]uint64{},
	}
	if leases != nil {
		leases.SetEvictionHook(func(unitID string) { c.EvictUnit(unitID, ReasonAuthorityEvent) })
	}
	return c
}

// Recover clears the route projection and rebuilds from authority. Until it
// succeeds, lookups fail closed (ErrNotRecovered).
func (c *RouteCache) Recover(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err := c.leases.Recover(); err != nil {
		c.mu.Lock()
		c.recovered = false
		c.failAllLocked(ReasonAuthorityDown, err)
		c.events = append(c.events, RouteEvent{Sequence: c.nextEventSeqLocked(), At: c.now(), Kind: "authority", Action: "recover_failed", Reason: ReasonAuthorityDown, TTLMs: c.cfg.RouteTTL.Milliseconds()})
		c.mu.Unlock()
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = map[string]*RouteEntry{}
	c.players = map[string]string{}
	c.regions = map[regionKey]string{}
	c.lastSeq = 0
	c.recovered = false
	if err := c.refreshLocked(ctx); err != nil {
		c.failAllLocked(ReasonAuthorityDown, err)
		return err
	}
	c.recovered = true
	c.appendEventLocked("authority", "recovered", "", "", "", "", ReasonActive, 0, 0, 0)
	return nil
}

// Refresh reconciles ownership, authority events, leases, keyset and routes.
// On failure all routes are marked unavailable (fail-closed).
func (c *RouteCache) Refresh() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.recovered {
		return ErrNotRecovered
	}
	if err := c.refreshLocked(nil); err != nil {
		c.failAllLocked(ReasonAuthorityDown, err)
		return err
	}
	return nil
}

func (c *RouteCache) refreshLocked(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if err := c.leases.RefreshKeySet(); err != nil {
		return err
	}
	events, err := c.auth.GetEvents(c.lastSeq)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthorityUnavailable, err)
	}
	for _, ev := range events {
		if _, err := c.leases.applyEventLocal(ev); err != nil {
			return err
		}
		if ev.Sequence > c.lastSeq {
			c.lastSeq = ev.Sequence
		}
	}
	units, err := c.auth.ListUnits()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrAuthorityUnavailable, err)
	}
	now := c.now()
	seen := make(map[string]bool, len(units))
	for _, u := range units {
		seen[u.UnitID] = true
		c.updateEntryLocked(u, now)
	}
	for id := range c.entries {
		if !seen[id] {
			delete(c.entries, id)
			c.appendEventLocked("route", "removed", id, "", "", string(RouteUnavailable), ReasonAuthorityMismatch, 0, 0, 0)
		}
	}
	c.rebuildIndexesLocked()
	return nil
}

func (c *RouteCache) updateEntryLocked(u unitauthority.Unit, now time.Time) {
	e := c.computeEntryLocked(u, now)
	old := c.entries[u.UnitID]
	if old != nil && routesEqual(*old, e) {
		e.RouteVersion = old.RouteVersion
		e.TTLMS = c.cfg.RouteTTL.Milliseconds()
		e.UpdatedAt = now
		e.StaleAfter = now.Add(c.cfg.RouteTTL)
		c.entries[u.UnitID] = &e
		return
	}
	prev := c.versions[u.UnitID]
	if old == nil && prev == 0 {
		if u.AuthorityVersion > 0 {
			e.RouteVersion = u.AuthorityVersion
		} else {
			e.RouteVersion = 1
		}
		c.versions[u.UnitID] = e.RouteVersion
	} else {
		e.RouteVersion = c.nextVersionLocked(u.UnitID, u.AuthorityVersion)
	}
	e.TTLMS = c.cfg.RouteTTL.Milliseconds()
	action := "published"
	if old != nil {
		action = "changed"
	}
	e.UpdatedAt = now
	e.StaleAfter = now.Add(c.cfg.RouteTTL)
	entry := e
	c.entries[u.UnitID] = &entry
	c.appendEventLocked("route", action, e.UnitID, e.OwnerNode, e.LeaseID, string(e.State), e.Reason, e.RouteVersion, e.AuthorityVersion, e.OwnershipEpoch)
}

func (c *RouteCache) computeEntryLocked(u unitauthority.Unit, now time.Time) RouteEntry {
	e := RouteEntry{
		World: u.World, UnitID: u.UnitID, CoreRegions: cloneRegions(u.CoreRegions), Players: append([]string(nil), u.Players...),
		OwnerNode: u.Owner, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion,
		PlacementGeneration: u.PlacementGeneration, State: RouteUnavailable, Reason: ReasonUnknownState,
	}
	ready, readyFresh := c.readiness.Get(u.UnitID, u.Owner, u.OwnershipEpoch)
	e.Readiness = ready
	e.NodeHealthy = c.health.Healthy(u.Owner)
	switch u.State {
	case unitauthority.StatePlanned:
		e.State = RoutePlanned
		e.Reason = ReasonPlanned
	case unitauthority.StateDraining:
		e.State = RouteDraining
		e.Reason = ReasonDraining
		e.LeaseID = u.LeaseID
		e.LeaseExpiresAt = u.LeaseExpiresAt
	case unitauthority.StateFenced, unitauthority.StateFailed:
		e.State = RouteFenced
		e.Reason = ReasonFenced
		e.LeaseID = u.LeaseID
		e.LeaseExpiresAt = u.LeaseExpiresAt
	case unitauthority.StateActive:
		e.Reason = c.activeUnavailableReasonLocked(u, ready, readyFresh)
		if e.Reason == "" {
			l, err := c.leases.Get(u.UnitID)
			if err != nil {
				e.Reason = leaseReason(err)
			} else if l.LeaseID != u.LeaseID || l.Owner != u.Owner || l.Epoch != u.OwnershipEpoch || l.AuthorityVersion != u.AuthorityVersion ||
				(!u.LeaseExpiresAt.IsZero() && u.LeaseExpiresAt.UnixMilli() != l.ExpiresAt.UnixMilli()) {
				e.Reason = ReasonLeaseMismatch
			} else {
				e.State = RouteActive
				e.Ready = true
				e.Reason = ReasonActive
				e.LeaseID = l.LeaseID
				e.LeaseExpiresAt = l.ExpiresAt
			}
		}
	default:
		e.State = RouteUnavailable
		e.Reason = ReasonUnknownState
	}
	e.TTLMS = c.cfg.RouteTTL.Milliseconds()
	e.UpdatedAt = now
	e.StaleAfter = now.Add(c.cfg.RouteTTL)
	return e
}

func (c *RouteCache) activeUnavailableReasonLocked(u unitauthority.Unit, ready Readiness, readyFresh bool) string {
	if !c.health.Healthy(u.Owner) {
		return ReasonNodeUnhealthy
	}
	if !readyFresh {
		if ready.AllReady() {
			return ReasonReadinessStale
		}
		return ReasonReadiness
	}
	if !ready.AllReady() {
		return ReasonReadiness
	}
	if u.LeaseID == "" {
		return ReasonLeaseMissing
	}
	return ""
}

func leaseReason(err error) string {
	switch {
	case errors.Is(err, ErrLeaseMissing):
		return ReasonLeaseMissing
	case errors.Is(err, ErrLeaseExpired):
		return ReasonLeaseExpired
	case errors.Is(err, ErrLeaseInvalid):
		return ReasonLeaseInvalid
	default:
		return ReasonLeaseMissing
	}
}

func (c *RouteCache) rebuildIndexesLocked() {
	c.players = map[string]string{}
	c.regions = map[regionKey]string{}
	for _, e := range c.entries {
		for _, p := range e.Players {
			c.players[p] = e.UnitID
		}
		for _, r := range e.CoreRegions {
			c.regions[regionKey{world: e.World, x: r.X, z: r.Z}] = e.UnitID
		}
	}
}

func (c *RouteCache) nextVersionLocked(unitID string, authorityVersion uint64) uint64 {
	v := c.versions[unitID] + 1
	if v < authorityVersion {
		v = authorityVersion
	}
	if v == 0 {
		v = 1
	}
	c.versions[unitID] = v
	return v
}

func routesEqual(a, b RouteEntry) bool {
	if a.World != b.World || a.UnitID != b.UnitID || a.OwnerNode != b.OwnerNode || a.OwnershipEpoch != b.OwnershipEpoch || a.TTLMS != b.TTLMS ||
		a.AuthorityVersion != b.AuthorityVersion || a.PlacementGeneration != b.PlacementGeneration || a.State != b.State ||
		a.Ready != b.Ready || a.Reason != b.Reason || a.NodeHealthy != b.NodeHealthy || a.LeaseID != b.LeaseID {
		return false
	}
	if !a.LeaseExpiresAt.Equal(b.LeaseExpiresAt) {
		return false
	}
	if a.Readiness.TickReady != b.Readiness.TickReady || a.Readiness.DataReady != b.Readiness.DataReady ||
		a.Readiness.SubscriptionReady != b.Readiness.SubscriptionReady || a.Readiness.GlobalWorldDataReady != b.Readiness.GlobalWorldDataReady {
		return false
	}
	if len(a.CoreRegions) != len(b.CoreRegions) || len(a.Players) != len(b.Players) {
		return false
	}
	for i := range a.CoreRegions {
		if a.CoreRegions[i] != b.CoreRegions[i] {
			return false
		}
	}
	for i := range a.Players {
		if a.Players[i] != b.Players[i] {
			return false
		}
	}
	return true
}

// LookupUnit verifies the current projection against authority, readiness, node
// health, lease and route TTL. Old expectations are rejected with ErrStaleRoute.
func (c *RouteCache) LookupUnit(unitID string, expect *RouteExpectation) (RouteEntry, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.recovered {
		return RouteEntry{}, ErrNotRecovered
	}
	e, ok := c.entries[unitID]
	if !ok {
		return RouteEntry{}, ErrNoRoute
	}
	now := c.now()
	if !now.Before(e.StaleAfter) {
		c.evictEntryLocked(unitID, ReasonRouteTTLExpired)
		return cloneRouteEntry(*c.entries[unitID]), ErrRouteUnavailable
	}
	u, err := c.auth.GetUnit(unitID)
	if err != nil {
		c.evictEntryLocked(unitID, ReasonAuthorityDown)
		return cloneRouteEntry(*c.entries[unitID]), fmt.Errorf("%w: %v", ErrAuthorityUnavailable, err)
	}
	c.updateEntryLocked(u, now)
	e = c.entries[unitID]
	if e == nil {
		return RouteEntry{}, ErrNoRoute
	}
	if e.State != RouteActive {
		return cloneRouteEntry(*e), ErrRouteUnavailable
	}
	cur, err := c.auth.ValidateLease(e.LeaseID, e.OwnerNode)
	if err != nil {
		c.leases.invalidateLocal(unitID)
		c.evictEntryLocked(unitID, leaseReason(err))
		return cloneRouteEntry(*c.entries[unitID]), fmt.Errorf("%w: %v", ErrRouteUnavailable, err)
	}
	if cur.LeaseID != e.LeaseID || cur.UnitID != e.UnitID || cur.Owner != e.OwnerNode || cur.Epoch != e.OwnershipEpoch || cur.AuthorityVersion != e.AuthorityVersion {
		c.leases.invalidateLocal(unitID)
		c.evictEntryLocked(unitID, ReasonLeaseMismatch)
		return cloneRouteEntry(*c.entries[unitID]), ErrRouteUnavailable
	}
	if expect != nil {
		if (expect.World != "" && expect.World != e.World) ||
			(expect.RouteVersion != 0 && expect.RouteVersion != e.RouteVersion) ||
			(expect.AuthorityVersion != 0 && expect.AuthorityVersion != e.AuthorityVersion) ||
			(expect.OwnershipEpoch != 0 && expect.OwnershipEpoch != e.OwnershipEpoch) {
			return cloneRouteEntry(*e), ErrStaleRoute
		}
	}
	return cloneRouteEntry(*e), nil
}

// ValidateRoute is LookupUnit with an explicit stale-route expectation.
func (c *RouteCache) ValidateRoute(unitID string, expect RouteExpectation) (RouteEntry, error) {
	return c.LookupUnit(unitID, &expect)
}

func (c *RouteCache) LookupPlayer(player string) (RouteEntry, error) {
	c.mu.Lock()
	if !c.recovered {
		c.mu.Unlock()
		return RouteEntry{}, ErrNotRecovered
	}
	unitID := c.players[player]
	c.mu.Unlock()
	if unitID == "" {
		return RouteEntry{}, ErrNoRoute
	}
	e, err := c.LookupUnit(unitID, nil)
	if err != nil {
		return e, err
	}
	found := false
	for _, p := range e.Players {
		if p == player {
			found = true
			break
		}
	}
	if !found {
		return e, ErrNoRoute
	}
	return e, nil
}

func (c *RouteCache) LookupRegion(world string, x, z int) (RouteEntry, error) {
	c.mu.Lock()
	if !c.recovered {
		c.mu.Unlock()
		return RouteEntry{}, ErrNotRecovered
	}
	unitID := c.regions[regionKey{world: world, x: x, z: z}]
	c.mu.Unlock()
	if unitID == "" {
		return RouteEntry{}, ErrNoRoute
	}
	e, err := c.LookupUnit(unitID, nil)
	if err != nil {
		return e, err
	}
	found := false
	for _, r := range e.CoreRegions {
		if r.X == x && r.Z == z {
			found = true
			break
		}
	}
	if !found || e.World != world {
		return e, ErrNoRoute
	}
	return e, nil
}

func (c *RouteCache) Entry(unitID string) (RouteEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[unitID]
	if !ok {
		return RouteEntry{}, false
	}
	return cloneRouteEntry(*e), true
}

func cloneRouteEntry(e RouteEntry) RouteEntry {
	e.CoreRegions = cloneRegions(e.CoreRegions)
	e.Players = append([]string(nil), e.Players...)
	return e
}

// ApplyEvent consumes a W1 authority event. Ownership/transfer changes and
// lease revocations evict the affected route immediately; version advancement
// also marks an old route unavailable until a refresh reconciles it.
func (c *RouteCache) ApplyEvent(ev unitauthority.AuthorityEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ev.Sequence > c.lastSeq {
		c.lastSeq = ev.Sequence
	}
	if _, err := c.leases.applyEventLocal(ev); err != nil {
		c.failAllLocked(ReasonAuthorityDown, err)
		return err
	}
	if !c.recovered {
		return nil
	}
	e := c.entries[ev.UnitID]
	switch ev.Kind {
	case "lease":
		if e != nil && (ev.State == "REVOKED" || ev.AuthorityVersion > e.AuthorityVersion) {
			c.evictEntryLocked(ev.UnitID, "lease_"+ev.State)
		}
	case "ownership":
		if e != nil && (ev.Owner != e.OwnerNode || ev.OwnershipEpoch != e.OwnershipEpoch || ev.AuthorityVersion > e.AuthorityVersion) {
			c.evictEntryLocked(ev.UnitID, ReasonAuthorityEvent)
		}
	case "transfer":
		if e != nil && (ev.AuthorityVersion > e.AuthorityVersion || ev.Owner != e.OwnerNode || ev.OwnershipEpoch != e.OwnershipEpoch) {
			c.evictEntryLocked(ev.UnitID, ReasonAuthorityEvent)
		}
	case "keyset":
		// keyset refresh already happened in LeaseCache.ApplyEvent
	}
	return nil
}

// EvictUnit is called when a forwarded lease revocation/release or an
// authority lease event is observed. It takes the route down immediately; a
// later Refresh may republish after authority/lease validation.
func (c *RouteCache) EvictUnit(unitID, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.recovered {
		return
	}
	if reason == "" {
		reason = ReasonRouteEvicted
	}
	c.evictEntryLocked(unitID, reason)
}

func (c *RouteCache) evictEntryLocked(unitID, reason string) {
	e, ok := c.entries[unitID]
	if !ok {
		return
	}
	if e.State == RouteUnavailable && e.Reason == reason {
		e.UpdatedAt = c.now()
		e.StaleAfter = c.now().Add(c.cfg.RouteTTL)
		return
	}
	e.State = RouteUnavailable
	e.Ready = false
	e.Reason = reason
	e.LeaseID = ""
	e.LeaseExpiresAt = time.Time{}
	e.RouteVersion = c.nextVersionLocked(unitID, e.AuthorityVersion)
	e.TTLMS = c.cfg.RouteTTL.Milliseconds()
	e.UpdatedAt = c.now()
	e.StaleAfter = c.now().Add(c.cfg.RouteTTL)
	c.appendEventLocked("route", "evict", e.UnitID, e.OwnerNode, "", string(e.State), reason, e.RouteVersion, e.AuthorityVersion, e.OwnershipEpoch)
}

func (c *RouteCache) failAllLocked(reason string, err error) {
	_ = err
	for id := range c.entries {
		c.evictEntryLocked(id, reason)
	}
	if c.leases != nil {
		c.leases.invalidateAllLocal()
	}
}

func (c *RouteCache) appendEventLocked(kind, action, unitID, node, leaseID, state, reason string, routeVersion, authVersion, epoch uint64) {
	c.events = append(c.events, RouteEvent{
		Sequence: c.nextEventSeqLocked(), At: c.now(), Kind: kind, Action: action, UnitID: unitID, Node: node, LeaseID: leaseID,
		State: state, Reason: reason, RouteVersion: routeVersion, AuthorityVersion: authVersion, OwnershipEpoch: epoch, TTLMs: c.cfg.RouteTTL.Milliseconds(),
	})
	c.trimEventsLocked()
}

func (c *RouteCache) nextEventSeqLocked() uint64 { c.eventSeq++; return c.eventSeq }
func (c *RouteCache) trimEventsLocked() {
	if len(c.events) > c.cfg.EventLimit {
		c.events = append([]RouteEvent(nil), c.events[len(c.events)-c.cfg.EventLimit:]...)
	}
}

func (c *RouteCache) Events() []RouteEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]RouteEvent(nil), c.events...)
}

// StartWatch applies W1 WatchOwnership events and refreshes the projection.
// It is optional in lab tests; Refresh/ApplyEvent provide polling fallback.
func (c *RouteCache) StartWatch(ctx context.Context, poll time.Duration) error {
	if poll <= 0 {
		poll = c.cfg.PollInterval
	}
	c.mu.Lock()
	if !c.recovered {
		c.mu.Unlock()
		return ErrNotRecovered
	}
	if c.watchCancel != nil {
		c.mu.Unlock()
		return nil
	}
	after := c.lastSeq
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	c.watchCancel = cancel
	c.watchDone = done
	c.mu.Unlock()
	ch, err := c.auth.WatchOwnership(wctx, after, poll)
	if err != nil {
		cancel()
		c.mu.Lock()
		c.watchCancel = nil
		c.watchDone = nil
		c.mu.Unlock()
		close(done)
		return err
	}
	go func() {
		defer close(done)
		for {
			select {
			case ev, ok := <-ch:
				if !ok {
					return
				}
				_ = c.ApplyEvent(ev)
				_ = c.Refresh()
			case <-wctx.Done():
				// W1 WatchOwnership owns a private polling goroutine and closes ch
				// when its context is done. Drain until closed before returning so
				// StopWatch does not let the caller close the authority DB while
				// W1's watcher is still polling.
				for range ch {
				}
				return
			}
		}
	}()
	return nil
}

func (c *RouteCache) StopWatch() {
	c.mu.Lock()
	cancel := c.watchCancel
	done := c.watchDone
	c.watchCancel = nil
	c.watchDone = nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}
