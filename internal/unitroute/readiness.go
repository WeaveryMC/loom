package unitroute

import (
	"sync"
	"time"
)

type readinessEntry struct {
	owner string
	epoch uint64
	ready Readiness
}

// ReadinessRegistry is a controlled W2 readiness stub keyed by unit+owner+epoch.
// The epoch binding prevents readiness from a previous ownership epoch from
// making a new owner active. Missing, mismatched, or expired entries are not ready.
type ReadinessRegistry struct {
	mu      sync.Mutex
	now     func() time.Time
	ttl     time.Duration
	entries map[string]readinessEntry
}

func NewReadinessRegistry(now func() time.Time, ttl time.Duration) *ReadinessRegistry {
	if now == nil {
		now = time.Now
	}
	if ttl <= 0 {
		ttl = 2 * time.Second
	}
	return &ReadinessRegistry{now: now, ttl: ttl, entries: map[string]readinessEntry{}}
}

// Set records stub readiness for unit in the given owner/epoch. If UpdatedAt
// is zero the registry clock is used. Callers may set future/updated values
// explicitly for expiry tests.
func (r *ReadinessRegistry) Set(unitID, owner string, epoch uint64, ready Readiness) error {
	if unitID == "" || owner == "" || epoch == 0 {
		return ErrPlanInvalid
	}
	if ready.UpdatedAt.IsZero() {
		ready.UpdatedAt = r.now()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries[unitID] = readinessEntry{owner: owner, epoch: epoch, ready: ready}
	return nil
}

// Get returns the snapshot and whether it is fresh. A snapshot for a different
// owner/epoch is reported as not fresh (zero snapshot) so route projection
// cannot use readiness across ownership changes.
func (r *ReadinessRegistry) Get(unitID, owner string, epoch uint64) (Readiness, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[unitID]
	if !ok || e.owner != owner || e.epoch != epoch {
		return Readiness{}, false
	}
	if r.now().Sub(e.ready.UpdatedAt) > r.ttl {
		return e.ready, false
	}
	return e.ready, true
}

func (r *ReadinessRegistry) Clear(unitID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.entries, unitID)
}

type healthEntry struct {
	healthy   bool
	updatedAt time.Time
}

// NodeHealthRegistry is the controlled node-health stub. Missing or expired
// nodes are unhealthy (fail-closed).
type NodeHealthRegistry struct {
	mu      sync.Mutex
	now     func() time.Time
	ttl     time.Duration
	entries map[string]healthEntry
}

func NewNodeHealthRegistry(now func() time.Time, ttl time.Duration) *NodeHealthRegistry {
	if now == nil {
		now = time.Now
	}
	if ttl <= 0 {
		ttl = 2 * time.Second
	}
	return &NodeHealthRegistry{now: now, ttl: ttl, entries: map[string]healthEntry{}}
}

func (n *NodeHealthRegistry) Set(node string, healthy bool) {
	n.SetAt(node, healthy, n.now())
}

func (n *NodeHealthRegistry) SetAt(node string, healthy bool, at time.Time) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.entries[node] = healthEntry{healthy: healthy, updatedAt: at}
}

func (n *NodeHealthRegistry) Healthy(node string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	e, ok := n.entries[node]
	if !ok {
		return false
	}
	if n.now().Sub(e.updatedAt) > n.ttl {
		return false
	}
	return e.healthy
}

func (n *NodeHealthRegistry) Clear(node string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.entries, node)
}
