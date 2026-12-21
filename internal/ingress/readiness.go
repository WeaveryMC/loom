package ingress

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/google/uuid"
)

var nodeIDPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// ErrInvalidReadinessReport means a readiness projection is malformed and was
// not accepted. Unknown/missing checks are represented by false booleans and
// are evaluated fail-closed by the route engine.
var ErrInvalidReadinessReport = errors.New("invalid readiness report")

type readinessEntry struct {
	report     ReadinessReport
	observedAt time.Time
}

// MemoryReadiness is an in-memory, fail-closed readiness projection store.
// It is intentionally not persisted: after a route-service restart every
// target is unready until a fresh report arrives.
type MemoryReadiness struct {
	mu      sync.RWMutex
	entries map[string]readinessEntry
	wait    chan struct{}
}

// NewMemoryReadiness creates an empty readiness store.
func NewMemoryReadiness() *MemoryReadiness {
	return &MemoryReadiness{entries: make(map[string]readinessEntry), wait: make(chan struct{})}
}

// NormalizeReadinessReport validates a report and fills the default stale
// window. It does not validate whether the reporter is authorized to report
// for nodeID; the HTTP layer authenticates the control channel.
func NormalizeReadinessReport(nodeID string, report *ReadinessReport) error {
	if !nodeIDPattern.MatchString(nodeID) {
		return fmt.Errorf("%w: invalid node id %q", ErrInvalidReadinessReport, nodeID)
	}
	if report.StaleMillis == 0 {
		report.StaleMillis = DefaultStaleMillis
	}
	if report.StaleMillis < MinStaleMillis || report.StaleMillis > MaxStaleMillis {
		return fmt.Errorf("%w: stale_ms must be %d..%d", ErrInvalidReadinessReport, MinStaleMillis, MaxStaleMillis)
	}
	seen := make(map[string]struct{}, len(report.Regions))
	for index := range report.Regions {
		entry := &report.Regions[index]
		if err := (region.ID{World: entry.World, X: entry.X, Z: entry.Z}).Validate(); err != nil {
			return fmt.Errorf("%w: regions[%d]: %v", ErrInvalidReadinessReport, index, err)
		}
		key := fmt.Sprintf("%s/%d/%d", entry.World, entry.X, entry.Z)
		if _, exists := seen[key]; exists {
			return fmt.Errorf("%w: duplicate region %s", ErrInvalidReadinessReport, key)
		}
		seen[key] = struct{}{}
	}
	return nil
}

// Report stores a readiness projection and wakes waiters.
func (store *MemoryReadiness) Report(nodeID string, report ReadinessReport, observedAt time.Time) {
	store.mu.Lock()
	defer store.mu.Unlock()
	report.Regions = append([]RegionReadiness(nil), report.Regions...)
	store.entries[nodeID] = readinessEntry{report: report, observedAt: observedAt}
	close(store.wait)
	store.wait = make(chan struct{})
}

// Snapshot returns the latest projection for nodeID. A missing or expired
// report is still returned with found=false; callers must treat it as unready.
func (store *MemoryReadiness) Snapshot(nodeID string, now time.Time) (ReadinessReport, time.Time, bool) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	entry, exists := store.entries[nodeID]
	if !exists {
		return ReadinessReport{}, time.Time{}, false
	}
	report := entry.report
	report.Regions = append([]RegionReadiness(nil), entry.report.Regions...)
	return report, entry.observedAt, true
}

// Wait blocks until the next readiness update, the timeout elapses, or the
// context is cancelled. The caller must re-evaluate its route after wakeup.
func (store *MemoryReadiness) Wait(ctx context.Context, timeout time.Duration) bool {
	if timeout <= 0 {
		return false
	}
	store.mu.RLock()
	ch := store.wait
	store.mu.RUnlock()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	case <-ctx.Done():
		return false
	}
}

// IsUUID reports whether value is a canonical lowercase UUID accepted by the
// session store.
func IsUUID(value string) bool {
	parsed, err := uuid.Parse(value)
	return err == nil && parsed.String() == value
}

// IsNodeID reports whether value is a valid node id for route/readiness APIs.
func IsNodeID(value string) bool { return nodeIDPattern.MatchString(value) }

// RegionKey is the canonical map key used in logs and route caches.
func RegionKey(world string, x, z int) string {
	return fmt.Sprintf("%s/%d/%d", world, x, z)
}

// compile-time assertion that MemoryReadiness implements the interface.
var _ ReadinessStore = (*MemoryReadiness)(nil)
