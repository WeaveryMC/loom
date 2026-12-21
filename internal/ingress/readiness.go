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

var nodeIDPattern = regexp.MustCompile("^[A-Za-z0-9_.-]{1,64}$")

// ErrInvalidReadinessReport means a readiness projection is malformed and was
// not accepted. The HTTP handler invalidates the node's prior projection when
// this happens so a malformed report can never leave an older ready report in
// effect.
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

// ValidateReadinessReport validates schema, explicit field presence and
// standby/Region invariants without binding a reporter identity. The route
// engine also calls it so a ReadinessStore that bypasses HTTP normalisation
// (for example an in-process store) still cannot fail open on a missing field
// or an old schema. Staleness is evaluated separately by the engine.
func ValidateReadinessReport(report ReadinessReport) error {
	if report.SchemaVersion != ReadinessSchemaVersion {
		return fmt.Errorf("%w: unsupported schema_version %d (want %d)", ErrInvalidReadinessReport,
			report.SchemaVersion, ReadinessSchemaVersion)
	}
	required := []struct {
		name  string
		value *bool
	}{
		{"active", report.Active},
		{"standby_enabled", report.StandbyEnabled},
		{"healthy", report.Healthy},
		{"server_ready", report.ServerReady},
		{"gameplay_admission_done", report.GameplayAdmissionDone},
		{"worldstore_online_ready", report.WorldStoreOnlineReady},
		{"world_data_ready", report.WorldDataReady},
	}
	for _, field := range required {
		if field.value == nil {
			return fmt.Errorf("%w: missing required field %s", ErrInvalidReadinessReport, field.name)
		}
	}
	if report.StaleMillis < MinStaleMillis || report.StaleMillis > MaxStaleMillis {
		return fmt.Errorf("%w: stale_ms must be %d..%d (explicitly required)", ErrInvalidReadinessReport,
			MinStaleMillis, MaxStaleMillis)
	}
	if *report.StandbyEnabled {
		if report.StandbyActivated == nil {
			return fmt.Errorf("%w: missing required field standby_activated for standby-enabled node",
				ErrInvalidReadinessReport)
		}
		switch report.StandbyState {
		case StandbyStateWaiting, StandbyStateActivated, StandbyStateReady, StandbyStateFailed:
		default:
			return fmt.Errorf("%w: invalid standby_state %q", ErrInvalidReadinessReport, report.StandbyState)
		}
	} else {
		if report.StandbyActivated != nil && *report.StandbyActivated {
			return fmt.Errorf("%w: standby_activated=true requires standby_enabled=true", ErrInvalidReadinessReport)
		}
		if report.StandbyState != "" && report.StandbyState != "none" {
			return fmt.Errorf("%w: standby_state %q requires standby_enabled=true", ErrInvalidReadinessReport,
				report.StandbyState)
		}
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

func readinessRequiredFieldsPresent(report ReadinessReport) bool {
	return report.Active != nil && report.StandbyEnabled != nil && report.Healthy != nil &&
		report.ServerReady != nil && report.GameplayAdmissionDone != nil &&
		report.WorldStoreOnlineReady != nil && report.WorldDataReady != nil
}

// NormalizeReadinessReport validates a schema-version-2 report and enforces
// explicit presence of security/readiness fields. It does not decide whether
// the node is ready (for example a valid standby waiting report is stored and
// evaluated fail-closed by the engine). It does not validate reporter identity;
// the HTTP layer binds each readiness POST to a per-node credential.
func NormalizeReadinessReport(nodeID string, report *ReadinessReport) error {
	if !nodeIDPattern.MatchString(nodeID) {
		return fmt.Errorf("%w: invalid node id %q", ErrInvalidReadinessReport, nodeID)
	}
	return ValidateReadinessReport(*report)
}

// Report stores a readiness projection and wakes waiters.
func (store *MemoryReadiness) Report(nodeID string, report ReadinessReport, observedAt time.Time) {
	store.mu.Lock()
	defer store.mu.Unlock()
	report.Regions = append([]RegionReadiness(nil), report.Regions...)
	store.entries[nodeID] = readinessEntry{report: report, observedAt: observedAt}
	store.wakeLocked()
}

// Invalidate removes a node's projection and wakes waiters. It is used when an
// authenticated node sends a malformed report (fail closed) and by tests.
func (store *MemoryReadiness) Invalidate(nodeID string) {
	store.mu.Lock()
	defer store.mu.Unlock()
	delete(store.entries, nodeID)
	store.wakeLocked()
}

func (store *MemoryReadiness) wakeLocked() {
	close(store.wait)
	store.wait = make(chan struct{})
}

// Snapshot returns the latest stored projection for nodeID. A missing report
// returns found=false. An expired report is still returned with found=true;
// the route engine computes freshness against report.StaleMillis and fails
// closed when it is stale.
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
