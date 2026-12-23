package w6entry

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
	"github.com/WeaveryMC/loom/internal/unitstore"
)

type ReadinessSample struct {
	UnitID           string        `json:"unit_id,omitempty"`
	NodeID           string        `json:"node_id,omitempty"`
	World            string        `json:"world,omitempty"`
	OwnerNode        string        `json:"owner_node,omitempty"`
	OwnershipEpoch   uint64        `json:"ownership_epoch,omitempty"`
	AuthorityVersion uint64        `json:"authority_version,omitempty"`
	RouteVersion     uint64        `json:"route_version,omitempty"`
	Source           string        `json:"source"`
	ObservedAt       time.Time     `json:"observed_at"`
	TTL              time.Duration `json:"ttl"`
	Ready            bool          `json:"ready"`
	Error            string        `json:"error,omitempty"`
}

const readinessSkew = 2 * time.Second

// DefaultReadinessTTL is shared by ReadinessManager's cap and the W1/W3/
// heartbeat/subscription providers. Providers must not report a TTL above the
// manager cap (fail-closed).
const DefaultReadinessTTL = 2 * time.Second

func (s ReadinessSample) fresh(now time.Time) bool {
	if !s.Ready || s.Source == "" || s.TTL <= 0 || s.ObservedAt.IsZero() {
		return false
	}
	if s.ObservedAt.After(now.Add(readinessSkew)) {
		return false
	}
	if now.Sub(s.ObservedAt) > s.TTL {
		return false
	}
	return true
}

type TickReadySource interface {
	UnitTickReady(unitID string) (ReadinessSample, error)
}
type DataReadySource interface {
	UnitDataReady(unitID string) (ReadinessSample, error)
}
type SubscriptionReadySource interface {
	UnitSubscriptionReady(unitID string) (ReadinessSample, error)
}
type GlobalWorldDataReadySource interface {
	GlobalWorldDataReady() (GlobalWorldDataStatus, error)
}
type NodeHealthSource interface {
	NodeHealth(nodeID string) (ReadinessSample, error)
}
type LeaseReadySource interface {
	ValidateUnitLease(unitID, node string) (ReadinessSample, error)
}

// ReadinessManager is the W6 real-readiness bridge. It drives the W2
// ReadinessRegistry/NodeHealthRegistry from actual provider interfaces; W2
// stub values are never accepted as W6 evidence.
type ReadinessManager struct {
	Units          UnitLister
	Tick           TickReadySource
	Data           DataReadySource
	Subscription   SubscriptionReadySource
	Global         GlobalWorldDataReadySource
	Health         NodeHealthSource
	Lease          LeaseReadySource
	Registry       *unitroute.ReadinessRegistry
	HealthRegistry *unitroute.NodeHealthRegistry
	Now            func() time.Time
	TTL            time.Duration

	mu         sync.Mutex
	seenUnits  map[string]struct{}
	seenOwners map[string]struct{}
}

func (m *ReadinessManager) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

func (m *ReadinessManager) maxTTL() time.Duration {
	if m.TTL > 0 {
		return m.TTL
	}
	return DefaultReadinessTTL
}

func (m *ReadinessManager) sampleFresh(s ReadinessSample, now time.Time) bool {
	return s.fresh(now) && s.TTL <= m.maxTTL()
}

// checkUnitSample requires the full authoritative unit identity; missing/zero
// UnitID/owner/epoch/authority is never treated as a wildcard.
func (m *ReadinessManager) checkUnitSample(s ReadinessSample, u unitauthority.Unit, now time.Time) bool {
	if !m.sampleFresh(s, now) {
		return false
	}
	if s.UnitID != u.UnitID || s.OwnerNode != u.Owner || s.OwnershipEpoch != u.OwnershipEpoch || s.AuthorityVersion != u.AuthorityVersion {
		return false
	}
	if s.World != "" && s.World != u.World {
		return false
	}
	return true
}

type unitReadiness struct {
	unit     unitauthority.Unit
	tickOK   bool
	dataOK   bool
	subOK    bool
	leaseOK  bool
	healthOK bool
	globalOK bool
}

// Refresh refreshes every unit from real providers and writes W2 registries.
// Node health is AND-aggregated across all units currently owned by a node
// (never last-write-wins), and each unit's readiness is lease-gated. A missing/
// failed/stale/malformed provider produces false/fail-closed readiness; only an
// actual W1 ListUnits error returns an error.
func (m *ReadinessManager) Refresh(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if m == nil || m.Units == nil || m.Registry == nil || m.HealthRegistry == nil {
		return ErrReadinessUnavailable
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	units, err := m.Units.ListUnits()
	if err != nil {
		return fmt.Errorf("%w: %v", ErrReadinessUnavailable, err)
	}
	now := m.now()
	globalOK := false
	if m.Global != nil {
		gs, err := m.Global.GlobalWorldDataReady()
		if err == nil {
			globalOK = globalStatusReady(gs, now)
		}
	}
	results := make([]unitReadiness, 0, len(units))
	ownerHealth := map[string]bool{}
	for _, u := range units {
		if u.Owner == "" {
			continue
		}
		r := unitReadiness{unit: u, globalOK: globalOK}
		if m.Tick != nil {
			s, err := m.Tick.UnitTickReady(u.UnitID)
			if err == nil {
				r.tickOK = m.checkUnitSample(s, u, now)
			}
		}
		if m.Data != nil {
			s, err := m.Data.UnitDataReady(u.UnitID)
			if err == nil {
				r.dataOK = m.checkUnitSample(s, u, now)
			}
		}
		if m.Subscription != nil {
			s, err := m.Subscription.UnitSubscriptionReady(u.UnitID)
			if err == nil {
				r.subOK = m.checkUnitSample(s, u, now)
			}
		}
		if m.Lease != nil {
			s, err := m.Lease.ValidateUnitLease(u.UnitID, u.Owner)
			if err == nil {
				r.leaseOK = m.checkUnitSample(s, u, now) && s.NodeID == u.Owner
			}
		}
		if m.Health != nil {
			s, err := m.Health.NodeHealth(u.Owner)
			if err == nil {
				r.healthOK = m.sampleFresh(s, now) && s.NodeID == u.Owner
			}
		}
		if _, ok := ownerHealth[u.Owner]; !ok {
			ownerHealth[u.Owner] = true
		}
		ownerHealth[u.Owner] = ownerHealth[u.Owner] && r.healthOK && r.leaseOK
		results = append(results, r)
	}
	for _, r := range results {
		u := r.unit
		ready := unitroute.Readiness{TickReady: r.tickOK, DataReady: r.dataOK, SubscriptionReady: r.subOK, GlobalWorldDataReady: r.globalOK, UpdatedAt: now}
		if !r.leaseOK {
			ready = unitroute.Readiness{UpdatedAt: now}
		}
		if err := m.Registry.Set(u.UnitID, u.Owner, u.OwnershipEpoch, ready); err != nil {
			return err
		}
	}
	for owner, healthy := range ownerHealth {
		m.HealthRegistry.SetAt(owner, healthy, now)
	}
	// Clear entries for units/owners that are no longer active/held, so a
	// removed unit or an owner with no remaining unit cannot leave stale
	// health/readiness in W2.
	currentUnits := make(map[string]struct{}, len(results))
	currentOwners := make(map[string]struct{}, len(ownerHealth))
	for _, r := range results {
		currentUnits[r.unit.UnitID] = struct{}{}
		currentOwners[r.unit.Owner] = struct{}{}
	}
	for unitID := range m.seenUnits {
		if _, ok := currentUnits[unitID]; !ok {
			m.Registry.Clear(unitID)
		}
	}
	for owner := range m.seenOwners {
		if _, ok := currentOwners[owner]; !ok {
			m.HealthRegistry.Clear(owner)
		}
	}
	m.seenUnits = currentUnits
	m.seenOwners = currentOwners
	return nil
}

// AuthorityReader is the W1 public read surface used by the real adapters.
type AuthorityReader interface {
	GetUnit(unitID string) (unitauthority.Unit, error)
	ListUnits() ([]unitauthority.Unit, error)
	ValidateLease(leaseID, node string) (unitauthority.Lease, error)
	GetAuthorityHead() (uint64, error)
}

type AuthorityTickSource struct {
	Authority AuthorityReader
	Now       func() time.Time
	TTL       time.Duration
}

func (a *AuthorityTickSource) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}
func (a *AuthorityTickSource) UnitTickReady(unitID string) (ReadinessSample, error) {
	if a == nil || a.Authority == nil {
		return ReadinessSample{}, ErrReadinessUnavailable
	}
	u, err := a.Authority.GetUnit(unitID)
	if err != nil {
		return ReadinessSample{}, err
	}
	ready := false
	if u.State == unitauthority.StateActive && u.LeaseID != "" {
		if _, err := a.Authority.ValidateLease(u.LeaseID, u.Owner); err == nil {
			ready = true
		}
	}
	ttl := a.TTL
	if ttl <= 0 {
		ttl = DefaultReadinessTTL
	}
	return ReadinessSample{UnitID: u.UnitID, NodeID: u.Owner, World: u.World, OwnerNode: u.Owner, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion, Source: "w1-authority-tick", ObservedAt: a.now(), TTL: ttl, Ready: ready}, nil
}

type AuthorityLeaseSource struct {
	Authority AuthorityReader
	Now       func() time.Time
	TTL       time.Duration
}

func (a *AuthorityLeaseSource) now() time.Time {
	if a.Now != nil {
		return a.Now()
	}
	return time.Now()
}
func (a *AuthorityLeaseSource) ValidateUnitLease(unitID, node string) (ReadinessSample, error) {
	if a == nil || a.Authority == nil {
		return ReadinessSample{}, ErrReadinessUnavailable
	}
	u, err := a.Authority.GetUnit(unitID)
	if err != nil {
		return ReadinessSample{}, err
	}
	ready := false
	if u.State == unitauthority.StateActive && u.Owner == node && u.LeaseID != "" {
		if _, err := a.Authority.ValidateLease(u.LeaseID, node); err == nil {
			ready = true
		}
	}
	ttl := a.TTL
	if ttl <= 0 {
		ttl = DefaultReadinessTTL
	}
	return ReadinessSample{UnitID: u.UnitID, NodeID: node, World: u.World, OwnerNode: node, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion, Source: "w1-authority-lease", ObservedAt: a.now(), TTL: ttl, Ready: ready}, nil
}

type UnitstoreDataSource struct {
	mu                sync.Mutex
	Stores            map[string]*unitstore.Store
	OwnerNodes        map[string]string
	AuthorityVersions map[string]uint64
	Now               func() time.Time
	TTL               time.Duration
}

func (d *UnitstoreDataSource) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}
func (d *UnitstoreDataSource) Put(unitID string, s *unitstore.Store) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Stores == nil {
		d.Stores = map[string]*unitstore.Store{}
	}
	d.Stores[unitID] = s
}

// SetIdentity supplies the W1-derived owner/authority identity for a W3 data
// store; without it the data sample is intentionally missing identity and is
// rejected by ReadinessManager (fail-closed).
func (d *UnitstoreDataSource) SetIdentity(unitID, owner string, authorityVersion uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.OwnerNodes == nil {
		d.OwnerNodes = map[string]string{}
	}
	if d.AuthorityVersions == nil {
		d.AuthorityVersions = map[string]uint64{}
	}
	d.OwnerNodes[unitID] = owner
	d.AuthorityVersions[unitID] = authorityVersion
}

func (d *UnitstoreDataSource) UnitDataReady(unitID string) (ReadinessSample, error) {
	d.mu.Lock()
	s := d.Stores[unitID]
	owner := d.OwnerNodes[unitID]
	auth := d.AuthorityVersions[unitID]
	d.mu.Unlock()
	if s == nil {
		return ReadinessSample{UnitID: unitID, Source: "w3-unitstore", ObservedAt: d.now(), Ready: false}, nil
	}
	rec := s.Recovery()
	id := rec.Identity
	ttl := d.TTL
	if ttl <= 0 {
		ttl = DefaultReadinessTTL
	}
	ready := id.UnitID == unitID && owner != "" && auth != 0
	return ReadinessSample{UnitID: id.UnitID, World: id.World, OwnerNode: owner, OwnershipEpoch: id.OwnershipEpoch, AuthorityVersion: auth, Source: "w3-unitstore-recovery", ObservedAt: d.now(), TTL: ttl, Ready: ready}, nil
}

// HeartbeatHealthSource is a lab node-health provider (real heartbeat/TTL, not
// the W2 node health stub). Tests/providers report actual node heartbeats.
type HeartbeatHealthSource struct {
	mu    sync.Mutex
	now   func() time.Time
	ttl   time.Duration
	beats map[string]time.Time
}

func NewHeartbeatHealthSource(now func() time.Time, ttl time.Duration) *HeartbeatHealthSource {
	if now == nil {
		now = time.Now
	}
	if ttl <= 0 {
		ttl = DefaultReadinessTTL
	}
	return &HeartbeatHealthSource{now: now, ttl: ttl, beats: map[string]time.Time{}}
}
func (h *HeartbeatHealthSource) Heartbeat(nodeID string, at time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.beats[nodeID] = at
}
func (h *HeartbeatHealthSource) NodeHealth(nodeID string) (ReadinessSample, error) {
	h.mu.Lock()
	at, ok := h.beats[nodeID]
	h.mu.Unlock()
	now := h.now()
	ready := ok && now.Sub(at) <= h.ttl
	return ReadinessSample{NodeID: nodeID, Source: "node-heartbeat", ObservedAt: at, TTL: h.ttl, Ready: ready}, nil
}

// SubscriptionHealthSource is the W4/platform subscription-provider contract.
// In this lab it records real reported subscriptions with TTL; no W4
// production source is fabricated. With no report it returns Ready=false.
type SubscriptionHealthSource struct {
	mu      sync.Mutex
	now     func() time.Time
	ttl     time.Duration
	reports map[string]ReadinessSample
}

func NewSubscriptionHealthSource(now func() time.Time, ttl time.Duration) *SubscriptionHealthSource {
	if now == nil {
		now = time.Now
	}
	if ttl <= 0 {
		ttl = DefaultReadinessTTL
	}
	return &SubscriptionHealthSource{now: now, ttl: ttl, reports: map[string]ReadinessSample{}}
}
func (s *SubscriptionHealthSource) Report(unitID, owner string, epoch, auth uint64, ready bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reports[unitID] = ReadinessSample{UnitID: unitID, OwnerNode: owner, OwnershipEpoch: epoch, AuthorityVersion: auth, Source: "w4-subscription-lab", ObservedAt: s.now(), TTL: s.ttl, Ready: ready}
}
func (s *SubscriptionHealthSource) UnitSubscriptionReady(unitID string) (ReadinessSample, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.reports[unitID]
	if !ok {
		return ReadinessSample{UnitID: unitID, Source: "w4-subscription-lab", ObservedAt: s.now(), Ready: false}, nil
	}
	return r, nil
}
