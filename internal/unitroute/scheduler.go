package unitroute

import (
	"reflect"
	"sort"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// NodeSpec is a lab node capacity input. Capacity 0 means unlimited (the lab
// still requires the node to be healthy and explicitly registered/selected).
type NodeSpec struct {
	ID       string
	Capacity int
}

// PlacementRequest asks the scheduler to propose/create a PLANNED unit. The
// RequestID is the W1 CreateUnit opID/idempotency key. The plan Owner is an
// optional target; if empty the scheduler selects a healthy node with capacity.
type PlacementRequest struct {
	RequestID string
	Plan      unitauthority.UnitPlan
}

// PlacementProposal is a scheduler proposal. Action is always "planned"; the
// scheduler never bootstraps, transfers, activates or forces ownership.
type PlacementProposal struct {
	RequestID           string
	UnitID              string
	World               string
	Target              string
	PlacementGeneration uint64
	CoreRegions         []unitauthority.Region
	HaloRegions         []unitauthority.Region
	Unit                unitauthority.Unit
	Action              string
}

func (p PlacementProposal) clone() PlacementProposal {
	p.CoreRegions = cloneRegions(p.CoreRegions)
	p.HaloRegions = cloneRegions(p.HaloRegions)
	return p
}

type MigrationRequest struct {
	RequestID string
	UnitID    string
	Target    string
}

// MigrationProposal only advises a target. It does not write authority state or
// change owner/epoch/high-water; authority transfer APIs remain the only way
// to reach DRAINING/ACTIVE.
type MigrationProposal struct {
	RequestID           string
	UnitID              string
	FromNode            string
	Target              string
	OwnershipEpoch      uint64
	PlacementGeneration uint64
	Action              string
}

// Scheduler proposes placement to the W1 authority using CreateUnit (PLANNED).
// W1 has no separate ProposePlacement RPC; CreateUnit is the idempotent planned
// creation path and does not change existing ownership/epoch/high-water.
type Scheduler struct {
	mu           sync.Mutex
	auth         Authority
	health       *NodeHealthRegistry
	nodes        map[string]int
	now          func() time.Time
	placements   map[string]PlacementProposal
	placementReq map[string]unitauthority.UnitPlan
	migrations   map[string]MigrationProposal
	migrationReq map[string]MigrationRequest
	events       []RouteEvent
	eventSeq     uint64
}

func NewScheduler(auth Authority, health *NodeHealthRegistry, nodes []NodeSpec, now func() time.Time) *Scheduler {
	if now == nil {
		now = time.Now
	}
	s := &Scheduler{auth: auth, health: health, nodes: map[string]int{}, now: now,
		placements: map[string]PlacementProposal{}, placementReq: map[string]unitauthority.UnitPlan{},
		migrations: map[string]MigrationProposal{}, migrationReq: map[string]MigrationRequest{}}
	for _, n := range nodes {
		if n.ID != "" {
			s.nodes[n.ID] = n.Capacity
		}
	}
	return s
}

func (s *Scheduler) ProposePlacement(req PlacementRequest) (PlacementProposal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.RequestID == "" || req.Plan.UnitID == "" {
		return PlacementProposal{}, ErrPlanInvalid
	}
	if prior, ok := s.placements[req.RequestID]; ok {
		if reflect.DeepEqual(s.placementReq[req.RequestID], req.Plan) {
			return prior.clone(), nil
		}
		return PlacementProposal{}, ErrIdempotencyConflict
	}
	if err := validatePlacementPlan(req.Plan); err != nil {
		s.recordLocked("rejected", req.Plan.UnitID, req.Plan.Owner, string(RoutePlanned), err.Error())
		return PlacementProposal{}, err
	}
	units, err := s.auth.ListUnits()
	if err != nil {
		return PlacementProposal{}, err
	}
	target, err := s.chooseTargetLocked(req.Plan.Owner, units)
	if err != nil {
		s.recordLocked("rejected", req.Plan.UnitID, req.Plan.Owner, string(RoutePlanned), err.Error())
		return PlacementProposal{}, err
	}
	if err := s.checkCapacityLocked(target, units); err != nil {
		s.recordLocked("rejected", req.Plan.UnitID, target, string(RoutePlanned), err.Error())
		return PlacementProposal{}, err
	}
	plan := req.Plan
	plan.Owner = target
	for _, u := range units {
		if u.UnitID == plan.UnitID {
			s.recordLocked("rejected", plan.UnitID, target, string(RoutePlanned), "unit exists")
			return PlacementProposal{}, unitauthority.ErrAlreadyExists
		}
		if placementsOverlap(plan, u) {
			s.recordLocked("rejected", plan.UnitID, target, string(RoutePlanned), "T/H overlap")
			return PlacementProposal{}, unitauthority.ErrOverlap
		}
	}
	unit, err := s.auth.CreateUnit("scheduler", req.RequestID, plan)
	if err != nil {
		s.recordLocked("rejected", plan.UnitID, target, string(RoutePlanned), err.Error())
		return PlacementProposal{}, err
	}
	p := PlacementProposal{RequestID: req.RequestID, UnitID: unit.UnitID, World: unit.World, Target: target,
		PlacementGeneration: unit.PlacementGeneration, CoreRegions: cloneRegions(unit.CoreRegions), HaloRegions: cloneRegions(unit.HaloRegions),
		Unit: unit, Action: "planned"}
	s.placements[req.RequestID] = p
	s.placementReq[req.RequestID] = req.Plan
	s.recordLocked("proposed", unit.UnitID, target, string(RoutePlanned), ReasonPlanned)
	return p.clone(), nil
}

func (s *Scheduler) ProposeMigration(req MigrationRequest) (MigrationProposal, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.RequestID == "" || req.UnitID == "" || req.Target == "" {
		return MigrationProposal{}, ErrPlanInvalid
	}
	if prior, ok := s.migrations[req.RequestID]; ok {
		if s.migrationReq[req.RequestID] == req {
			return prior, nil
		}
		return MigrationProposal{}, ErrIdempotencyConflict
	}
	if !s.health.Healthy(req.Target) {
		s.recordLocked("rejected", req.UnitID, req.Target, string(RouteDraining), ReasonNodeUnhealthy)
		return MigrationProposal{}, ErrNodeUnhealthy
	}
	units, err := s.auth.ListUnits()
	if err != nil {
		return MigrationProposal{}, err
	}
	var found unitauthority.Unit
	for _, u := range units {
		if u.UnitID == req.UnitID {
			found = u
			break
		}
	}
	if found.UnitID == "" {
		return MigrationProposal{}, unitauthority.ErrNotFound
	}
	if found.Owner == req.Target {
		return MigrationProposal{}, ErrPlanInvalid
	}
	if err := s.checkCapacityLocked(req.Target, units); err != nil {
		s.recordLocked("rejected", req.UnitID, req.Target, string(RouteDraining), err.Error())
		return MigrationProposal{}, err
	}
	p := MigrationProposal{RequestID: req.RequestID, UnitID: req.UnitID, FromNode: found.Owner, Target: req.Target,
		OwnershipEpoch: found.OwnershipEpoch, PlacementGeneration: found.PlacementGeneration, Action: "propose_migration"}
	s.migrations[req.RequestID] = p
	s.migrationReq[req.RequestID] = req
	s.recordLocked("migration_proposed", req.UnitID, req.Target, string(RouteDraining), ReasonDraining)
	return p, nil
}

func validatePlacementPlan(p unitauthority.UnitPlan) error {
	if p.UnitID == "" || p.World == "" || len(p.CoreRegions) == 0 || p.PlacementGeneration == 0 {
		return ErrPlanInvalid
	}
	if !p.HBaseline.Available || p.HBaseline.Source == "" || p.HBaseline.Checksum == "" {
		return ErrPlanInvalid
	}
	return nil
}

func (s *Scheduler) chooseTargetLocked(requested string, units []unitauthority.Unit) (string, error) {
	if requested != "" {
		if !s.health.Healthy(requested) {
			return "", ErrNodeUnhealthy
		}
		return requested, nil
	}
	ids := make([]string, 0, len(s.nodes))
	for id := range s.nodes {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if !s.health.Healthy(id) {
			continue
		}
		if s.capacityAvailableLocked(id, units) {
			return id, nil
		}
	}
	return "", ErrNoTarget
}

func (s *Scheduler) checkCapacityLocked(node string, units []unitauthority.Unit) error {
	if !s.health.Healthy(node) {
		return ErrNodeUnhealthy
	}
	if !s.capacityAvailableLocked(node, units) {
		return ErrNoCapacity
	}
	return nil
}

func (s *Scheduler) capacityAvailableLocked(node string, units []unitauthority.Unit) bool {
	cap, configured := s.nodes[node]
	if !configured || cap <= 0 {
		return true
	}
	used := 0
	for _, u := range units {
		if u.Owner == node {
			used++
		}
	}
	return used < cap
}

func placementsOverlap(p unitauthority.UnitPlan, u unitauthority.Unit) bool {
	wanted := map[unitauthority.Region]bool{}
	for _, r := range p.CoreRegions {
		wanted[r] = true
	}
	for _, r := range p.HaloRegions {
		wanted[r] = true
	}
	for _, r := range u.CoreRegions {
		if wanted[r] {
			return true
		}
	}
	for _, r := range u.HaloRegions {
		if wanted[r] {
			return true
		}
	}
	return false
}

func (s *Scheduler) recordLocked(action, unitID, node, state, reason string) {
	s.eventSeq++
	s.events = append(s.events, RouteEvent{Sequence: s.eventSeq, At: s.now(), Kind: "scheduler", Action: action, UnitID: unitID, Node: node, State: state, Reason: reason})
	if len(s.events) > 512 {
		s.events = append([]RouteEvent(nil), s.events[len(s.events)-512:]...)
	}
}

func (s *Scheduler) Events() []RouteEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]RouteEvent(nil), s.events...)
}
