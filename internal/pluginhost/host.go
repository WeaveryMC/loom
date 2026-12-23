package pluginhost

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const hostEventLimit = 1024

// Host is one node's W7 plugin host. It never writes ownership/leases/fences;
// it only resolves read-only ownership projections and routes declared work.
type Host struct {
	mu          sync.Mutex
	cfg         HostConfig
	ownership   OwnershipSource
	ledger      DeliveryLedger
	leaders     LeaderStore
	plugins     map[string]Plugin
	manifests   map[string]Manifest
	leaderTerms map[string]uint64
	events      []HostEvent
}

func NewHost(cfg HostConfig, ownership OwnershipSource, ledger DeliveryLedger, leaders LeaderStore) (*Host, error) {
	if !validIdentifier(cfg.NodeID) {
		return nil, fmt.Errorf("%w: invalid node id", ErrManifestInvalid)
	}
	if cfg.ConfigHash == "" {
		return nil, fmt.Errorf("%w: config hash required", ErrManifestInvalid)
	}
	if ownership == nil || ledger == nil {
		return nil, fmt.Errorf("%w: ownership and delivery ledger required", ErrManifestInvalid)
	}
	return &Host{
		cfg: cfg, ownership: ownership, ledger: ledger, leaders: leaders,
		plugins: map[string]Plugin{}, manifests: map[string]Manifest{}, leaderTerms: map[string]uint64{},
	}, nil
}

func (h *Host) NodeID() string     { return h.cfg.NodeID }
func (h *Host) ConfigHash() string { return h.cfg.ConfigHash }

func (h *Host) Register(plugin Plugin) error {
	if plugin == nil {
		return fmt.Errorf("%w: nil plugin", ErrManifestInvalid)
	}
	m := plugin.Manifest()
	if err := ValidateManifest(m); err != nil {
		return err
	}
	h.mu.Lock()
	if _, ok := h.plugins[m.Name]; ok {
		h.mu.Unlock()
		return ErrPluginExists
	}
	h.plugins[m.Name] = plugin
	h.manifests[m.Name] = m
	h.mu.Unlock()
	h.recordEvent("plugin", "registered", m.Name, "", Owner{}, "")
	return nil
}

func (h *Host) pluginFor(name string) (Plugin, Manifest, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p, ok := h.plugins[name]
	if !ok {
		return nil, Manifest{}, false
	}
	return p, h.manifests[name], true
}

func (h *Host) checkLocalOwner(owner Owner) error {
	if owner.NodeID == "" {
		return ErrNoOwner
	}
	if owner.NodeID != h.cfg.NodeID {
		return ErrNotOwner
	}
	return nil
}

func (h *Host) checkDeployment(m Manifest, owner Owner) error {
	switch m.DeploymentMode {
	case DeploymentGlobalServiceOnly:
		return ErrUnsupportedDeployment
	case DeploymentSingleOwner:
		if m.AllowedOwner == "" || m.AllowedOwner != owner.NodeID {
			return ErrNotOwner
		}
	}
	return nil
}

func eventCapability(kind TargetKind) (string, bool) {
	switch kind {
	case TargetRegion:
		return CapabilityRegionEvents, true
	case TargetEntity:
		return CapabilityEntityEvents, true
	case TargetPlayer:
		return CapabilityPlayerEvents, true
	default:
		return "", false
	}
}

func (h *Host) HandleEvent(ctx context.Context, ev Event) (DeliveryResult, error) {
	if ev.Plugin == "" || ev.DeliveryID == "" || ev.Name == "" {
		return DeliveryResult{}, fmt.Errorf("%w: event", ErrInvalidDelivery)
	}
	owner, err := resolveOwner(h.ownership, ev.Target)
	if err != nil {
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkLocalOwner(owner); err != nil {
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := checkOwnerExpectation(owner, ev.Expected); err != nil {
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	p, m, ok := h.pluginFor(ev.Plugin)
	if !ok {
		err := ErrPluginNotFound
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkDeployment(m, owner); err != nil {
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	capName, ok := eventCapability(ev.Target.Kind)
	if !ok {
		err := ErrInvalidTarget
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if !manifestHas(m, capName) {
		err := fmt.Errorf("%w: %s", ErrCapabilityMissing, capName)
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if !contains(m.Events, ev.Name) {
		err := fmt.Errorf("%w: %s", ErrUnsupportedEvent, ev.Name)
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	hdl, ok := p.(EventHandler)
	if !ok {
		err := ErrUnsupportedHandler
		h.reject("event", ev.Plugin, ev.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	return h.runDelivery(ctx, "event", m, ev.Plugin, ev.DeliveryID, owner, func(oc OwnerContext) (string, error) {
		return hdl.HandleEvent(ctx, oc, ev)
	})
}

func (h *Host) HandleCommand(ctx context.Context, cmd Command) (DeliveryResult, error) {
	if cmd.Plugin == "" || cmd.DeliveryID == "" || cmd.Name == "" {
		return DeliveryResult{}, fmt.Errorf("%w: command", ErrInvalidDelivery)
	}
	owner, err := resolveOwner(h.ownership, cmd.Target)
	if err != nil {
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkLocalOwner(owner); err != nil {
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := checkOwnerExpectation(owner, cmd.Expected); err != nil {
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	p, m, ok := h.pluginFor(cmd.Plugin)
	if !ok {
		err := ErrPluginNotFound
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkDeployment(m, owner); err != nil {
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if !manifestHas(m, CapabilityCommands) {
		err := fmt.Errorf("%w: %s", ErrCapabilityMissing, CapabilityCommands)
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if !contains(m.Commands, cmd.Name) {
		err := fmt.Errorf("%w: %s", ErrUnsupportedCommand, cmd.Name)
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	hdl, ok := p.(CommandHandler)
	if !ok {
		err := ErrUnsupportedHandler
		h.reject("command", cmd.Plugin, cmd.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	return h.runDelivery(ctx, "command", m, cmd.Plugin, cmd.DeliveryID, owner, func(oc OwnerContext) (string, error) {
		return hdl.HandleCommand(ctx, oc, cmd)
	})
}

func (h *Host) ScheduleRegionTask(ctx context.Context, task SchedulerTask) (DeliveryResult, error) {
	if task.Plugin == "" || task.DeliveryID == "" || task.Name == "" {
		return DeliveryResult{}, fmt.Errorf("%w: region task", ErrInvalidTask)
	}
	if task.Target.Kind != TargetRegion {
		return DeliveryResult{}, fmt.Errorf("%w: region scheduler requires region target", ErrInvalidTarget)
	}
	owner, err := resolveOwner(h.ownership, task.Target)
	if err != nil {
		h.reject("region_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkLocalOwner(owner); err != nil {
		h.reject("region_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := checkOwnerExpectation(owner, task.Expected); err != nil {
		h.reject("region_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	p, m, ok := h.pluginFor(task.Plugin)
	if !ok {
		err := ErrPluginNotFound
		h.reject("region_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkDeployment(m, owner); err != nil {
		h.reject("region_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if !manifestHas(m, CapabilityRegionScheduler) {
		err := fmt.Errorf("%w: %s", ErrCapabilityMissing, CapabilityRegionScheduler)
		h.reject("region_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	hdl, ok := p.(RegionTaskHandler)
	if !ok {
		err := ErrUnsupportedHandler
		h.reject("region_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	return h.runDelivery(ctx, "region_task", m, task.Plugin, task.DeliveryID, owner, func(oc OwnerContext) (string, error) {
		return hdl.HandleRegionTask(ctx, oc, task)
	})
}

func (h *Host) ScheduleEntityTask(ctx context.Context, task SchedulerTask) (DeliveryResult, error) {
	if task.Plugin == "" || task.DeliveryID == "" || task.Name == "" {
		return DeliveryResult{}, fmt.Errorf("%w: entity task", ErrInvalidTask)
	}
	if task.Target.Kind != TargetEntity {
		return DeliveryResult{}, fmt.Errorf("%w: entity scheduler requires entity target", ErrInvalidTarget)
	}
	owner, err := resolveOwner(h.ownership, task.Target)
	if err != nil {
		h.reject("entity_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkLocalOwner(owner); err != nil {
		h.reject("entity_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := checkOwnerExpectation(owner, task.Expected); err != nil {
		h.reject("entity_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	p, m, ok := h.pluginFor(task.Plugin)
	if !ok {
		err := ErrPluginNotFound
		h.reject("entity_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if err := h.checkDeployment(m, owner); err != nil {
		h.reject("entity_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	if !manifestHas(m, CapabilityEntityScheduler) {
		err := fmt.Errorf("%w: %s", ErrCapabilityMissing, CapabilityEntityScheduler)
		h.reject("entity_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	hdl, ok := p.(EntityTaskHandler)
	if !ok {
		err := ErrUnsupportedHandler
		h.reject("entity_task", task.Plugin, task.DeliveryID, owner, err)
		return DeliveryResult{}, err
	}
	return h.runDelivery(ctx, "entity_task", m, task.Plugin, task.DeliveryID, owner, func(oc OwnerContext) (string, error) {
		return hdl.HandleEntityTask(ctx, oc, task)
	})
}

func (h *Host) hasGlobalRole(service string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, m := range h.manifests {
		if m.GlobalServiceRole == service && manifestHas(m, CapabilityGlobalService) {
			return true
		}
	}
	return false
}

func mapLeaderError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrNotLeader), errors.Is(err, ErrFenced):
		return err
	default:
		return fmt.Errorf("%w: %v", ErrLeaderUnavailable, err)
	}
}

func (h *Host) AcquireGlobalLeadership(ctx context.Context, service string, ttl time.Duration) (LeaderLease, error) {
	if service == "" || !h.hasGlobalRole(service) {
		return LeaderLease{}, ErrNotGlobalRole
	}
	if h.leaders == nil {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	lease, err := h.leaders.Acquire(ctx, service, h.cfg.NodeID, ttl)
	if err != nil {
		h.recordEvent("leader", "acquire_rejected", "", "", Owner{NodeID: h.cfg.NodeID}, err.Error())
		return LeaderLease{}, mapLeaderError(err)
	}
	h.mu.Lock()
	h.leaderTerms[service] = lease.Term
	h.mu.Unlock()
	h.recordEvent("leader", "acquired", "", "", Owner{NodeID: h.cfg.NodeID}, fmt.Sprintf("service=%s term=%d", service, lease.Term))
	return lease, nil
}

func (h *Host) RenewGlobalLeadership(ctx context.Context, service string, ttl time.Duration) (LeaderLease, error) {
	if service == "" || !h.hasGlobalRole(service) {
		return LeaderLease{}, ErrNotGlobalRole
	}
	if h.leaders == nil {
		return LeaderLease{}, ErrLeaderUnavailable
	}
	h.mu.Lock()
	term := h.leaderTerms[service]
	h.mu.Unlock()
	if term == 0 {
		return LeaderLease{}, ErrNotLeader
	}
	lease, err := h.leaders.Renew(ctx, service, h.cfg.NodeID, term, ttl)
	if err != nil {
		return LeaderLease{}, mapLeaderError(err)
	}
	return lease, nil
}

func (h *Host) HandleGlobal(ctx context.Context, req GlobalRequest) (DeliveryResult, error) {
	if req.Plugin == "" || req.DeliveryID == "" || req.Service == "" || req.Action == "" {
		return DeliveryResult{}, fmt.Errorf("%w: global request", ErrInvalidDelivery)
	}
	p, m, ok := h.pluginFor(req.Plugin)
	if !ok {
		h.reject("global", req.Plugin, req.DeliveryID, Owner{NodeID: h.cfg.NodeID}, ErrPluginNotFound)
		return DeliveryResult{}, ErrPluginNotFound
	}
	if m.GlobalServiceRole == "" || m.GlobalServiceRole != req.Service || !manifestHas(m, CapabilityGlobalService) {
		err := ErrNotGlobalRole
		h.reject("global", req.Plugin, req.DeliveryID, Owner{NodeID: h.cfg.NodeID}, err)
		return DeliveryResult{}, err
	}
	if !contains(m.GlobalActions, req.Action) {
		err := fmt.Errorf("%w: %s", ErrUnsupportedGlobalAction, req.Action)
		h.reject("global", req.Plugin, req.DeliveryID, Owner{NodeID: h.cfg.NodeID}, err)
		return DeliveryResult{}, err
	}
	hdl, ok := p.(GlobalHandler)
	if !ok {
		err := ErrUnsupportedHandler
		h.reject("global", req.Plugin, req.DeliveryID, Owner{NodeID: h.cfg.NodeID}, err)
		return DeliveryResult{}, err
	}
	if h.leaders == nil {
		return DeliveryResult{}, ErrLeaderUnavailable
	}
	lease, err := h.leaders.Current(ctx, req.Service)
	if err != nil {
		err = mapLeaderError(err)
		h.reject("global", req.Plugin, req.DeliveryID, Owner{NodeID: h.cfg.NodeID}, err)
		return DeliveryResult{}, err
	}
	h.mu.Lock()
	term := h.leaderTerms[req.Service]
	h.mu.Unlock()
	if term == 0 {
		return DeliveryResult{}, ErrNotLeader
	}
	if lease.Term != term {
		return DeliveryResult{}, ErrFenced
	}
	if lease.Node != h.cfg.NodeID {
		return DeliveryResult{}, ErrNotLeader
	}
	if req.ExpectedTerm != 0 && req.ExpectedTerm != lease.Term {
		return DeliveryResult{}, ErrFenced
	}
	owner := Owner{NodeID: h.cfg.NodeID}
	return h.runDelivery(ctx, "global", m, req.Plugin, req.DeliveryID, owner, func(oc OwnerContext) (string, error) {
		gc := GlobalContext{Plugin: req.Plugin, DeliveryID: req.DeliveryID, Service: req.Service, NodeID: h.cfg.NodeID, Term: lease.Term, ReadOnly: true}
		return hdl.HandleGlobal(ctx, gc, req)
	})
}

func invokeSafe(oc OwnerContext, fn func(OwnerContext) (string, error)) (result string, err error) {
	defer func() {
		if r := recover(); r != nil {
			result = ""
			err = fmt.Errorf("%w: %v", ErrHandlerPanic, r)
		}
	}()
	return fn(oc)
}

func (h *Host) runDelivery(ctx context.Context, kind string, m Manifest, plugin, deliveryID string, owner Owner, invoke func(OwnerContext) (string, error)) (DeliveryResult, error) {
	if err := ctx.Err(); err != nil {
		return DeliveryResult{}, err
	}
	rec := DeliveryRecord{
		Key: deliveryKey(plugin, m.Version, deliveryID), Plugin: plugin, ManifestVersion: m.Version, DeliveryID: deliveryID, Kind: kind,
		NodeID: owner.NodeID, UnitID: owner.UnitID, OwnershipEpoch: owner.OwnershipEpoch, AuthorityVersion: owner.AuthorityVersion, Status: DeliveryRunning,
	}
	existing, started, err := h.ledger.Begin(ctx, rec)
	if err != nil {
		wrapped := fmt.Errorf("%w: %v", ErrLedgerUnavailable, err)
		h.reject(kind, plugin, deliveryID, owner, wrapped)
		return DeliveryResult{}, wrapped
	}
	if !started {
		if existing.Status == DeliveryDone {
			h.recordEvent(kind, "duplicate", plugin, deliveryID, owner, "already_done")
			return DeliveryResult{Plugin: plugin, DeliveryID: deliveryID, Owner: owner, Duplicate: true, Result: existing.Result}, nil
		}
		if existing.NodeID != owner.NodeID || existing.UnitID != owner.UnitID || existing.OwnershipEpoch != owner.OwnershipEpoch {
			err := fmt.Errorf("%w: existing node=%s unit=%s epoch=%d", ErrDeliveryConflict, existing.NodeID, existing.UnitID, existing.OwnershipEpoch)
			h.reject(kind, plugin, deliveryID, owner, err)
			return DeliveryResult{}, err
		}
		if existing.Status == DeliveryRunning {
			err := ErrDeliveryInProgress
			h.reject(kind, plugin, deliveryID, owner, err)
			return DeliveryResult{}, err
		}
		err := ErrDeliveryFailed
		h.reject(kind, plugin, deliveryID, owner, err)
		return DeliveryResult{}, err
	}
	oc := OwnerContext{Owner: owner, Plugin: plugin, DeliveryID: deliveryID, ReadOnly: true}
	result, handlerErr := invokeSafe(oc, invoke)
	if handlerErr != nil {
		if failErr := h.ledger.Fail(ctx, rec.Key, handlerErr.Error()); failErr != nil {
			handlerErr = fmt.Errorf("%w: handler error=%v ledger fail=%v", ErrLedgerUnavailable, handlerErr, failErr)
		}
		h.recordEvent(kind, "failed", plugin, deliveryID, owner, handlerErr.Error())
		return DeliveryResult{Plugin: plugin, DeliveryID: deliveryID, Owner: owner}, handlerErr
	}
	if err := h.ledger.Complete(ctx, rec.Key, result); err != nil {
		wrapped := fmt.Errorf("%w: %v", ErrLedgerUnavailable, err)
		h.recordEvent(kind, "failed", plugin, deliveryID, owner, wrapped.Error())
		return DeliveryResult{Plugin: plugin, DeliveryID: deliveryID, Owner: owner}, wrapped
	}
	h.recordEvent(kind, "delivered", plugin, deliveryID, owner, "")
	return DeliveryResult{Plugin: plugin, DeliveryID: deliveryID, Owner: owner, Result: result}, nil
}

func (h *Host) reject(kind, plugin, deliveryID string, owner Owner, err error) {
	h.recordEvent(kind, "rejected", plugin, deliveryID, owner, err.Error())
}

func (h *Host) recordEvent(kind, action, plugin, deliveryID string, owner Owner, reason string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, HostEvent{At: time.Now(), Kind: kind, Action: action, Plugin: plugin, DeliveryID: deliveryID, NodeID: owner.NodeID, UnitID: owner.UnitID, Epoch: owner.OwnershipEpoch, Reason: reason})
	if len(h.events) > hostEventLimit {
		h.events = append([]HostEvent(nil), h.events[len(h.events)-hostEventLimit:]...)
	}
}

func (h *Host) Events() []HostEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]HostEvent(nil), h.events...)
}
