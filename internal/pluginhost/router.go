package pluginhost

import (
	"context"
	"fmt"
)

// Router selects the current owner's host for events/commands and the current
// global-service leader for global requests. It never falls back to a local
// host when ownership/leader is unavailable or stale.
type Router struct {
	ownership OwnershipSource
	leaders   LeaderStore
	hosts     map[string]*Host
}

func NewRouter(ownership OwnershipSource, leaders LeaderStore, hosts ...*Host) *Router {
	r := &Router{ownership: ownership, leaders: leaders, hosts: map[string]*Host{}}
	for _, h := range hosts {
		if h != nil {
			r.hosts[h.NodeID()] = h
		}
	}
	return r
}

func (r *Router) hostFor(owner Owner) (*Host, error) {
	if owner.NodeID == "" {
		return nil, ErrNoOwner
	}
	h, ok := r.hosts[owner.NodeID]
	if !ok {
		return nil, fmt.Errorf("%w: no host for owner %s", ErrNoOwner, owner.NodeID)
	}
	return h, nil
}

func (r *Router) DispatchEvent(ctx context.Context, ev Event) (DeliveryResult, error) {
	owner, err := resolveOwner(r.ownership, ev.Target)
	if err != nil {
		return DeliveryResult{}, err
	}
	h, err := r.hostFor(owner)
	if err != nil {
		return DeliveryResult{}, err
	}
	return h.HandleEvent(ctx, ev)
}

func (r *Router) DispatchCommand(ctx context.Context, cmd Command) (DeliveryResult, error) {
	owner, err := resolveOwner(r.ownership, cmd.Target)
	if err != nil {
		return DeliveryResult{}, err
	}
	h, err := r.hostFor(owner)
	if err != nil {
		return DeliveryResult{}, err
	}
	return h.HandleCommand(ctx, cmd)
}

func (r *Router) DispatchGlobal(ctx context.Context, service string, req GlobalRequest) (DeliveryResult, error) {
	if r.leaders == nil {
		return DeliveryResult{}, ErrLeaderUnavailable
	}
	if service == "" || req.Service != service {
		return DeliveryResult{}, ErrNotGlobalRole
	}
	lease, err := r.leaders.Current(ctx, service)
	if err != nil {
		return DeliveryResult{}, mapLeaderError(err)
	}
	h, ok := r.hosts[lease.Node]
	if !ok {
		return DeliveryResult{}, fmt.Errorf("%w: no host for leader %s", ErrLeaderUnavailable, lease.Node)
	}
	return h.HandleGlobal(ctx, req)
}
