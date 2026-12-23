package w8lab

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/WeaveryMC/loom/internal/pluginhost"
	"github.com/WeaveryMC/loom/internal/unitauthority"
)

// testPlugin is a lab-only W7 test plugin (no real Bukkit/Paper/Folia JAR).
type testPlugin struct {
	name    string
	effects atomic.Int64
}

func (p *testPlugin) Manifest() pluginhost.Manifest {
	return pluginhost.Manifest{
		Schema: pluginhost.ManifestSchemaV1, Name: p.name, Version: "0.1.0",
		ArtifactSHA256:  "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		UpstreamSupport: "w8-lab-only", FoliaSupported: true, SchemaVersion: "lab-v1", ExternalStorage: "none",
		Capabilities:   []string{pluginhost.CapabilityRegionEvents, pluginhost.CapabilityEntityEvents, pluginhost.CapabilityPlayerEvents, pluginhost.CapabilityGlobalService},
		DeploymentMode: pluginhost.DeploymentAllNodes, GlobalServiceRole: "smoke-global", Events: []string{"smoke"}, GlobalActions: []string{"smoke"},
	}
}

func (p *testPlugin) HandleEvent(_ context.Context, _ pluginhost.OwnerContext, _ pluginhost.Event) (string, error) {
	p.effects.Add(1)
	return "effect", nil
}

type authorityOwnership struct{ node *NodeServer }

func (o *authorityOwnership) units(ctx context.Context) ([]unitauthority.Unit, error) {
	var units []unitauthority.Unit
	err := o.node.auth.Call(ctx, "list_units", map[string]any{}, &units)
	return units, err
}

func (o *authorityOwnership) ResolveRegion(world string, region unitauthority.Region) (pluginhost.Owner, error) {
	ctx := context.Background()
	units, err := o.units(ctx)
	if err != nil {
		return pluginhost.Owner{}, err
	}
	for _, u := range units {
		if u.World != world {
			continue
		}
		for _, r := range append(append([]unitauthority.Region{}, u.CoreRegions...), u.HaloRegions...) {
			if r == region {
				return pluginhost.Owner{NodeID: u.Owner, UnitID: u.UnitID, World: u.World, Region: region, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion}, nil
			}
		}
	}
	return pluginhost.Owner{}, pluginhost.ErrNoOwner
}

func (o *authorityOwnership) ResolvePlayer(playerID string) (pluginhost.Owner, error) {
	ctx := context.Background()
	units, err := o.units(ctx)
	if err != nil {
		return pluginhost.Owner{}, err
	}
	for _, u := range units {
		for _, p := range u.Players {
			if p == playerID {
				return pluginhost.Owner{NodeID: u.Owner, UnitID: u.UnitID, World: u.World, PlayerID: p, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion}, nil
			}
		}
	}
	return pluginhost.Owner{}, pluginhost.ErrNoOwner
}

func (o *authorityOwnership) ResolveEntity(entityID string) (pluginhost.Owner, error) {
	ctx := context.Background()
	units, err := o.units(ctx)
	if err != nil {
		return pluginhost.Owner{}, err
	}
	for _, u := range units {
		for _, e := range u.Entities {
			if e == entityID {
				return pluginhost.Owner{NodeID: u.Owner, UnitID: u.UnitID, World: u.World, EntityID: e, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion}, nil
			}
		}
	}
	return pluginhost.Owner{}, pluginhost.ErrNoOwner
}

func (n *NodeServer) ensurePluginHost() (*pluginhost.Host, *testPlugin, *pluginhost.MemoryLeaderStore, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.pluginHost != nil {
		return n.pluginHost, n.plugin, n.leaders, nil
	}
	ledger := pluginhost.NewMemoryDeliveryLedger()
	leaders := pluginhost.NewMemoryLeaderStore(func() time.Time { return time.Now() })
	host, err := pluginhost.NewHost(pluginhost.HostConfig{NodeID: n.opts.NodeID, ConfigHash: "w8-lab-config-v1"}, &authorityOwnership{node: n}, ledger, leaders)
	if err != nil {
		return nil, nil, nil, err
	}
	n.pluginHost = host
	n.plugin = &testPlugin{name: "testplugin"}
	n.leaders = leaders
	return host, n.plugin, leaders, nil
}

func (n *NodeServer) pluginHandle(ctx context.Context, req RPCRequest) (any, error) {
	switch req.Op {
	case "plugin_start":
		host, plugin, _, err := n.ensurePluginHost()
		if err != nil {
			return nil, err
		}
		if err := host.Register(plugin); err != nil && err != pluginhost.ErrPluginExists {
			return nil, err
		}
		return map[string]any{"plugin": plugin.name, "node": n.opts.NodeID, "effects": plugin.effects.Load()}, nil
	case "plugin_deliver":
		var q struct {
			Plugin     string `json:"plugin"`
			DeliveryID string `json:"delivery_id"`
			Unit       string `json:"unit"`
			Node       string `json:"node"`
			Owner      string `json:"owner"`
			Epoch      uint64 `json:"epoch"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		host, plugin, _, err := n.ensurePluginHost()
		if err != nil {
			return nil, err
		}
		if q.Plugin == "" {
			q.Plugin = plugin.name
		}
		if q.Plugin == plugin.name && plugin.effects.Load() == 0 {
			_ = host.Register(plugin)
		}
		var u unitauthority.Unit
		if err := n.auth.Call(ctx, "get_unit", map[string]any{"unit_id": q.Unit}, &u); err != nil {
			return nil, err
		}
		if q.Epoch != 0 && q.Epoch != u.OwnershipEpoch {
			return nil, fmt.Errorf("plugin delivery rejected: stale ownership epoch %d (current %d)", q.Epoch, u.OwnershipEpoch)
		}
		target := pluginhost.Target{Kind: pluginhost.TargetRegion, World: u.World, Region: u.CoreRegions[0]}
		ev := pluginhost.Event{Plugin: q.Plugin, DeliveryID: q.DeliveryID, Name: "smoke", Target: target}
		res, err := host.HandleEvent(ctx, ev)
		if err != nil {
			return nil, err
		}
		n.mu.Lock()
		n.pluginResults[q.DeliveryID] = map[string]any{"delivery_id": q.DeliveryID, "duplicate": res.Duplicate, "invocations": plugin.effects.Load()}
		n.mu.Unlock()
		return map[string]any{"plugin": q.Plugin, "delivery_id": q.DeliveryID, "duplicate": res.Duplicate, "effects": plugin.effects.Load(), "owner": res.Owner.NodeID, "unit_id": res.Owner.UnitID, "epoch": res.Owner.OwnershipEpoch}, nil
	case "plugin_leader":
		var q struct{ Plugin string }
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		host, _, _, err := n.ensurePluginHost()
		if err != nil {
			return nil, err
		}
		lease, err := host.AcquireGlobalLeadership(ctx, "smoke-global", 30*time.Second)
		if err != nil {
			return nil, err
		}
		return map[string]any{"plugin": q.Plugin, "node": lease.Node, "term": lease.Term, "expires_at_ms": lease.ExpiresAt.UnixMilli()}, nil
	case "plugin_state":
		host, plugin, leaders, err := n.ensurePluginHost()
		if err != nil {
			return nil, err
		}
		_ = host
		var leader map[string]any
		if leaders != nil {
			if lease, err := leaders.Current(ctx, "smoke-global"); err == nil {
				leader = map[string]any{"node": lease.Node, "term": lease.Term, "expires_at_ms": lease.ExpiresAt.UnixMilli()}
			}
		}
		n.mu.Lock()
		deliveries := make([]any, 0, len(n.pluginResults))
		for _, v := range n.pluginResults {
			deliveries = append(deliveries, v)
		}
		n.mu.Unlock()
		return map[string]any{"plugin": plugin.name, "leader": leader, "deliveries": deliveries, "effects": plugin.effects.Load()}, nil
	case "plugin_cluster_config":
		return map[string]any{"node_id": n.opts.NodeID, "config_hash": "w8-lab-config-v1", "plugins": []string{"testplugin"}}, nil
	default:
		return nil, fmt.Errorf("unsupported plugin op %q", req.Op)
	}
}
