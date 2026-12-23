package b1lab

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/bentry"
	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
	"github.com/WeaveryMC/loom/internal/w8lab"
)

// authorityRuntime hosts the real W8 lab authority process in-process. W8
// authority owns the real W1 UnitAuthority store, W2 RouteCache and W5
// PlayerSessions facade; B1 only reaches it through its loopback RPC adapters.
type authorityRuntime struct {
	server *w8lab.AuthorityServer
	rpc    *w8lab.RPCServer
	client *w8lab.LoopbackClient
	url    string
}

func startAuthority(cfg *Config) (*authorityRuntime, error) {
	paths := cfg.paths
	seed, err := readSeedFile(paths.SeedFile)
	if err != nil {
		return nil, fmt.Errorf("b1lab: authority seed: %w", err)
	}
	server, err := w8lab.OpenAuthority(w8lab.AuthorityOptions{
		Dir: paths.AuthorityDir, Seed: seed, WorldID: cfg.EntryWorld,
		LeaseTTL:     time.Duration(cfg.Authority.LeaseTTLMS) * time.Millisecond,
		SafetyMargin: time.Duration(cfg.Authority.SafetyMarginMS) * time.Millisecond,
	})
	if err != nil {
		return nil, fmt.Errorf("b1lab: open lab authority: %w", err)
	}
	rpc, err := w8lab.ServeRPCAt(server.Handle, cfg.Authority.Listen)
	if err != nil {
		_ = server.Close()
		return nil, fmt.Errorf("b1lab: serve lab authority RPC: %w", err)
	}
	return &authorityRuntime{server: server, rpc: rpc, client: w8lab.NewLoopbackClient(rpc.URL(), 5*time.Second), url: rpc.URL()}, nil
}

func (a *authorityRuntime) Close() error {
	if a == nil {
		return nil
	}
	var first error
	if a.rpc != nil {
		if err := a.rpc.Close(); err != nil {
			first = err
		}
	}
	if a.server != nil {
		if err := a.server.Close(); err != nil && first == nil {
			first = err
		}
	}
	return first
}

func (a *authorityRuntime) call(ctx context.Context, op string, params any, out any) error {
	if a == nil || a.client == nil {
		return errors.New("b1lab: authority RPC unavailable")
	}
	return a.client.Call(ctx, op, params, out)
}

func (a *authorityRuntime) listUnits(ctx context.Context) ([]unitauthority.Unit, error) {
	var units []unitauthority.Unit
	if err := a.call(ctx, "list_units", map[string]any{}, &units); err != nil {
		return nil, err
	}
	return units, nil
}

func fixturePlan(cfg *Config, unitID string, now time.Time) (unitauthority.UnitPlan, error) {
	u1, u2 := unitauthority.FixedPlans(now)
	var plan unitauthority.UnitPlan
	switch unitID {
	case "U1":
		plan = u1
	case "U2":
		plan = u2
	default:
		return unitauthority.UnitPlan{}, fmt.Errorf("b1lab: unsupported lab unit %q", unitID)
	}
	plan.World = cfg.EntryWorld
	plan.Players = nil
	plan.Entities = nil
	if plan.HBaseline.AcquiredAt.IsZero() {
		plan.HBaseline.AcquiredAt = now
	}
	return plan, nil
}

func regionPairs(regions []unitauthority.Region) [][]int {
	out := make([][]int, 0, len(regions))
	for _, r := range regions {
		out = append(out, []int{r.X, r.Z})
	}
	return out
}

type authorityLeaseView struct {
	UnitID      string `json:"unit_id"`
	Owner       string `json:"owner"`
	Epoch       uint64 `json:"epoch"`
	LeaseID     string `json:"lease_id"`
	ExpiresAtMs int64  `json:"expires_at_ms"`
}

func containsPlayer(unit unitauthority.Unit, player string) bool {
	for _, p := range unit.Players {
		if p == player {
			return true
		}
	}
	return false
}

// bootstrap creates missing lab units, acquires the configured offline players
// (W5 sessions are created by W1 AcquirePlayer), and ensures an active unit
// lease per current owner. It never mutates an existing owner/epoch.
func (a *authorityRuntime) bootstrap(ctx context.Context, cfg *Config) ([]unitauthority.Unit, error) {
	now := time.Now().UTC()
	units, err := a.listUnits(ctx)
	if err != nil {
		return nil, err
	}
	find := func(id string) (unitauthority.Unit, bool) {
		for _, u := range units {
			if u.UnitID == id {
				return u, true
			}
		}
		return unitauthority.Unit{}, false
	}
	for _, uc := range cfg.Authority.Units {
		unit, exists := find(uc.UnitID)
		if !exists {
			plan, err := fixturePlan(cfg, uc.UnitID, now)
			if err != nil {
				return nil, err
			}
			params := map[string]any{
				"unit_id": uc.UnitID, "world": cfg.EntryWorld, "owner": uc.OwnerNode,
				"core_regions": regionPairs(plan.CoreRegions), "halo_regions": regionPairs(plan.HaloRegions),
				"baseline": map[string]any{
					"source": plan.HBaseline.Source, "epoch": plan.HBaseline.Epoch, "sequence": plan.HBaseline.Sequence,
					"checksum": plan.HBaseline.Checksum, "snapshot_ref": plan.HBaseline.SnapshotRef,
					"max_staleness_ms": plan.HBaseline.MaxStaleness.Milliseconds(), "acquired_at_ms": now.UnixMilli(),
					"available": true,
				},
			}
			if err := a.call(ctx, "create_unit", params, &unit); err != nil {
				return nil, fmt.Errorf("b1lab: create lab unit %s: %w", uc.UnitID, err)
			}
		} else if unit.State == unitauthority.StatePlanned {
			if err := a.call(ctx, "bootstrap_unit", map[string]any{"unit_id": uc.UnitID, "owner": uc.OwnerNode}, &unit); err != nil {
				return nil, fmt.Errorf("b1lab: bootstrap lab unit %s: %w", uc.UnitID, err)
			}
		}
		units, err = a.listUnits(ctx)
		if err != nil {
			return nil, err
		}
	}

	// Acquire configured offline players into their units and ensure W5 session.
	for _, uc := range cfg.Authority.Units {
		for _, name := range uc.Players {
			player, err := offlinePlayerUUID(name)
			if err != nil {
				return nil, err
			}
			unit, _ := find(uc.UnitID)
			if containsPlayer(unit, player) {
				continue
			}
			for _, other := range units {
				if other.UnitID != uc.UnitID && containsPlayer(other, player) {
					return nil, fmt.Errorf("b1lab: player %s is already in unit %s; refusing ambiguous membership", name, other.UnitID)
				}
			}
			if err := a.call(ctx, "acquire_player", map[string]any{"unit_id": uc.UnitID, "node": unit.Owner, "player": player}, &unit); err != nil {
				return nil, fmt.Errorf("b1lab: acquire player %s in %s: %w", name, uc.UnitID, err)
			}
			units, err = a.listUnits(ctx)
			if err != nil {
				return nil, err
			}
		}
	}

	// Ensure each current unit owner holds an active lease. Existing owner/epoch
	// is never changed; if a different owner holds the lease, fail and require
	// the lab operator to perform a takeover/lease transition.
	for _, uc := range cfg.Authority.Units {
		unit, _ := find(uc.UnitID)
		leaseTTL := time.Duration(cfg.Authority.LeaseTTLMS) * time.Millisecond
		var lease authorityLeaseView
		err := a.call(ctx, "acquire_lease", map[string]any{"unit_id": uc.UnitID, "node": unit.Owner, "ttl_ms": cfg.Authority.LeaseTTLMS}, &lease)
		if err != nil {
			var current authorityLeaseView
			if getErr := a.call(ctx, "get_lease", map[string]any{"unit_id": uc.UnitID}, &current); getErr != nil {
				return nil, fmt.Errorf("b1lab: acquire lease %s: %w", uc.UnitID, err)
			}
			if current.Owner != unit.Owner || current.LeaseID == "" {
				return nil, fmt.Errorf("b1lab: unit %s lease held by %q; perform takeover/lease transition then restart launcher", uc.UnitID, current.Owner)
			}
			if err := a.call(ctx, "renew_lease", map[string]any{"lease_id": current.LeaseID, "node": unit.Owner, "ttl_ms": cfg.Authority.LeaseTTLMS}, &lease); err != nil {
				return nil, fmt.Errorf("b1lab: renew lease %s: %w", uc.UnitID, err)
			}
		}
		_ = leaseTTL
	}

	// Ensure a live W5 session exists for each configured player (fail closed if
	// W1 membership exists but the session projection cannot be read).
	for _, uc := range cfg.Authority.Units {
		unit, _ := find(uc.UnitID)
		for _, name := range uc.Players {
			player, _ := offlinePlayerUUID(name)
			var rec session.Record
			err := a.call(ctx, "session_query", map[string]any{"node": unit.Owner, "player": player}, &rec)
			if err != nil {
				if !strings.Contains(strings.ToLower(err.Error()), "not found") {
					return nil, fmt.Errorf("b1lab: query session %s: %w", name, err)
				}
				if err := a.call(ctx, "session_acquire", map[string]any{"node": unit.Owner, "player": player}, &rec); err != nil {
					return nil, fmt.Errorf("b1lab: acquire session %s: %w", name, err)
				}
			}
		}
	}
	return a.listUnits(ctx)
}

func offlinePlayerUUID(name string) (string, error) {
	return bentry.OfflineUUID(name)
}

// ---- W6 read adapters over the W8 authority RPC ----

type rpcUnits struct{ a *authorityRuntime }

func (u rpcUnits) ListUnits() ([]unitauthority.Unit, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	return u.a.listUnits(ctx)
}

type rpcRoutes struct{ a *authorityRuntime }

func (r rpcRoutes) Entry(unitID string) (unitroute.RouteEntry, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var entry unitroute.RouteEntry
	if err := r.a.call(ctx, "route_entry", map[string]any{"unit_id": unitID}, &entry); err != nil {
		return unitroute.RouteEntry{}, false
	}
	return entry, true
}

type rpcSessions struct{ a *authorityRuntime }

func (s rpcSessions) Query(ctx context.Context, nodeID, playerUUID string) (session.Record, error) {
	var rec session.Record
	err := s.a.call(ctx, "session_query", map[string]any{"node": nodeID, "player": playerUUID}, &rec)
	if err != nil {
		if strings.Contains(strings.ToLower(err.Error()), "not found") {
			return session.Record{}, session.ErrNotFound
		}
		return session.Record{}, err
	}
	return rec, nil
}

type observedUnit struct {
	Unit          unitauthority.Unit
	Route         unitroute.RouteEntry
	BackendServer string
}

// observeUnits returns the current owner/route/backend binding for every
// configured unit. The launcher uses these exact values to build its static
// BackendMap; ownership changes require a launcher rebuild/restart.
func (a *authorityRuntime) observeUnits(ctx context.Context, cfg *Config) ([]observedUnit, error) {
	units, err := a.listUnits(ctx)
	if err != nil {
		return nil, err
	}
	byID := map[string]unitauthority.Unit{}
	for _, u := range units {
		byID[u.UnitID] = u
	}
	out := make([]observedUnit, 0, len(cfg.Authority.Units))
	for _, uc := range cfg.Authority.Units {
		unit, ok := byID[uc.UnitID]
		if !ok {
			return nil, fmt.Errorf("b1lab: observed unit %s missing", uc.UnitID)
		}
		var route unitroute.RouteEntry
		ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := a.call(ctx, "route_entry", map[string]any{"unit_id": uc.UnitID}, &route)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("b1lab: unit %s route unavailable: %w", uc.UnitID, err)
		}
		if !route.Ready || string(route.State) != "active" {
			return nil, fmt.Errorf("b1lab: unit %s route not ready/active (state=%s ready=%t reason=%s)", uc.UnitID, route.State, route.Ready, route.Reason)
		}
		backend := uc.Backends[unit.Owner]
		if backend == "" {
			return nil, fmt.Errorf("b1lab: unit %s current owner %s has no configured bridge entry backend", uc.UnitID, unit.Owner)
		}
		out = append(out, observedUnit{Unit: unit, Route: route, BackendServer: backend})
	}
	return out, nil
}
