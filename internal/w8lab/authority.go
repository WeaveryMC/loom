package w8lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitroute"
)

// AuthorityOptions configures the lab authority process.
type AuthorityOptions struct {
	Dir          string
	Seed         []byte
	WorldID      string
	LeaseTTL     time.Duration
	SafetyMargin time.Duration
}

// AuthorityServer hosts the real W1/W5 authority store in its own OS process.
// It is lab-only and exposes no production configuration.
type AuthorityServer struct {
	store     *unitauthority.Store
	opts      AuthorityOptions
	routes    *unitroute.RouteCache
	leases    *unitroute.LeaseCache
	readiness *unitroute.ReadinessRegistry
	health    *unitroute.NodeHealthRegistry

	leaseMu        sync.Mutex
	leasesHydrated bool
}

func OpenAuthority(opts AuthorityOptions) (*AuthorityServer, error) {
	if opts.Dir == "" {
		return nil, errors.New("authority dir required")
	}
	if opts.LeaseTTL <= 0 {
		opts.LeaseTTL = 30 * time.Second
	}
	store, err := unitauthority.Open(opts.Dir, opts.Seed, unitauthority.Options{LeaseTTL: opts.LeaseTTL, SafetyMargin: opts.SafetyMargin, WorldID: opts.WorldID})
	if err != nil {
		return nil, err
	}
	if err := store.Recover(); err != nil {
		_ = store.Close()
		return nil, err
	}
	s := &AuthorityServer{store: store, opts: opts}
	raw, err := os.ReadFile(filepath.Join(opts.Dir, "authority-root-public.json"))
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	var pin struct {
		RootKeyID    string `json:"root_key_id"`
		PublicKeyHex string `json:"public_key_hex"`
	}
	if err := json.Unmarshal(raw, &pin); err != nil {
		_ = store.Close()
		return nil, err
	}
	now := time.Now
	s.readiness = unitroute.NewReadinessRegistry(now, 5*time.Second)
	s.health = unitroute.NewNodeHealthRegistry(now, 5*time.Second)
	// The W2 lease cache is a projection of the live W1 lease. Its cache
	// window must cover the real W1 lease expiry (not a 5s window): set the
	// cache cap far beyond the lab lease TTL so Put's min(now+TTL,
	// lease.ExpiresAt) is effectively the authority lease expiry. The cache
	// still verifies the signed token expiry on every Get and is initialised
	// from W1 once after (re)open; after that, a missing cache entry (including
	// an injected stale-cache fault) stays fail-closed instead of being
	// silently refilled.
	leaseCacheTTL := 24 * time.Hour
	if opts.LeaseTTL > leaseCacheTTL {
		leaseCacheTTL = opts.LeaseTTL
	}
	s.leases = unitroute.NewLeaseCache(store, pin.RootKeyID, pin.PublicKeyHex, now, leaseCacheTTL)
	// RouteTTL/CacheTTL/ReadinessTTL remain the 5s W2 projection freshness
	// window; route_entry always calls prepareRoute (refreshing readiness,
	// health and validating/hydrating leases) before Entry, so this short
	// projection TTL is not a lease cache expiry. Callers bypassing
	// prepareRoute/route_entry still inherit the W2 5s freshness contract.
	s.routes = unitroute.NewRouteCache(store, s.leases, s.readiness, s.health, unitroute.Config{Now: now, RouteTTL: 5 * time.Second, CacheTTL: 5 * time.Second, ReadinessTTL: 5 * time.Second, PinnedRootID: pin.RootKeyID, PinnedRootPublicHex: pin.PublicKeyHex})
	if err := s.routes.Recover(context.Background()); err != nil {
		_ = store.Close()
		return nil, err
	}
	return s, nil
}

func (s *AuthorityServer) prepareRoute() error {
	s.leaseMu.Lock()
	defer s.leaseMu.Unlock()
	units, err := s.store.ListUnits()
	if err != nil {
		return err
	}
	hydrate := !s.leasesHydrated
	for _, u := range units {
		s.health.Set(u.Owner, true)
		if err := s.readiness.Set(u.UnitID, u.Owner, u.OwnershipEpoch, unitroute.Readiness{TickReady: true, DataReady: true, SubscriptionReady: true, GlobalWorldDataReady: true, UpdatedAt: time.Now()}); err != nil {
			return err
		}
		// Readiness/health refreshes must never lose a still-valid W1 lease.
		// Validate the live W1 lease; an expired/revoked/old-owner lease is
		// evicted so route_entry fails closed. After the initial/restart
		// hydration, a missing cache entry stays missing (stale-cache faults
		// and cache loss fail closed) rather than being silently refilled.
		if u.State != unitauthority.StateActive || u.LeaseID == "" {
			s.leases.Invalidate(u.UnitID)
			continue
		}
		lease, err := s.store.ValidateLease(u.LeaseID, u.Owner)
		if err != nil {
			s.leases.Invalidate(u.UnitID)
			continue
		}
		if hydrate {
			if err := s.leases.Put(lease); err != nil {
				s.leases.Invalidate(u.UnitID)
			}
			continue
		}
		if cached, getErr := s.leases.Get(u.UnitID); getErr == nil {
			if cached.LeaseID != lease.LeaseID || cached.Owner != lease.Owner || cached.Epoch != lease.Epoch || cached.AuthorityVersion != lease.AuthorityVersion || cached.ExpiresAt.UnixMilli() != lease.ExpiresAt.UnixMilli() {
				s.leases.Invalidate(u.UnitID)
			}
		}
	}
	s.leasesHydrated = true
	return s.routes.Refresh()
}

func (s *AuthorityServer) routeEntry(ctx context.Context, unitID string) (unitroute.RouteEntry, error) {
	if err := s.prepareRoute(); err != nil {
		return unitroute.RouteEntry{}, err
	}
	e, ok := s.routes.Entry(unitID)
	if !ok {
		return unitroute.RouteEntry{}, fmt.Errorf("no route for unit %s", unitID)
	}
	return e, nil
}

func (s *AuthorityServer) Close() error {
	if s == nil || s.store == nil {
		return nil
	}
	return s.store.Close()
}

func (s *AuthorityServer) Handle(ctx context.Context, req RPCRequest) (any, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("authority not open")
	}
	if !s.store.Ready() {
		return nil, errors.New("unit authority is not recovered/ready")
	}
	switch req.Op {
	case "status":
		head, err := s.store.GetAuthorityHead()
		if err != nil {
			return nil, err
		}
		ks, err := s.store.GetKeySet()
		if err != nil {
			return nil, err
		}
		return map[string]any{"ready": true, "authority_version": head, "key_version": ks.Version}, nil
	case "create_unit":
		var q struct {
			UnitID   string   `json:"unit_id"`
			World    string   `json:"world"`
			Owner    string   `json:"owner"`
			Core     [][2]int `json:"core_regions"`
			Halo     [][2]int `json:"halo_regions"`
			Baseline struct {
				Source         string `json:"source"`
				Epoch          uint64 `json:"epoch"`
				Sequence       uint64 `json:"sequence"`
				Checksum       string `json:"checksum"`
				SnapshotRef    string `json:"snapshot_ref"`
				MaxStalenessMs int64  `json:"max_staleness_ms"`
				AcquiredAtMs   int64  `json:"acquired_at_ms"`
				Available      bool   `json:"available"`
			} `json:"baseline"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		plan := unitauthority.UnitPlan{UnitID: q.UnitID, World: q.World, Shape: "1x1", Owner: q.Owner, CoreRegions: toAuthRegions(q.Core), HaloRegions: toAuthRegions(q.Halo),
			HBaseline: unitauthority.HBaseline{Source: q.Baseline.Source, Epoch: q.Baseline.Epoch, Sequence: q.Baseline.Sequence, Checksum: q.Baseline.Checksum, SnapshotRef: q.Baseline.SnapshotRef, MaxStaleness: time.Duration(q.Baseline.MaxStalenessMs) * time.Millisecond, AcquiredAt: time.UnixMilli(q.Baseline.AcquiredAtMs), Available: q.Baseline.Available}}
		if plan.HBaseline.AcquiredAt.IsZero() {
			plan.HBaseline.AcquiredAt = time.Now().UTC()
		}
		u, err := s.store.CreateUnit("authority", opID(req, "create"), plan)
		if err != nil {
			return nil, err
		}
		if q.Owner != "" {
			u, err = s.store.BootstrapUnit("authority", opID(req, "bootstrap"), q.UnitID, q.Owner)
			if err != nil {
				return nil, err
			}
		}
		return u, nil
	case "bootstrap_unit":
		var q struct {
			UnitID string `json:"unit_id"`
			Owner  string `json:"owner"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.BootstrapUnit("authority", opID(req, "boot"), q.UnitID, q.Owner)
	case "acquire_lease":
		var q struct {
			UnitID string `json:"unit_id"`
			Node   string `json:"node"`
			TTLMs  int64  `json:"ttl_ms"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		ttl := time.Duration(q.TTLMs) * time.Millisecond
		if ttl <= 0 {
			ttl = s.opts.LeaseTTL
		}
		lease, err := s.store.AcquireUnitLease("authority", opID(req, "lease"), q.UnitID, q.Node, ttl)
		if err == nil {
			if putErr := s.leases.Put(lease); putErr != nil {
				s.leases.Invalidate(q.UnitID)
			} else {
				_ = s.routes.Refresh()
			}
		}
		return lease, err
	case "renew_lease":
		var q struct {
			LeaseID string `json:"lease_id"`
			Node    string `json:"node"`
			TTLMs   int64  `json:"ttl_ms"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		ttl := time.Duration(q.TTLMs) * time.Millisecond
		if ttl <= 0 {
			ttl = s.opts.LeaseTTL
		}
		lease, err := s.store.RenewUnitLease("authority", opID(req, "renew"), q.LeaseID, q.Node, ttl)
		if err == nil {
			if putErr := s.leases.Put(lease); putErr != nil {
				s.leases.Invalidate(lease.UnitID)
			} else {
				_ = s.routes.Refresh()
			}
		}
		return lease, err
	case "release_lease":
		var q struct {
			LeaseID string `json:"lease_id"`
			Node    string `json:"node"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		lease, err := s.store.ReleaseUnitLease("authority", opID(req, "release"), q.LeaseID, q.Node)
		if err == nil {
			s.leases.Invalidate(lease.UnitID)
			_ = s.routes.Refresh()
		}
		return lease, err
	case "revoke_lease":
		var q struct {
			LeaseID string `json:"lease_id"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		lease, err := s.store.RevokeUnitLease("authority", opID(req, "revoke"), q.LeaseID)
		if err == nil {
			s.leases.Invalidate(lease.UnitID)
			_ = s.routes.Refresh()
		}
		return lease, err
	case "validate_lease":
		var q struct {
			LeaseID string `json:"lease_id"`
			Node    string `json:"node"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.ValidateLease(q.LeaseID, q.Node)
	case "authorize_write":
		var q struct {
			UnitID  string `json:"unit_id"`
			Node    string `json:"node"`
			Epoch   uint64
			LeaseID string `json:"lease_id"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if err := s.store.AuthorizeUnitWrite(q.UnitID, q.Node, q.Epoch, q.LeaseID); err != nil {
			return nil, err
		}
		return map[string]any{"authorized": true}, nil
	case "seal_boundary":
		var q struct {
			UnitID     string `json:"unit_id"`
			Caller     string `json:"caller"`
			Epoch, Seq uint64
			Checksum   string
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Caller == "" {
			q.Caller = "authority"
		}
		return s.store.SealUnitBoundary(q.Caller, opID(req, "seal"), q.UnitID, q.Epoch, q.Seq, q.Checksum)
	case "prepare_transfer":
		var q struct {
			TransferID     string `json:"transfer_id"`
			UnitID         string `json:"unit_id"`
			Source         string `json:"source"`
			Target         string `json:"target"`
			ExpectedEpoch  uint64 `json:"expected_epoch"`
			SealedSeq      uint64 `json:"sealed_seq"`
			SealedChecksum string `json:"sealed_checksum"`
			Caller         string
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Caller == "" {
			q.Caller = q.Source
		}
		return s.store.PrepareUnitTransfer(q.Caller, opID(req, "prepare"), q.TransferID, q.UnitID, q.Source, q.Target, q.ExpectedEpoch, q.SealedSeq, q.SealedChecksum)
	case "join_transfer":
		var q struct {
			TransferID  string `json:"transfer_id"`
			Target      string `json:"target"`
			Caller      string `json:"caller"`
			CaughtUpSeq uint64 `json:"caught_up_seq"`
			Checksum    string
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Caller == "" {
			q.Caller = q.Target
		}
		return s.store.JoinUnitTransfer(q.Caller, opID(req, "join"), q.TransferID, q.Target, q.CaughtUpSeq, q.Checksum)
	case "activate_transfer":
		var q struct {
			TransferID string `json:"transfer_id"`
			Target     string `json:"target"`
			Caller     string `json:"caller"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Caller == "" {
			q.Caller = q.Target
		}
		return s.store.ActivateUnitTransfer(q.Caller, opID(req, "activate"), q.TransferID, q.Target)
	case "complete_transfer":
		var q struct {
			TransferID string `json:"transfer_id"`
			Caller     string `json:"caller"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Caller == "" {
			q.Caller = "authority"
		}
		return s.store.CompleteUnitTransfer(q.Caller, opID(req, "complete"), q.TransferID)
	case "abort_transfer":
		var q struct {
			TransferID string `json:"transfer_id"`
			Caller     string `json:"caller"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		if q.Caller == "" {
			q.Caller = "authority"
		}
		return s.store.AbortUnitTransfer(q.Caller, opID(req, "abort"), q.TransferID)
	case "force_takeover":
		// Decode exact JSON tags.
		var f struct {
			UnitID                 string `json:"unit_id"`
			Target                 string `json:"target"`
			ExpectedEpoch          uint64 `json:"expected_epoch"`
			RequiredSeq            uint64 `json:"required_seq"`
			RequiredChecksum       string `json:"required_checksum"`
			TargetCaughtUpSeq      uint64 `json:"target_caught_up_seq"`
			TargetCaughtUpChecksum string `json:"target_caught_up_checksum"`
		}
		if err := json.Unmarshal(req.Params, &f); err != nil {
			return nil, err
		}
		unit, err := s.store.ForceTakeover("authority", opID(req, "force"), f.UnitID, f.Target, f.ExpectedEpoch, f.RequiredSeq, f.RequiredChecksum, f.TargetCaughtUpSeq, f.TargetCaughtUpChecksum)
		if err == nil {
			s.leaseMu.Lock()
			s.leases.Invalidate(unit.UnitID)
			_ = s.routes.Refresh()
			s.leaseMu.Unlock()
		}
		return unit, err
	case "acquire_player":
		var q struct {
			UnitID string `json:"unit_id"`
			Node   string `json:"node"`
			Player string `json:"player"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.AcquirePlayer("authority", opID(req, "acq"), q.UnitID, q.Node, q.Player)
	case "bind_entity":
		var q struct {
			UnitID string `json:"unit_id"`
			Node   string `json:"node"`
			Entity string `json:"entity"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.BindEntity("authority", opID(req, "bind"), q.UnitID, q.Node, q.Entity)
	case "get_unit":
		var q struct {
			UnitID string `json:"unit_id"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.GetUnit(q.UnitID)
	case "get_lease":
		var q struct {
			UnitID string `json:"unit_id"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		u, err := s.store.GetUnit(q.UnitID)
		if err != nil {
			return nil, err
		}
		out := map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "lease_id": u.LeaseID, "expires_at_ms": int64(0)}
		if !u.LeaseExpiresAt.IsZero() {
			out["expires_at_ms"] = u.LeaseExpiresAt.UnixMilli()
		}
		if u.LeaseID == "" {
			out["owner"] = ""
			out["epoch"] = 0
		}
		return out, nil
	case "list_units":
		return s.store.ListUnits()
	case "get_transfer":
		var q struct {
			TransferID string `json:"transfer_id"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.GetTransfer(q.TransferID)
	case "get_ledger":
		var q struct{ Kind, UUID, OpID string }
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.GetLedger(q.Kind, q.UUID, q.OpID)
	case "get_region_fence":
		var q struct {
			World string
			X, Z  int
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.GetRegionFence(q.World, unitauthority.Region{X: q.X, Z: q.Z})
	case "get_events":
		var q struct {
			After uint64 `json:"after_sequence"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.GetEvents(q.After)
	case "get_session":
		var q struct{ Node, Player string }
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.PlayerSessions().Query(ctx, q.Node, q.Player)
	case "list_sessions":
		var units []unitauthority.Unit
		units, err := s.store.ListUnits()
		if err != nil {
			return nil, err
		}
		out := []session.Record{}
		for _, u := range units {
			for _, p := range u.Players {
				if rec, err := s.store.PlayerSessions().Query(ctx, u.Owner, p); err == nil {
					out = append(out, rec)
				}
			}
		}
		return out, nil
	case "get_entity_fence":
		var q struct {
			UnitID string `json:"unit_id"`
			Entity string `json:"entity"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.GetEntityFence(q.UnitID, q.Entity)
	case "session_acquire":
		var q struct{ Node, Player string }
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.PlayerSessions().Acquire(ctx, q.Node, q.Player)
	case "session_query":
		var q struct{ Node, Player string }
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.PlayerSessions().Query(ctx, q.Node, q.Player)
	case "session_put_player_data":
		var q struct {
			Node            string `json:"node"`
			Player          string `json:"player"`
			Epoch           uint64 `json:"epoch"`
			ExpectedVersion uint64 `json:"expected_version"`
			Snapshot        []byte `json:"snapshot"`
			Checksum        string `json:"checksum"`
			RegionWorld     string `json:"region_world"`
			RegionX         int    `json:"region_x"`
			RegionZ         int    `json:"region_z"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.store.PlayerSessions().PutPlayerData(ctx, q.Node, q.Player, q.Epoch, q.ExpectedVersion, q.Snapshot, q.Checksum, region.ID{World: q.RegionWorld, X: q.RegionX, Z: q.RegionZ})
	case "session_get_player_data":
		var q struct {
			Node   string `json:"node"`
			Player string `json:"player"`
			Epoch  uint64 `json:"epoch"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		rec, snap, err := s.store.PlayerSessions().GetPlayerData(ctx, q.Node, q.Player, q.Epoch)
		return map[string]any{"record": rec, "snapshot": snap}, err
	case "session_begin", "session_seal", "session_target_ready", "session_commit", "session_mark_transfer_sent", "session_join_complete":
		var q struct {
			Node       string `json:"node"`
			Player     string `json:"player"`
			TransferID string `json:"transfer_id"`
			Checksum   string `json:"checksum"`
			Target     string `json:"target"`
			Epoch      uint64 `json:"epoch"`
			Snapshot   []byte `json:"snapshot"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		svc := s.store.PlayerSessions()
		switch req.Op {
		case "session_begin":
			return svc.Begin(ctx, q.Node, q.Player, q.Epoch, q.Target, q.TransferID)
		case "session_seal":
			return svc.Seal(ctx, q.Node, q.Player, q.TransferID, q.Epoch, q.Snapshot, q.Checksum)
		case "session_target_ready":
			return svc.TargetReady(ctx, q.Node, q.Player, q.TransferID, q.Epoch, q.Checksum)
		case "session_commit":
			return svc.Commit(ctx, q.Node, q.Player, q.TransferID, q.Epoch, q.Checksum)
		case "session_mark_transfer_sent":
			return svc.MarkTransferSent(ctx, q.Node, q.Player, q.TransferID, q.Epoch, q.Checksum)
		default:
			return svc.JoinComplete(ctx, q.Node, q.Player, q.TransferID, q.Epoch, q.Checksum)
		}
	case "stale_route_cache":
		s.leaseMu.Lock()
		defer s.leaseMu.Unlock()
		s.leases.InvalidateAll()
		_ = s.routes.Refresh()
		return map[string]any{"invalidated": true}, nil
	case "route_entry":
		var q struct {
			UnitID string `json:"unit_id"`
		}
		if err := json.Unmarshal(req.Params, &q); err != nil {
			return nil, err
		}
		return s.routeEntry(ctx, q.UnitID)
	case "snapshot_authority":
		return s.snapshot()
	case "shutdown":
		_ = s.Close()
		return map[string]any{"closed": true}, nil
	default:
		return nil, fmt.Errorf("unsupported authority op %q", req.Op)
	}
}

func (s *AuthorityServer) snapshot() (map[string]any, error) {
	units, err := s.store.ListUnits()
	if err != nil {
		return nil, err
	}
	head, err := s.store.GetAuthorityHead()
	if err != nil {
		head = 0
	}
	out := map[string]any{"authority_version": head, "units": map[string]any{}}
	us := out["units"].(map[string]any)
	for _, u := range units {
		lease := map[string]any{"owner": u.Owner, "epoch": u.OwnershipEpoch, "lease_id": u.LeaseID, "expires_at_ms": int64(0)}
		if !u.LeaseExpiresAt.IsZero() {
			lease["expires_at_ms"] = u.LeaseExpiresAt.UnixMilli()
		}
		if u.LeaseID == "" {
			lease["owner"] = ""
			lease["epoch"] = 0
		}
		us[u.UnitID] = map[string]any{"owner": u.Owner, "epoch": u.OwnershipEpoch, "state": u.State, "lease": lease,
			"sealed_seq": u.SealedSeq, "sealed_checksum": u.SealedChecksum, "required_seq": u.SealedSeq, "required_checksum": u.SealedChecksum}
	}
	return out, nil
}

func opID(req RPCRequest, prefix string) string {
	if req.OpID != "" {
		return req.OpID
	}
	return fmt.Sprintf("w8lab-%s-%d", prefix, time.Now().UnixNano())
}

func toAuthRegions(in [][2]int) []unitauthority.Region {
	out := make([]unitauthority.Region, 0, len(in))
	for _, r := range in {
		out = append(out, unitauthority.Region{X: r[0], Z: r[1]})
	}
	return out
}
