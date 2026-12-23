package w8lab

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func (b *Bridge) opCreateUnit(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		UnitID string   `json:"unit_id"`
		Owner  string   `json:"owner"`
		World  string   `json:"world"`
		Core   [][2]int `json:"core_regions"`
		Halo   [][2]int `json:"halo_regions"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.UnitID == "" {
		return nil, errors.New("unit_id required")
	}
	fx, ok := b.fixtures[q.UnitID]
	if !ok {
		return nil, fmt.Errorf("unknown lab unit %q", q.UnitID)
	}
	if q.Owner == "" {
		q.Owner = fx.Owner
	}
	if q.World == "" {
		q.World = b.opts.WorldID
	}
	if len(q.Core) == 0 {
		q.Core = fx.Core
	}
	if len(q.Halo) == 0 {
		q.Halo = fx.Halo
	}
	return b.createUnit(ctx, q.UnitID, q.Owner, q.World, q.Core, q.Halo)
}

func (b *Bridge) createUnit(ctx context.Context, unitID, owner, world string, core, halo [][2]int) (any, error) {
	sum := sha256.Sum256([]byte("w8-lab-h-baseline:" + unitID))
	params := map[string]any{"unit_id": unitID, "world": world, "owner": owner, "core_regions": core, "halo_regions": halo,
		"baseline": map[string]any{"source": "w8-lab-authority:" + unitID, "epoch": 1, "sequence": 1, "checksum": hex.EncodeToString(sum[:]), "snapshot_ref": "lab://w8/h/" + unitID, "max_staleness_ms": b.opts.HMaxStaleness.Milliseconds(), "acquired_at_ms": time.Now().UTC().UnixMilli(), "available": true}}
	var u unitauthority.Unit
	err := b.authCall(ctx, "create_unit", params, &u)
	if err != nil {
		if strings.Contains(err.Error(), "overlap") || strings.Contains(err.Error(), "already exists") {
			reason := "overlap"
			if strings.Contains(err.Error(), "already exists") {
				reason = "already_exists"
			}
			b.emit("authority", "CREATE_REJECTED", map[string]any{"unit_id": unitID, "owner": owner, "reason": reason, "core_regions": core, "halo_regions": halo})
			return map[string]any{"created": false, "unit_id": unitID, "reason": reason}, nil
		}
		return nil, err
	}
	b.fixtures[unitID] = fixtureUnit{UnitID: unitID, Owner: owner, Core: core, Halo: halo}
	b.emit("authority", "UNIT_CREATED", map[string]any{"unit_id": u.UnitID, "core_regions": regionsAny(u.CoreRegions), "halo_regions": regionsAny(u.HaloRegions)})
	b.emit("authority", "UNIT_OWNER", map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "state": u.State})
	lease, err := b.ensureLease(ctx, u.UnitID, u.Owner)
	if err != nil {
		return nil, err
	}
	b.leaseExpiry[u.UnitID] = lease.ExpiresAt.UnixMilli()
	b.emit("authority", "LEASE_GRANT", map[string]any{"unit_id": u.UnitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()})
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"created": true, "unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()}, nil
}

func (b *Bridge) opActivateUnit(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		UnitID string `json:"unit_id"`
		Owner  string `json:"owner"`
	}](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.UnitID)
	if err != nil {
		return nil, err
	}
	if q.Owner != "" && q.Owner != u.Owner {
		return nil, unitauthority.ErrNotOwner
	}
	lease, err := b.ensureLease(ctx, u.UnitID, u.Owner)
	if err != nil {
		return nil, err
	}
	b.emit("authority", "UNIT_OWNER", map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "state": u.State})
	b.emit("authority", "LEASE_GRANT", map[string]any{"unit_id": u.UnitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()})
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch}, nil
}

func (b *Bridge) opProposeUnit(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		UnitID string `json:"unit_id"`
		Owner  string
		Core   [][2]int `json:"core_regions"`
		Halo   [][2]int `json:"halo_regions"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.UnitID == "" {
		q.UnitID = "U3"
	}
	if q.Owner == "" {
		q.Owner = "node-A"
	}
	fx := b.fixtures[q.UnitID]
	if len(q.Core) == 0 {
		q.Core = fx.Core
	}
	if len(q.Halo) == 0 {
		q.Halo = fx.Halo
	}
	return b.createUnit(ctx, q.UnitID, q.Owner, b.opts.WorldID, q.Core, q.Halo)
}

func (b *Bridge) opGetLease(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		UnitID string `json:"unit_id"`
	}](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.UnitID)
	if err != nil {
		return nil, err
	}
	out := map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "lease_id": u.LeaseID, "expires_at_ms": int64(0)}
	if !u.LeaseExpiresAt.IsZero() {
		out["expires_at_ms"] = u.LeaseExpiresAt.UnixMilli()
	}
	return out, nil
}

func (b *Bridge) opTurnFollower(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Unit, Node string }](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	if u.SealedSeq == 0 {
		var st map[string]any
		if err := b.nodeCall(ctx, u.Owner, "unit_status", map[string]any{"unit_id": u.UnitID}, &st); err != nil {
			return nil, err
		}
		seq := jsonUint(st["committed_seq"])
		checksum, _ := st["checksum"].(string)
		if seq == 0 || checksum == "" {
			return nil, errors.New("source has no committed boundary")
		}
		var sealed unitauthority.Unit
		if err := b.authCall(ctx, "seal_boundary", map[string]any{"unit_id": u.UnitID, "caller": u.Owner, "epoch": u.OwnershipEpoch, "seq": seq, "checksum": checksum}, &sealed); err != nil {
			return nil, err
		}
		u = sealed
	}
	if err := b.catchUpFollower(ctx, u, q.Node); err != nil {
		return nil, err
	}
	b.emitFollowerSnapshot(ctx, u, q.Node)
	return map[string]any{"unit_id": u.UnitID, "node": q.Node, "sealed_seq": u.SealedSeq, "sealed_checksum": u.SealedChecksum}, nil
}

func (b *Bridge) catchUpFollower(ctx context.Context, u unitauthority.Unit, target string) error {
	if b.faults["F04"] {
		return errors.New("target catch-up paused by fault")
	}
	if b.faults["F05"] {
		return errors.New("follower data gap/checksum fault")
	}
	var delta map[string]any
	if err := b.nodeCall(ctx, u.Owner, "delta", map[string]any{"unit": u.UnitID, "after_seq": 0}, &delta); err != nil {
		return err
	}
	av := deltaAuthorityVersion(delta)
	if av == 0 {
		av = u.AuthorityVersion
	}
	if err := b.nodeCall(ctx, target, "follower_start", map[string]any{"unit": u.UnitID, "epoch": u.OwnershipEpoch, "authority_version": av}, nil); err != nil {
		return err
	}
	var ack map[string]any
	if err := b.nodeCall(ctx, target, "follower_apply", map[string]any{"unit": u.UnitID, "delta": delta}, &ack); err != nil {
		return err
	}
	return nil
}

func (b *Bridge) followerSnapshotData(ctx context.Context, u unitauthority.Unit, target string) (map[string]any, error) {
	var st map[string]any
	if err := b.nodeCall(ctx, target, "follower_status", map[string]any{"unit": u.UnitID}, &st); err != nil {
		return nil, err
	}
	return map[string]any{"unit_id": u.UnitID, "node": target, "last_seq": jsonUint(st["last_seq"]), "sealed_seq": u.SealedSeq, "checksum": st["checksum"], "sealed_checksum": u.SealedChecksum, "epoch": u.OwnershipEpoch}, nil
}

func (b *Bridge) emitFollowerSnapshot(ctx context.Context, u unitauthority.Unit, target string) {
	if data, err := b.followerSnapshotData(ctx, u, target); err == nil {
		b.addSnapshot("follower", data)
	}
}

func (b *Bridge) opHBaseline(ctx context.Context, req BridgeRequest, fromHRead bool) (any, error) {
	q, err := decodeParams[struct {
		Unit   string `json:"unit"`
		UnitID string `json:"unit_id"`
	}](req)
	if err != nil {
		return nil, err
	}
	id := q.Unit
	if id == "" {
		id = q.UnitID
	}
	if id == "" {
		id = "U1"
	}
	u, err := b.getUnit(ctx, id)
	if err != nil {
		return nil, err
	}
	state := "available"
	if b.faults["F09"] {
		state = "expired"
	}
	data := map[string]any{"unit_id": u.UnitID, "state": state, "acquired_at_ms": u.HBaseline.AcquiredAt.UnixMilli(), "max_staleness_ms": u.HBaseline.MaxStaleness.Milliseconds(), "expires_at_ms": u.HBaseline.AcquiredAt.Add(u.HBaseline.MaxStaleness).UnixMilli()}
	b.emit("authority", "H_BASELINE", map[string]any{"unit_id": u.UnitID, "state": state, "acquired_at_ms": data["acquired_at_ms"], "max_staleness_ms": data["max_staleness_ms"]})
	b.addSnapshot("h_baseline", data)
	return data, nil
}

func (b *Bridge) opTick(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit  string `json:"unit"`
		Ticks int    `json:"ticks"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Ticks <= 0 {
		q.Ticks = 1
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	err = b.nodeCall(ctx, u.Owner, "tick", map[string]any{"unit": u.UnitID, "ticks": q.Ticks}, &out)
	if err != nil {
		b.emit(u.Owner, "TICK_REJECTED", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "reason": err.Error()})
		return map[string]any{"accepted": false, "unit_id": u.UnitID}, nil
	}
	b.emit(u.Owner, "TICK_ACCEPTED", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "ticks": q.Ticks, "data_seq": jsonUint(out["seq"]), "checksum": out["checksum"]})
	b.emitAuthoritySnapshot(ctx)
	return out, nil
}

func (b *Bridge) opWrite(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit        string `json:"unit"`
		Actor       string `json:"actor"`
		Player      string `json:"player"`
		Entity      string `json:"entity"`
		Scope       string `json:"scope"`
		RegionWorld string `json:"region_world"`
		Region      [2]int `json:"region"`
		Token       string `json:"token"`
	}](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	actor := q.Actor
	if actor == "" {
		actor = u.Owner
	}
	reject := func(reason string, h bool) (any, error) {
		fields := map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "actor": actor, "reason": reason}
		if q.Player != "" {
			fields["player"] = q.Player
		}
		if q.Entity != "" {
			fields["entity"] = q.Entity
		}
		if q.Scope != "" {
			fields["scope"] = q.Scope
		}
		b.emit(actor, "WRITE_REJECTED", fields)
		if h {
			b.emit(actor, "H_WRITE_REJECTED", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "region": q.Region})
		}
		return map[string]any{"accepted": false, "unit_id": u.UnitID, "reason": reason}, nil
	}
	if q.Scope == "H" || (q.Region == [2]int{-1, -1}) && q.Scope == "H" {
		return reject("H is read-only", true)
	}
	if q.Scope == "H" {
		return reject("H is read-only", true)
	}
	if q.Scope == "H" || (len(q.Region) > 0 && q.Scope == "H") {
	}
	// H writes are rejected for any explicit H scope or H\\T region.
	if q.Scope == "H" {
		return reject("H is read-only", true)
	}
	if q.Region == [2]int{-1, -1} {
		return reject("H is read-only", true)
	}
	if actor != u.Owner {
		return reject("actor is not current owner", false)
	}
	if q.Token == "old" || b.faults["F07"] {
		return reject("old token/owner/epoch rejected", false)
	}
	if actor == "replica" {
		return reject("replica is read-only", false)
	}
	if q.Player != "" {
		pid := labPlayerID(q.Player)
		member := false
		for _, p := range u.Players {
			if p == pid {
				member = true
			}
		}
		if !member {
			return reject("player is not owned by unit", false)
		}
	}
	if q.Entity != "" {
		member := false
		for _, e := range u.Entities {
			if e == q.Entity {
				member = true
			}
		}
		if !member {
			return reject("entity is not owned by unit", false)
		}
	}
	var out map[string]any
	err = b.nodeCall(ctx, u.Owner, "write", map[string]any{"unit": u.UnitID, "actor": actor, "player": q.Player, "entity": q.Entity, "scope": q.Scope, "region": q.Region, "token": q.Token}, &out)
	if err != nil {
		fields := map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "actor": actor, "reason": err.Error()}
		if q.Player != "" {
			fields["player"] = q.Player
		}
		if q.Entity != "" {
			fields["entity"] = q.Entity
		}
		if q.Scope != "" {
			fields["scope"] = q.Scope
		}
		b.emit(actor, "WRITE_REJECTED", fields)
		return map[string]any{"accepted": false, "unit_id": u.UnitID, "reason": err.Error()}, nil
	}
	fields := map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "actor": actor, "data_seq": jsonUint(out["seq"]), "checksum": out["checksum"]}
	if q.Player != "" {
		fields["player"] = q.Player
	}
	if q.Entity != "" {
		fields["entity"] = q.Entity
	}
	if q.Scope != "" {
		fields["scope"] = q.Scope
	}
	b.emit(actor, "WRITE_ACCEPTED", fields)
	b.emitAuthoritySnapshot(ctx)
	return out, nil
}

func (b *Bridge) opSave(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit string `json:"unit"`
	}](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := b.nodeCall(ctx, u.Owner, "save", map[string]any{"unit": u.UnitID}, &out); err != nil {
		b.emit(u.Owner, "SAVE_COMMIT", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "accepted": false, "reason": err.Error()})
		if b.faults["F11"] {
			b.emit(u.Owner, "WAL_TAIL_DROPPED", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "reason": err.Error()})
		}
		return map[string]any{"accepted": false, "unit_id": u.UnitID, "reason": err.Error()}, nil
	}
	b.emit(u.Owner, "SAVE_COMMIT", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "data_seq": jsonUint(out["seq"]), "checksum": out["checksum"], "accepted": true})
	b.emit(u.Owner, "CHECKPOINT_COMMIT", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "data_seq": jsonUint(out["checkpoint_seq"]), "checkpoint_seq": jsonUint(out["checkpoint_seq"]), "checksum": out["checkpoint_checksum"]})
	b.emitAuthoritySnapshot(ctx)
	return out, nil
}

func (b *Bridge) opCheckpoint(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit string `json:"unit"`
	}](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := b.nodeCall(ctx, u.Owner, "checkpoint", map[string]any{"unit": u.UnitID}, &out); err != nil {
		return nil, err
	}
	b.emit(u.Owner, "CHECKPOINT_COMMIT", map[string]any{"unit_id": u.UnitID, "epoch": u.OwnershipEpoch, "data_seq": jsonUint(out["seq"]), "checksum": out["checksum"]})
	return out, nil
}

func (b *Bridge) renewOwnedLease(ctx context.Context, unitID string) {
	u, err := b.getUnit(ctx, unitID)
	if err != nil || u.LeaseID == "" {
		return
	}
	var lease unitauthority.Lease
	if err := b.authCall(ctx, "renew_lease", map[string]any{"lease_id": u.LeaseID, "node": u.Owner, "ttl_ms": b.opts.LeaseTTL.Milliseconds()}, &lease); err != nil {
		return
	}
	b.leaseExpiry[unitID] = lease.ExpiresAt.UnixMilli()
	b.emit("authority", "LEASE_RENEW", map[string]any{"unit_id": unitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()})
}

func (b *Bridge) opPlayerJoin(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Player, Unit, Owner string }](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		return nil, errors.New("unit required")
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	pid := labPlayerID(q.Player)
	member := false
	for _, p := range u.Players {
		if p == pid {
			member = true
		}
	}
	if !member {
		if err := b.authCall(ctx, "acquire_player", map[string]any{"unit_id": u.UnitID, "node": u.Owner, "player": pid}, &u); err != nil {
			return nil, err
		}
	}
	var rec map[string]any
	if err := b.authCall(ctx, "session_acquire", map[string]any{"node": u.Owner, "player": pid}, &rec); err != nil {
		return nil, err
	}
	owner, _ := rec["owner_node_id"].(string)
	if owner == "" {
		owner = u.Owner
	}
	epoch := jsonUint(rec["session_epoch"])
	if epoch == 0 {
		epoch = u.OwnershipEpoch
	}
	state, _ := rec["state"].(string)
	if state == "" {
		state = "ACTIVE"
	}
	checksum, _ := rec["snapshot_checksum"].(string)
	b.players[q.Player] = u.UnitID
	b.renewOwnedLease(ctx, u.UnitID)
	b.addSnapshot("session", map[string]any{"player": q.Player, "unit_id": u.UnitID, "owner": owner, "epoch": epoch, "state": state, "checksum": checksum})
	b.emit(owner, "SESSION", map[string]any{"unit_id": u.UnitID, "player": q.Player, "owner": owner, "epoch": epoch, "state": state})
	return map[string]any{"player": q.Player, "unit_id": u.UnitID, "owner": owner, "epoch": epoch, "state": state}, nil
}

func (b *Bridge) opEntitySpawn(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Entity, Unit string }](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	if err := b.authCall(ctx, "bind_entity", map[string]any{"unit_id": u.UnitID, "node": u.Owner, "entity": q.Entity}, &u); err != nil {
		return nil, err
	}
	var fence map[string]any
	if err := b.authCall(ctx, "get_entity_fence", map[string]any{"unit_id": u.UnitID, "entity": q.Entity}, &fence); err != nil {
		return nil, err
	}
	fenceNum := int64(1)
	if v, ok := fence["version"].(float64); ok {
		fenceNum = int64(v)
	}
	b.entities[q.Entity] = u.UnitID
	b.renewOwnedLease(ctx, u.UnitID)
	b.addSnapshot("entity", map[string]any{"entity": q.Entity, "unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "fence": fenceNum, "state": "ACTIVE", "checksum": ""})
	b.emit(u.Owner, "ENTITY", map[string]any{"unit_id": u.UnitID, "entity": q.Entity, "owner": u.Owner, "epoch": u.OwnershipEpoch, "fence": fenceNum, "state": "ACTIVE"})
	return map[string]any{"entity": q.Entity, "unit_id": u.UnitID, "fence": fenceNum}, nil
}

func (b *Bridge) opBindEntity(ctx context.Context, req BridgeRequest, withPlayer bool) (any, error) {
	q, err := decodeParams[struct{ UnitID, Entity, Player, Unit string }](req)
	if err != nil {
		return nil, err
	}
	if q.UnitID == "" {
		q.UnitID = q.Unit
	}
	if q.UnitID == "" && withPlayer {
		if uid, ok := b.players[q.Player]; ok {
			q.UnitID = uid
		}
	}
	if q.UnitID == "" {
		return nil, errors.New("unit_id required")
	}
	u, err := b.getUnit(ctx, q.UnitID)
	if err != nil {
		return nil, err
	}
	if err := b.authCall(ctx, "bind_entity", map[string]any{"unit_id": u.UnitID, "node": u.Owner, "entity": q.Entity}, &u); err != nil {
		return nil, err
	}
	b.entities[q.Entity] = u.UnitID
	var fence map[string]any
	_ = b.authCall(ctx, "get_entity_fence", map[string]any{"unit_id": u.UnitID, "entity": q.Entity}, &fence)
	fenceNum := int64(1)
	if v, ok := fence["version"].(float64); ok {
		fenceNum = int64(v)
	}
	b.addSnapshot("entity", map[string]any{"entity": q.Entity, "unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "fence": fenceNum, "state": "ACTIVE", "checksum": ""})
	b.emit(u.Owner, "ENTITY", map[string]any{"unit_id": u.UnitID, "entity": q.Entity, "owner": u.Owner, "epoch": u.OwnershipEpoch, "fence": fenceNum, "state": "ACTIVE"})
	return map[string]any{"entity": q.Entity, "unit_id": u.UnitID, "fence": fenceNum}, nil
}

func (b *Bridge) opReconnect(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Node, Unit string
		Epoch      any `json:"epoch"`
	}](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	oldEpoch := fmt.Sprint(q.Epoch) == "old" || jsonUint(q.Epoch) < u.OwnershipEpoch
	if q.Node != u.Owner || oldEpoch || b.faults["F07"] {
		b.emit(q.Node, "TOKEN_REJECT", map[string]any{"unit_id": u.UnitID, "node": q.Node, "epoch": u.OwnershipEpoch, "reason": "old_owner_epoch_or_token"})
		b.emit(q.Node, "NODE_RECONNECT", map[string]any{"unit_id": u.UnitID, "accepted": false, "reason": "stale_owner_epoch"})
		return map[string]any{"accepted": false, "unit_id": u.UnitID}, nil
	}
	b.emit(q.Node, "NODE_RECONNECT", map[string]any{"unit_id": u.UnitID, "accepted": true})
	return map[string]any{"accepted": true, "unit_id": u.UnitID}, nil
}

func (b *Bridge) opPayload(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Handle             string `json:"handle"`
		Player, Entity     string
		Files              int  `json:"files"`
		SizeBytes          int  `json:"size_bytes"`
		OptionalAbsent     bool `json:"optional_absent"`
		Unsupported        bool `json:"unsupported"`
		AbsentStats        bool `json:"absent_stats"`
		AbsentAdvancements bool `json:"absent_advancements"`
	}](req)
	if err != nil {
		return nil, err
	}
	switch req.Op {
	case "lab_payload_create":
		if q.Files == 0 {
			q.Files = 3
		}
		if q.SizeBytes == 0 {
			q.SizeBytes = 4096
		}
		key := q.Player
		if key == "" {
			key = q.Entity
		}
		if key == "" {
			key = "payload"
		}
		handle := fmt.Sprintf("lab://w8/%s-%d", key, len(b.payloads)+1)
		meta := map[string]any{"handle": handle, "player": q.Player, "entity": q.Entity, "files": q.Files, "size_bytes": q.SizeBytes, "optional_absent": q.OptionalAbsent, "unsupported": q.Unsupported, "codec": "LPSN3F1 lab 3-file envelope", "hashes": []string{hashString(handle + ":playerdata"), hashString(handle + ":stats"), hashString(handle + ":advancements")}, "raw_nbt": false}
		b.payloads[handle] = meta
		return meta, nil
	case "lab_payload_get":
		meta, ok := b.payloads[q.Handle]
		if !ok {
			return nil, errors.New("payload handle not found")
		}
		return meta, nil
	case "lab_payload_restore":
		meta, ok := b.payloads[q.Handle]
		if !ok {
			return nil, errors.New("payload handle not found")
		}
		if b.faults["F14"] {
			return map[string]any{"handle": q.Handle, "restored": false, "reason": "payload_unrecoverable_lab_fault"}, nil
		}
		return map[string]any{"handle": q.Handle, "restored": true, "files": meta["files"], "size_bytes": meta["size_bytes"], "codec": meta["codec"]}, nil
	}
	return nil, errors.New("unsupported payload op")
}

func labPlayerID(label string) string {
	switch label {
	case "P1":
		return "00000000-0000-4000-8000-000000000101"
	case "P2":
		return "00000000-0000-4000-8000-000000000102"
	case "P3":
		return "00000000-0000-4000-8000-000000000103"
	}
	return label
}

func labPlayerLabel(id string) string {
	switch id {
	case "00000000-0000-4000-8000-000000000101":
		return "P1"
	case "00000000-0000-4000-8000-000000000102":
		return "P2"
	case "00000000-0000-4000-8000-000000000103":
		return "P3"
	}
	return id
}

func transferWireID(id string) string {
	if len(id) == 32 {
		ok := true
		for _, c := range id {
			if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
				ok = false
				break
			}
		}
		if ok {
			return id
		}
	}
	sum := sha256.Sum256([]byte("w8-transfer:" + id))
	return hex.EncodeToString(sum[:])[:32]
}

func deltaAuthorityVersion(delta map[string]any) uint64 {
	if id, ok := delta["identity"].(map[string]any); ok {
		return jsonUint(id["authority_version"])
	}
	return 0
}

func hashString(s string) string { sum := sha256.Sum256([]byte(s)); return hex.EncodeToString(sum[:]) }

func jsonUint(v any) uint64 {
	switch n := v.(type) {
	case float64:
		return uint64(n)
	case int:
		return uint64(n)
	case int64:
		return uint64(n)
	case uint64:
		return n
	case json.Number:
		u, _ := n.Int64()
		return uint64(u)
	}
	return 0
}

func (b *Bridge) authURL() string {
	if b.authority == nil {
		return ""
	}
	return b.authority.clientURL()
}
