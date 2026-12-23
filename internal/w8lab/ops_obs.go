package w8lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/w6entry"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func (b *Bridge) opGlobalSave(ctx context.Context, req BridgeRequest) (any, error) {
	b.global.Epoch = 1
	b.global.Owner = "node-A"
	b.global.LeaseExpiresAtMs = time.Now().Add(time.Hour).UnixMilli()
	b.global.SavedSeq++
	b.global.LastSuccessMs = time.Now().UnixMilli()
	b.addSnapshot("global", map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch, "lease_expires_at_ms": b.global.LeaseExpiresAtMs, "last_success_ms": b.global.LastSuccessMs, "saved_seq": b.global.SavedSeq})
	b.emit("authority", "GLOBAL_OWNER", map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch, "accepted": true})
	b.emit("authority", "GLOBAL_SAVE", map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch, "accepted": true, "unit_scoped": false, "saved_seq": b.global.SavedSeq})
	return map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch, "saved_seq": b.global.SavedSeq}, nil
}

func (b *Bridge) opGlobalReadiness(ctx context.Context, req BridgeRequest) (any, error) {
	if b.praClient != nil {
		raw, _, err := b.praClient.Fetch(ctx)
		if err != nil {
			return nil, err
		}
		return raw, nil
	}
	if b.opts.PRAStatusFile != "" {
		raw, err := os.ReadFile(b.opts.PRAStatusFile)
		if err != nil {
			return nil, fmt.Errorf("PR A status file unavailable: %w", err)
		}
		var status w6entry.GlobalWorldDataStatus
		if err := json.Unmarshal(raw, &status); err != nil {
			return nil, fmt.Errorf("PR A status malformed: %w", err)
		}
		source := status.Source
		if source == "" {
			source = "pr-a-status-file"
		}
		return map[string]any{
			"owner_node": status.OwnerNode, "owner_epoch": status.OwnerEpoch, "lease_term": status.LeaseTerm,
			"lease_expires_at_ms": status.LeaseExpiresAtMs, "last_success_ms": status.LastSuccessMs,
			"startup_state": string(status.StartupState), "pending": status.Pending, "redirty": status.Redirty,
			"unconfirmed": status.Unconfirmed, "source": source, "observed_at": status.ObservedAt,
		}, nil
	}
	return map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch, "lease_expires_at_ms": b.global.LeaseExpiresAtMs, "last_success_ms": b.global.LastSuccessMs, "saved_seq": b.global.SavedSeq, "source": "lab-global-model"}, nil
}

func (b *Bridge) opGlobalRestore(ctx context.Context, req BridgeRequest) (any, error) {
	b.global = globalState{Owner: "node-A", Epoch: 1, LeaseExpiresAtMs: time.Now().Add(time.Hour).UnixMilli(), SavedSeq: 0, LastSuccessMs: time.Now().UnixMilli()}
	b.addSnapshot("global", map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch, "lease_expires_at_ms": b.global.LeaseExpiresAtMs, "last_success_ms": b.global.LastSuccessMs, "saved_seq": b.global.SavedSeq})
	return map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch}, nil
}

func (b *Bridge) pluginState(ctx context.Context, node string) (map[string]any, error) {
	var st map[string]any
	if err := b.nodeCall(ctx, node, "plugin_state", map[string]any{}, &st); err != nil {
		return nil, err
	}
	return st, nil
}

func pluginSnapshotData(st map[string]any) map[string]any {
	name, _ := st["plugin"].(string)
	if name == "" {
		name = "testplugin"
	}
	leaderNode := ""
	leaderTerm := uint64(0)
	leaderExp := int64(0)
	if lm, ok := st["leader"].(map[string]any); ok {
		leaderNode, _ = lm["node"].(string)
		leaderTerm = jsonUint(lm["term"])
		leaderExp = int64(jsonUint(lm["expires_at_ms"]))
	}
	deliveries := []any{}
	if ds, ok := st["deliveries"].([]any); ok {
		for _, d := range ds {
			if m, ok := d.(map[string]any); ok {
				deliveries = append(deliveries, map[string]any{"delivery_id": m["delivery_id"], "invocations": jsonUint(m["invocations"])})
			}
		}
	}
	return map[string]any{"plugin": name, "leader_node": leaderNode, "leader_term": leaderTerm, "leader_expires_at_ms": leaderExp, "deliveries": deliveries}
}

func (b *Bridge) opPluginRegister(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Plugin, Node string }](req)
	if err != nil {
		return nil, err
	}
	if q.Node == "" {
		q.Node = "node-A"
	}
	if q.Plugin == "" {
		q.Plugin = "testplugin"
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "plugin_start", map[string]any{}, &out); err != nil {
		return nil, err
	}
	b.emit(q.Node, "PLUGIN_REGISTERED", map[string]any{"plugin": q.Plugin, "node": q.Node})
	return out, nil
}

func (b *Bridge) opPluginLeader(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Plugin, Node string }](req)
	if err != nil {
		return nil, err
	}
	if q.Node == "" {
		q.Node = "node-A"
	}
	if q.Plugin == "" {
		q.Plugin = "testplugin"
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "plugin_leader", map[string]any{"plugin": q.Plugin}, &out); err != nil {
		return nil, err
	}
	node, _ := out["node"].(string)
	term := jsonUint(out["term"])
	exp := int64(jsonUint(out["expires_at_ms"]))
	b.emit(node, "PLUGIN_LEADER", map[string]any{"plugin": q.Plugin, "node": node, "term": term, "expires_at_ms": exp})
	if st, err := b.pluginState(ctx, q.Node); err == nil {
		b.addSnapshot("plugin", pluginSnapshotData(st))
	}
	return map[string]any{"plugin": q.Plugin, "node": node, "term": term, "expires_at_ms": exp}, nil
}

func (b *Bridge) opPluginDeliver(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Plugin     string `json:"plugin"`
		DeliveryID string `json:"delivery_id"`
		Unit       string `json:"unit"`
		Node       string `json:"node"`
		Owner      string `json:"owner"`
		Epoch      uint64 `json:"epoch"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Node == "" {
		q.Node = "node-A"
	}
	if q.Plugin == "" {
		q.Plugin = "testplugin"
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "plugin_deliver", map[string]any{"plugin": q.Plugin, "delivery_id": q.DeliveryID, "unit": q.Unit, "node": q.Node, "owner": q.Owner, "epoch": q.Epoch}, &out); err != nil {
		b.emit(q.Node, "PLUGIN_REJECTED", map[string]any{"plugin": q.Plugin, "delivery_id": q.DeliveryID, "actor": q.Node, "accepted": false, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	duplicate, _ := out["duplicate"].(bool)
	b.emit(q.Node, "PLUGIN_DELIVERY", map[string]any{"plugin": q.Plugin, "delivery_id": q.DeliveryID, "actor": q.Node, "accepted": true, "owner": out["owner"], "epoch": jsonUint(out["epoch"]), "unit_id": out["unit_id"]})
	if !duplicate {
		b.emit(q.Node, "PLUGIN_EFFECT", map[string]any{"plugin": q.Plugin, "delivery_id": q.DeliveryID, "handler": "smoke"})
	}
	if st, err := b.pluginState(ctx, q.Node); err == nil {
		b.addSnapshot("plugin", pluginSnapshotData(st))
	}
	return map[string]any{"plugin": q.Plugin, "delivery_id": q.DeliveryID, "duplicate": duplicate, "effects": out["effects"]}, nil
}

func (b *Bridge) opPluginConfig(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Node string `json:"node"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Node == "" {
		q.Node = "node-A"
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "plugin_cluster_config", map[string]any{}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (b *Bridge) opHRead(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit   string `json:"unit"`
		Region [2]int `json:"region"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	state := "available"
	if b.faults["F09"] {
		state = "expired"
	}
	b.addSnapshot("h_baseline", map[string]any{"unit_id": u.UnitID, "state": state, "acquired_at_ms": u.HBaseline.AcquiredAt.UnixMilli(), "max_staleness_ms": u.HBaseline.MaxStaleness.Milliseconds(), "expires_at_ms": u.HBaseline.AcquiredAt.Add(u.HBaseline.MaxStaleness).UnixMilli()})
	if b.faults["F09"] {
		b.emit("authority", "H_READ_REJECTED", map[string]any{"unit_id": u.UnitID, "reason": "h_baseline_expired"})
		return map[string]any{"accepted": false, "reason": "h_baseline_expired"}, nil
	}
	reg := unitauthority.Region{X: q.Region[0], Z: q.Region[1]}
	if err := unitauthority.ValidateHRead(u, u.HBaseline, time.Now().UTC(), reg); err != nil {
		b.emit("authority", "H_READ_REJECTED", map[string]any{"unit_id": u.UnitID, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit("authority", "H_READ", map[string]any{"unit_id": u.UnitID, "accepted": true, "region": q.Region})
	return map[string]any{"accepted": true, "unit_id": u.UnitID}, nil
}

func (b *Bridge) opBoundaryProbe(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Kind string `json:"kind"`
	}](req)
	if err != nil {
		return nil, err
	}
	switch q.Kind {
	case "w5_3file_lab_codec":
		return map[string]any{"kind": q.Kind, "codec": "LPSN3F1", "files": 3, "max_bytes_per_file": 16 << 20, "raw_nbt": false, "lab_only": true}, nil
	case "w6_cutover_not_executed":
		return map[string]any{"kind": q.Kind, "cutover_run": false, "blocked": "W6-G4"}, nil
	default:
		return map[string]any{"kind": q.Kind, "supported": false}, nil
	}
}

func (b *Bridge) opFault(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Name   string         `json:"name"`
		Params map[string]any `json:"params"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Name == "" {
		return nil, errors.New("fault name required")
	}
	b.faults[q.Name] = true
	if strings.HasPrefix(q.Name, "W8-") {
		b.faults[strings.TrimPrefix(q.Name, "W8-")] = true
	}
	fields := map[string]any{"fault": q.Name, "params": q.Params, "crash_model": b.opts.CrashModel}
	b.emit("harness", "FAULT_INJECTED", fields)
	switch q.Name {
	case "W8-F01":
		node, _ := q.Params["node"].(string)
		if node == "" {
			node = "node-A"
		}
		if err := b.killNode(ctx, node, "fault "+q.Name); err != nil {
			return map[string]any{"fault": q.Name, "applied": false, "reason": err.Error()}, nil
		}
	case "W8-F02":
		if err := b.killAuthority(ctx, "fault "+q.Name); err != nil {
			return map[string]any{"fault": q.Name, "applied": false, "reason": err.Error()}, nil
		}
	case "W8-F03":
		unit, _ := q.Params["unit"].(string)
		if unit == "" {
			unit, _ = q.Params["unit_id"].(string)
		}
		if unit == "" {
			unit = "U1"
		}
		_, _ = b.opExpireLease(ctx, BridgeRequest{Op: "expire_lease", Params: json.RawMessage(fmt.Sprintf(`{"unit":%q}`, unit))})
	case "W8-F08":
		_ = b.authCall(ctx, "stale_route_cache", map[string]any{}, nil)
	case "W8-F11":
		node, _ := q.Params["node"].(string)
		if node == "" {
			node = "node-A"
		}
		_ = b.nodeCall(ctx, node, "inject_wal_fault", map[string]any{"enabled": true}, nil)
	case "W8-F13":
		node, _ := q.Params["node"].(string)
		if node == "" {
			node = "node-A"
		}
		var dup map[string]any
		if err := b.nodeCall(ctx, node, "plugin_deliver", map[string]any{"plugin": "testplugin", "delivery_id": "d1", "unit": "U1", "node": node, "owner": node, "epoch": 0}, &dup); err != nil {
			b.emit(node, "PLUGIN_REJECTED", map[string]any{"plugin": "testplugin", "delivery_id": "d1", "actor": node, "accepted": false, "reason": err.Error()})
		} else {
			b.emit(node, "PLUGIN_DUPLICATE", map[string]any{"plugin": "testplugin", "delivery_id": "d1", "actor": node, "duplicate": true})
		}
		if err := b.nodeCall(ctx, node, "plugin_deliver", map[string]any{"plugin": "testplugin", "delivery_id": "d-old-epoch", "unit": "U1", "node": node, "owner": node, "epoch": 999999}, &dup); err != nil {
			b.emit(node, "PLUGIN_REJECTED", map[string]any{"plugin": "testplugin", "delivery_id": "d-old-epoch", "actor": node, "accepted": false, "reason": err.Error()})
		}
	case "W8-F10":
		core := [][2]int{{2, 0}}
		if raw, ok := q.Params["core_regions"]; ok {
			if bts, err := json.Marshal(raw); err == nil {
				var c [][2]int
				if json.Unmarshal(bts, &c) == nil && len(c) > 0 {
					core = c
				}
			}
		}
		_, _ = b.createUnit(ctx, "U3", "node-A", "minecraft:overworld", core, halo(core[0][0], core[0][1]))
	}
	// Remaining faults (F04/F05/F06/F07/F08/F09/F11/F12/F13/F14) are
	// observation/fault flags consumed by the relevant bridge operations.
	return map[string]any{"fault": q.Name, "applied": true}, nil
}

func (b *Bridge) opSnapshot(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Scope  string `json:"scope"`
		Unit   string `json:"unit"`
		UnitID string `json:"unit_id"`
		Node   string `json:"node"`
	}](req)
	if err != nil {
		return nil, err
	}
	switch q.Scope {
	case "authority":
		data, err := b.authoritySnapshot(ctx)
		if err != nil {
			return nil, err
		}
		b.addSnapshot("authority", data)
		return data, nil
	case "global":
		data := map[string]any{"owner": b.global.Owner, "epoch": b.global.Epoch, "lease_expires_at_ms": b.global.LeaseExpiresAtMs, "last_success_ms": b.global.LastSuccessMs, "saved_seq": b.global.SavedSeq}
		b.addSnapshot("global", data)
		return data, nil
	case "mode":
		return b.opModeSnapshot(ctx)
	case "session":
		var recs []map[string]any
		if err := b.authCall(ctx, "list_sessions", map[string]any{}, &recs); err != nil {
			return nil, err
		}
		var units []unitauthority.Unit
		_ = b.authCall(ctx, "list_units", map[string]any{}, &units)
		for _, rec := range recs {
			playerID, _ := rec["player_uuid"].(string)
			player := labPlayerLabel(playerID)
			unitID := ""
			for _, u := range units {
				for _, p := range u.Players {
					if p == playerID {
						unitID = u.UnitID
					}
				}
			}
			if unitID == "" {
				continue
			}
			state, _ := rec["state"].(string)
			checksum, _ := rec["snapshot_checksum"].(string)
			b.addSnapshot("session", map[string]any{"player": player, "unit_id": unitID, "owner": rec["owner_node_id"], "epoch": jsonUint(rec["session_epoch"]), "state": state, "checksum": checksum})
		}
		return map[string]any{"scope": "session", "count": len(recs)}, nil
	case "entity":
		var units []unitauthority.Unit
		if err := b.authCall(ctx, "list_units", map[string]any{}, &units); err != nil {
			return nil, err
		}
		for _, u := range units {
			for _, e := range u.Entities {
				var fence map[string]any
				_ = b.authCall(ctx, "get_entity_fence", map[string]any{"unit_id": u.UnitID, "entity": e}, &fence)
				fenceNum := int64(1)
				if v, ok := fence["version"].(float64); ok {
					fenceNum = int64(v)
				}
				b.addSnapshot("entity", map[string]any{"entity": e, "unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "fence": fenceNum, "state": "ACTIVE", "checksum": ""})
			}
		}
		return map[string]any{"scope": "entity"}, nil
	case "h_baseline":
		var units []unitauthority.Unit
		if err := b.authCall(ctx, "list_units", map[string]any{}, &units); err != nil {
			return nil, err
		}
		for _, u := range units {
			state := "available"
			if b.faults["F09"] {
				state = "expired"
			}
			b.addSnapshot("h_baseline", map[string]any{"unit_id": u.UnitID, "state": state, "acquired_at_ms": u.HBaseline.AcquiredAt.UnixMilli(), "max_staleness_ms": u.HBaseline.MaxStaleness.Milliseconds(), "expires_at_ms": u.HBaseline.AcquiredAt.Add(u.HBaseline.MaxStaleness).UnixMilli()})
		}
		return map[string]any{"scope": "h_baseline"}, nil
	case "follower":
		unitID := q.Unit
		if unitID == "" {
			unitID = q.UnitID
		}
		if unitID == "" {
			unitID = "U1"
		}
		node := q.Node
		if node == "" {
			node = "node-B"
		}
		u, err := b.getUnit(ctx, unitID)
		if err != nil {
			return nil, err
		}
		data, err := b.followerSnapshotData(ctx, u, node)
		if err != nil {
			return nil, err
		}
		b.addSnapshot("follower", data)
		return data, nil
	case "replica":
		unitID := q.Unit
		if unitID == "" {
			unitID = q.UnitID
		}
		if unitID == "" {
			unitID = "U1"
		}
		node := q.Node
		if node == "" {
			node = "node-B"
		}
		u, err := b.getUnit(ctx, unitID)
		if err != nil {
			return nil, err
		}
		var out map[string]any
		if err := b.nodeCall(ctx, node, "replica_read", map[string]any{"unit": unitID, "from_seq": 0}, &out); err != nil {
			return nil, err
		}
		cseq, cchecksum, _ := b.nodeCommittedStatus(ctx, u.Owner, unitID)
		data := map[string]any{"unit_id": unitID, "last_seq": jsonUint(out["seq"]), "committed_seq": cseq, "checksum": out["checksum"], "committed_checksum": cchecksum, "epoch": u.OwnershipEpoch, "authority_epoch": u.OwnershipEpoch}
		b.addSnapshot("replica", data)
		return data, nil
	case "plugin":
		node := q.Node
		if node == "" {
			node = "node-A"
		}
		st, err := b.pluginState(ctx, node)
		if err != nil {
			return nil, err
		}
		data := pluginSnapshotData(st)
		b.addSnapshot("plugin", data)
		return data, nil
	case "route":
		var units []unitauthority.Unit
		if err := b.authCall(ctx, "list_units", map[string]any{}, &units); err != nil {
			return nil, err
		}
		for _, u := range units {
			var e map[string]any
			if err := b.authCall(ctx, "route_entry", map[string]any{"unit_id": u.UnitID}, &e); err == nil {
				b.addSnapshot("route", map[string]any{"unit_id": u.UnitID, "owner": e["owner_node"], "epoch": e["ownership_epoch"], "route_version": e["route_version"], "ready": e["ready"], "reason": e["reason"], "lease_id": e["lease_id"], "lease_expires_at_ms": routeLeaseExpiryMs(e)})
			}
		}
		return map[string]any{"scope": "route"}, nil
	default:
		return nil, fmt.Errorf("unknown snapshot scope %q", q.Scope)
	}
}

func routeLeaseExpiryMs(e map[string]any) int64 {
	if s, ok := e["lease_expires_at"].(string); ok {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t.UnixMilli()
		}
	}
	return 0
}

func (b *Bridge) isBlocked(op string) bool {
	return strings.HasPrefix(op, "entry_") || strings.HasPrefix(op, "legacy_") || op == "mode_probe"
}
