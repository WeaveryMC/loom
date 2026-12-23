package w8lab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func decodeParams[T any](req BridgeRequest) (T, error) {
	var out T
	if len(req.Params) == 0 || string(req.Params) == "null" {
		return out, nil
	}
	err := json.Unmarshal(req.Params, &out)
	return out, err
}

func (b *Bridge) dispatch(ctx context.Context, req BridgeRequest) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	switch req.Op {
	case "start_authority":
		return map[string]any{"started": true}, b.startAuthority(ctx, false)
	case "kill_authority":
		return nil, b.killAuthority(ctx, "op")
	case "restart_authority":
		return map[string]any{"restarted": true}, b.startAuthority(ctx, true)
	case "authority_status":
		var st map[string]any
		if err := b.authCall(ctx, "status", map[string]any{}, &st); err != nil {
			return nil, err
		}
		return st, nil
	case "start_node":
		q, err := decodeParams[struct {
			Node string `json:"node"`
		}](req)
		if err != nil {
			return nil, err
		}
		if q.Node == "" {
			q.Node = "node-A"
		}
		if q.Node != "node-A" && q.Node != "node-B" {
			return nil, errors.New("unknown lab node")
		}
		return map[string]any{"node": q.Node}, b.startNode(ctx, q.Node, false)
	case "kill_node":
		q, err := decodeParams[struct{ Node, Reason string }](req)
		if err != nil {
			return nil, err
		}
		return nil, b.killNode(ctx, q.Node, q.Reason)
	case "restart_node":
		q, err := decodeParams[struct {
			Node string `json:"node"`
		}](req)
		if err != nil {
			return nil, err
		}
		if q.Node == "" {
			q.Node = "node-A"
		}
		return map[string]any{"node": q.Node}, b.startNode(ctx, q.Node, true)
	case "node_status":
		q, err := decodeParams[struct {
			Node string `json:"node"`
		}](req)
		if err != nil {
			return nil, err
		}
		if q.Node == "" {
			q.Node = "node-A"
		}
		var st map[string]any
		if err := b.nodeCall(ctx, q.Node, "status", map[string]any{}, &st); err != nil {
			return nil, err
		}
		return st, nil
	case "start_vps":
		b.vpsStarted = true
		return map[string]any{"vps": "started", "mode": "lab_projection"}, nil
	case "start_entry":
		return b.startEntry(ctx)
	case "start_plugin_host":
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
		if err := b.nodeCall(ctx, q.Node, "plugin_start", map[string]any{}, &out); err != nil {
			return nil, err
		}
		return out, nil
	case "start_replica_observer":
		b.replicaObserver = true
		return map[string]any{"observer": "started", "node": "node-B"}, nil
	case "stop_all":
		return map[string]any{"stopped": true}, b.stopAll(ctx)
	case "shutdown":
		return map[string]any{"shutdown": true}, b.Close(ctx)
	case "create_unit":
		return b.opCreateUnit(ctx, req)
	case "activate_unit":
		return b.opActivateUnit(ctx, req)
	case "assign_owner":
		return nil, errors.New("BLOCKED:assign_owner requires an explicit W1 setup path")
	case "propose_unit":
		return b.opProposeUnit(ctx, req)
	case "list_units":
		var units []unitauthority.Unit
		if err := b.authCall(ctx, "list_units", map[string]any{}, &units); err != nil {
			return nil, err
		}
		return units, nil
	case "get_unit":
		q, err := decodeParams[struct {
			UnitID string `json:"unit_id"`
		}](req)
		if err != nil {
			return nil, err
		}
		u, err := b.getUnit(ctx, q.UnitID)
		return u, err
	case "get_owner":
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
		return map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "state": u.State}, nil
	case "get_lease":
		return b.opGetLease(ctx, req)
	case "get_region_fence":
		q, err := decodeParams[struct {
			World string
			X, Z  int
		}](req)
		if err != nil {
			return nil, err
		}
		var out map[string]any
		err = b.authCall(ctx, "get_region_fence", q, &out)
		return out, err
	case "get_high_water":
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
		return map[string]any{"unit_id": u.UnitID, "ownership_epoch": u.OwnershipEpoch, "high_water_epoch": u.HighWaterEpoch, "sealed_seq": u.SealedSeq, "sealed_checksum": u.SealedChecksum}, nil
	case "turn_follower":
		return b.opTurnFollower(ctx, req)
	case "get_h_manifest":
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
		return u.HManifest, nil
	case "get_h_baseline":
		return b.opHBaseline(ctx, req, false)
	case "tick":
		return b.opTick(ctx, req)
	case "write":
		return b.opWrite(ctx, req)
	case "save":
		return b.opSave(ctx, req)
	case "checkpoint":
		return b.opCheckpoint(ctx, req)
	case "player_join":
		return b.opPlayerJoin(ctx, req)
	case "player_acquire":
		return b.opPlayerJoin(ctx, req)
	case "player_bind_entity":
		return b.opBindEntity(ctx, req, true)
	case "session_acquire":
		return b.opPlayerJoin(ctx, req)
	case "session_bind_entity":
		return b.opBindEntity(ctx, req, true)
	case "entity_spawn":
		return b.opEntitySpawn(ctx, req)
	case "entity_move":
		return map[string]any{"moved": false, "note": "lab entity move is represented by ordered write/tick observations"}, nil
	case "entity_bind":
		return b.opBindEntity(ctx, req, false)
	case "request_reconnect":
		return b.opReconnect(ctx, req)
	case "get_session":
		q, err := decodeParams[struct{ Node, Player string }](req)
		if err != nil {
			return nil, err
		}
		var rec any
		err = b.authCall(ctx, "session_query", q, &rec)
		return rec, err
	case "get_entity":
		q, err := decodeParams[struct {
			UnitID string `json:"unit_id"`
			Entity string `json:"entity"`
		}](req)
		if err != nil {
			return nil, err
		}
		var out map[string]any
		err = b.authCall(ctx, "get_entity_fence", q, &out)
		return out, err
	case "lab_payload_create", "lab_payload_get", "lab_payload_restore":
		return b.opPayload(ctx, req)
	case "begin_transfer":
		return b.opBeginTransfer(ctx, req)
	case "join_transfer":
		return b.opJoinTransfer(ctx, req)
	case "activate_transfer":
		return b.opActivateTransfer(ctx, req)
	case "complete_transfer":
		return b.opCompleteTransfer(ctx, req)
	case "abort_transfer":
		return b.opAbortTransfer(ctx, req)
	case "force_takeover":
		return b.opForceTakeover(ctx, req)
	case "request_lease":
		return b.opRequestLease(ctx, req)
	case "renew_lease":
		return b.opRenewLease(ctx, req)
	case "expire_lease":
		return b.opExpireLease(ctx, req)
	case "wait_lease_expiry":
		return b.opWaitLeaseExpiry(ctx, req)
	case "get_transfer":
		q, err := decodeParams[struct {
			TransferID string `json:"transfer_id"`
		}](req)
		if err != nil {
			return nil, err
		}
		var out map[string]any
		err = b.authCall(ctx, "get_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID)}, &out)
		return out, err
	case "get_ledger":
		q, err := decodeParams[struct{ Kind, UUID, OpID string }](req)
		if err != nil {
			return nil, err
		}
		var out map[string]any
		err = b.authCall(ctx, "get_ledger", q, &out)
		return out, err
	case "follower_start":
		return b.opFollowerStart(ctx, req)
	case "follower_status":
		return b.opFollowerStatus(ctx, req)
	case "catch_up_status":
		return b.opFollowerStatus(ctx, req)
	case "replication_pause":
		return b.opReplicationPause(ctx, req, true)
	case "replication_resume":
		return b.opReplicationPause(ctx, req, false)
	case "report_checkpoint":
		q, err := decodeParams[struct {
			UnitID           string `json:"unit_id"`
			SealedSeq        uint64 `json:"sealed_seq"`
			Checksum, Source string
		}](req)
		if err != nil {
			return nil, err
		}
		return map[string]any{"unit_id": q.UnitID, "sealed_seq": q.SealedSeq, "checksum": q.Checksum, "source": q.Source}, nil
	case "checkpoint_get":
		return b.opCheckpointGet(ctx, req)
	case "wal_scan":
		return b.opWalScan(ctx, req)
	case "replica_read":
		return b.opReplicaRead(ctx, req)
	case "entry_join":
		return b.opEntry(ctx, req, false)
	case "entry_reconnect":
		return b.opEntry(ctx, req, true)
	case "legacy_grpc_probe":
		return b.opLegacyGRPCProbe(ctx, req)
	case "mode_probe":
		return b.opModeProbe(ctx, req)
	case "global_save":
		return b.opGlobalSave(ctx, req)
	case "global_readiness":
		return b.opGlobalReadiness(ctx, req)
	case "global_restore":
		return b.opGlobalRestore(ctx, req)
	case "plugin_register":
		return b.opPluginRegister(ctx, req)
	case "plugin_deliver":
		return b.opPluginDeliver(ctx, req)
	case "plugin_leader":
		return b.opPluginLeader(ctx, req)
	case "plugin_cluster_config":
		return b.opPluginConfig(ctx, req)
	case "h_read":
		return b.opHRead(ctx, req)
	case "boundary_probe":
		return b.opBoundaryProbe(ctx, req)
	case "fault":
		return b.opFault(ctx, req)
	case "snapshot":
		return b.opSnapshot(ctx, req)
	default:
		return nil, fmt.Errorf("unknown/unfrozen bridge op %q", req.Op)
	}
}

func (b *Bridge) ensureRunningNode(ctx context.Context, name string) error {
	if b.nodes[name] == nil || !b.nodes[name].Alive() {
		return fmt.Errorf("node %s is not running", name)
	}
	return nil
}

func (b *Bridge) ensureLease(ctx context.Context, unitID, owner string) (unitauthority.Lease, error) {
	var lease unitauthority.Lease
	err := b.authCall(ctx, "acquire_lease", map[string]any{"unit_id": unitID, "node": owner, "ttl_ms": b.opts.LeaseTTL.Milliseconds()}, &lease)
	if err != nil && strings.Contains(err.Error(), "already has an active lease") {
		var got map[string]any
		if e2 := b.authCall(ctx, "get_lease", map[string]any{"unit_id": unitID}, &got); e2 == nil {
			if got["owner"] == owner {
				lease = leaseFromMap(got)
				err = nil
			}
		}
	}
	return lease, err
}

func leaseFromMap(m map[string]any) unitauthority.Lease {
	out := unitauthority.Lease{}
	if s, ok := m["lease_id"].(string); ok {
		out.LeaseID = s
	}
	if s, ok := m["unit_id"].(string); ok {
		out.UnitID = s
	}
	if s, ok := m["owner"].(string); ok {
		out.Owner = s
	}
	if f, ok := m["epoch"].(float64); ok {
		out.Epoch = uint64(f)
	}
	if f, ok := m["expires_at_ms"].(float64); ok {
		out.ExpiresAt = time.UnixMilli(int64(f))
	}
	return out
}

func regionsAny(rs []unitauthority.Region) [][]int {
	out := make([][]int, 0, len(rs))
	for _, r := range rs {
		out = append(out, []int{r.X, r.Z})
	}
	return out
}
