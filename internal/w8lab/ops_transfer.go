package w8lab

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
)

func (b *Bridge) nodeCommittedStatus(ctx context.Context, node, unit string) (uint64, string, error) {
	var st map[string]any
	if err := b.nodeCall(ctx, node, "unit_status", map[string]any{"unit_id": unit}, &st); err != nil {
		return 0, "", err
	}
	cs, _ := st["checksum"].(string)
	return jsonUint(st["committed_seq"]), cs, nil
}

func (b *Bridge) opBeginTransfer(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		TransferID string `json:"transfer_id"`
		Unit       string `json:"unit"`
		Source     string `json:"source"`
		Target     string `json:"target"`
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
	if q.Source == "" {
		q.Source = u.Owner
	}
	wireID := transferWireID(q.TransferID)
	if q.Source != u.Owner {
		b.emit(q.Source, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "reason": "source is not current owner"})
		return map[string]any{"accepted": false}, nil
	}
	if u.SealedSeq == 0 {
		seq, checksum, err := b.nodeCommittedStatus(ctx, q.Source, u.UnitID)
		if err != nil {
			return nil, err
		}
		if seq == 0 || checksum == "" {
			b.emit(q.Source, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "reason": "no committed boundary"})
			return map[string]any{"accepted": false}, nil
		}
		var sealed unitauthority.Unit
		if err := b.authCall(ctx, "seal_boundary", map[string]any{"unit_id": u.UnitID, "caller": q.Source, "epoch": u.OwnershipEpoch, "seq": seq, "checksum": checksum}, &sealed); err != nil {
			return nil, err
		}
		u = sealed
	}
	var tr map[string]any
	err = b.authCall(ctx, "prepare_transfer", map[string]any{"transfer_id": wireID, "unit_id": u.UnitID, "source": q.Source, "target": q.Target, "expected_epoch": u.OwnershipEpoch, "sealed_seq": u.SealedSeq, "sealed_checksum": u.SealedChecksum, "caller": q.Source}, &tr)
	if err != nil {
		b.emit(q.Source, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "source": q.Source, "target": q.Target, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit("authority", "TRANSFER_PREPARED", map[string]any{"transfer_id": q.TransferID, "unit_id": u.UnitID, "source": q.Source, "target": q.Target})
	b.emitAuthoritySnapshot(ctx)
	return tr, nil
}

func (b *Bridge) opJoinTransfer(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		TransferID string `json:"transfer_id"`
		Unit       string `json:"unit"`
		Target     string `json:"target"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	var tr map[string]any
	if err := b.authCall(ctx, "get_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID)}, &tr); err != nil {
		return nil, err
	}
	if q.Target == "" {
		q.Target, _ = tr["target"].(string)
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	if err := b.catchUpFollower(ctx, u, q.Target); err != nil {
		b.emit(q.Target, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "target": q.Target, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	if data, err := b.followerSnapshotData(ctx, u, q.Target); err == nil {
		b.addSnapshot("follower", data)
	}
	var fs map[string]any
	if err := b.nodeCall(ctx, q.Target, "follower_status", map[string]any{"unit": u.UnitID}, &fs); err != nil {
		return nil, err
	}
	seq := jsonUint(fs["last_seq"])
	checksum, _ := fs["checksum"].(string)
	if seq < u.SealedSeq || checksum != u.SealedChecksum {
		b.emit(q.Target, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "target": q.Target, "reason": "target did not reach sealed boundary"})
		return map[string]any{"accepted": false, "reason": "target did not reach sealed boundary"}, nil
	}
	if err := b.authCall(ctx, "join_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID), "target": q.Target, "caught_up_seq": seq, "checksum": checksum, "caller": q.Target}, &tr); err != nil {
		b.emit(q.Target, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "target": q.Target, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit(q.Target, "TRANSFER_JOINED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "target": q.Target})
	b.emitAuthoritySnapshot(ctx)
	return tr, nil
}

func (b *Bridge) opActivateTransfer(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		TransferID string `json:"transfer_id"`
		Unit       string `json:"unit"`
		Target     string `json:"target"`
	}](req)
	if err != nil {
		return nil, err
	}
	var tr map[string]any
	if err := b.authCall(ctx, "get_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID)}, &tr); err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit, _ = tr["unit_id"].(string)
	}
	if q.Target == "" {
		q.Target, _ = tr["target"].(string)
	}
	var u unitauthority.Unit
	err = b.authCall(ctx, "activate_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID), "target": q.Target, "caller": q.Target}, &u)
	if err != nil {
		b.emit(q.Target, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": q.Unit, "target": q.Target, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit(q.Target, "TRANSFER_ACTIVATED", map[string]any{"transfer_id": q.TransferID, "unit_id": u.UnitID, "target": q.Target})
	b.emit("authority", "UNIT_OWNER", map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "state": u.State})
	if lease, err := b.ensureLease(ctx, u.UnitID, u.Owner); err == nil {
		b.leaseExpiry[u.UnitID] = lease.ExpiresAt.UnixMilli()
		b.emit("authority", "LEASE_GRANT", map[string]any{"unit_id": u.UnitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()})
	}
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": u.UnitID, "owner": u.Owner, "epoch": u.OwnershipEpoch}, nil
}

func (b *Bridge) opCompleteTransfer(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		TransferID string `json:"transfer_id"`
	}](req)
	if err != nil {
		return nil, err
	}
	var tr map[string]any
	if err := b.authCall(ctx, "get_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID)}, &tr); err != nil {
		return nil, err
	}
	unitID, _ := tr["unit_id"].(string)
	target, _ := tr["target"].(string)
	var u unitauthority.Unit
	if err := b.authCall(ctx, "complete_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID), "caller": target}, &u); err != nil {
		b.emit(target, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": unitID, "target": target, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit(target, "TRANSFER_COMPLETED", map[string]any{"transfer_id": q.TransferID, "unit_id": unitID})
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": unitID, "owner": u.Owner, "epoch": u.OwnershipEpoch}, nil
}

func (b *Bridge) opAbortTransfer(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		TransferID string `json:"transfer_id"`
		Unit       string `json:"unit"`
	}](req)
	if err != nil {
		return nil, err
	}
	var tr map[string]any
	if err := b.authCall(ctx, "get_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID)}, &tr); err != nil {
		return nil, err
	}
	unitID, _ := tr["unit_id"].(string)
	target, _ := tr["target"].(string)
	var u unitauthority.Unit
	if err := b.authCall(ctx, "abort_transfer", map[string]any{"transfer_id": transferWireID(q.TransferID), "caller": target}, &u); err != nil {
		b.emit(target, "TRANSFER_REJECTED", map[string]any{"transfer_id": q.TransferID, "unit_id": unitID, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit("authority", "TRANSFER_ABORTED", map[string]any{"transfer_id": q.TransferID, "unit_id": unitID})
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": unitID}, nil
}

func (b *Bridge) opForceTakeover(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit, Target  string
		ExpectedEpoch uint64 `json:"expected_epoch"`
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
	reject := func(reason string) (any, error) {
		b.emit(q.Target, "FORCE_REJECTED", map[string]any{"unit_id": u.UnitID, "target": q.Target, "reason": reason})
		return map[string]any{"accepted": false, "unit_id": u.UnitID, "reason": reason}, nil
	}
	if b.faults["F06"] {
		return reject("required boundary not met")
	}
	if b.faults["F04"] {
		return reject("target catch-up paused")
	}
	if u.Owner == q.Target {
		return reject("target already owns unit")
	}
	if q.ExpectedEpoch != 0 && q.ExpectedEpoch != u.OwnershipEpoch {
		return reject("expected epoch is stale")
	}
	if u.LeaseID == "" {
		return reject("no lease to expire")
	}
	now := time.Now().UTC()
	if now.Before(u.LeaseExpiresAt.Add(b.opts.LeaseMargin)) {
		return reject("lease not expired")
	}
	if u.SealedSeq == 0 || u.SealedChecksum == "" {
		return reject("required boundary not sealed")
	}
	var fs map[string]any
	if err := b.nodeCall(ctx, q.Target, "follower_status", map[string]any{"unit": u.UnitID}, &fs); err != nil {
		// Start/catch up follower at force time only when no pause fault is active.
		if err := b.catchUpFollower(ctx, u, q.Target); err != nil {
			return reject("target follower unavailable: " + err.Error())
		}
		if err := b.nodeCall(ctx, q.Target, "follower_status", map[string]any{"unit": u.UnitID}, &fs); err != nil {
			return reject("target follower unavailable")
		}
	}
	if data, err := b.followerSnapshotData(ctx, u, q.Target); err == nil {
		b.addSnapshot("follower", data)
	}
	b.emitAuthoritySnapshot(ctx)
	seq := jsonUint(fs["last_seq"])
	checksum, _ := fs["checksum"].(string)
	b.emit(q.Target, "FORCE_ATTEMPT", map[string]any{"unit_id": u.UnitID, "target": q.Target, "epoch": u.OwnershipEpoch})
	var taken unitauthority.Unit
	err = b.authCall(ctx, "force_takeover", map[string]any{"unit_id": u.UnitID, "target": q.Target, "expected_epoch": u.OwnershipEpoch, "required_seq": u.SealedSeq, "required_checksum": u.SealedChecksum, "target_caught_up_seq": seq, "target_caught_up_checksum": checksum}, &taken)
	if err != nil {
		return reject(err.Error())
	}
	b.emit(q.Target, "FORCE_COMMITTED", map[string]any{"unit_id": u.UnitID, "target": q.Target, "epoch": taken.OwnershipEpoch})
	b.emit("authority", "UNIT_OWNER", map[string]any{"unit_id": taken.UnitID, "owner": taken.Owner, "epoch": taken.OwnershipEpoch, "state": taken.State})
	if lease, err := b.ensureLease(ctx, taken.UnitID, taken.Owner); err == nil {
		b.leaseExpiry[taken.UnitID] = lease.ExpiresAt.UnixMilli()
		b.emit("authority", "LEASE_GRANT", map[string]any{"unit_id": taken.UnitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()})
	}
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": taken.UnitID, "owner": taken.Owner, "epoch": taken.OwnershipEpoch}, nil
}

func (b *Bridge) opRequestLease(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Unit, Owner, Node string }](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	owner := q.Owner
	if owner == "" {
		owner = q.Node
	}
	if owner == "" {
		owner = u.Owner
	}
	lease, err := b.ensureLease(ctx, u.UnitID, owner)
	if err != nil {
		b.emit(owner, "LEASE_GRANT", map[string]any{"unit_id": u.UnitID, "owner": owner, "epoch": u.OwnershipEpoch, "lease_id": "", "expires_at_ms": 0, "reason": err.Error()})
		return map[string]any{"accepted": false, "reason": err.Error()}, nil
	}
	b.emit(owner, "LEASE_GRANT", map[string]any{"unit_id": u.UnitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()})
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": u.UnitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()}, nil
}

func (b *Bridge) opRenewLease(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit      string `json:"unit"`
		TTLMeters int64  `json:"ttl_ms"`
	}](req)
	if err != nil {
		return nil, err
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	if u.LeaseID == "" {
		return nil, errors.New("no lease to renew")
	}
	var lease unitauthority.Lease
	if err := b.authCall(ctx, "renew_lease", map[string]any{"lease_id": u.LeaseID, "node": u.Owner, "ttl_ms": b.opts.LeaseTTL.Milliseconds()}, &lease); err != nil {
		return nil, err
	}
	b.emit(u.Owner, "LEASE_RENEW", map[string]any{"unit_id": u.UnitID, "owner": lease.Owner, "epoch": lease.Epoch, "lease_id": lease.LeaseID, "expires_at_ms": lease.ExpiresAt.UnixMilli()})
	b.emitAuthoritySnapshot(ctx)
	return lease, nil
}

func (b *Bridge) opExpireLease(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Unit, UnitID string }](req)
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
	if u.LeaseID == "" {
		return map[string]any{"unit_id": u.UnitID, "lease_id": ""}, nil
	}
	var lease unitauthority.Lease
	if err := b.authCall(ctx, "revoke_lease", map[string]any{"lease_id": u.LeaseID}, &lease); err != nil {
		return nil, err
	}
	b.emit("authority", "LEASE_EXPIRE", map[string]any{"unit_id": u.UnitID, "lease_id": u.LeaseID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "expires_at_ms": 0})
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": u.UnitID, "lease_id": u.LeaseID}, nil
}

func (b *Bridge) opWaitLeaseExpiry(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit string `json:"unit"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		if ts, ok := b.leaseExpiry[q.Unit]; ok {
			deadline := time.UnixMilli(ts).Add(b.opts.LeaseMargin)
			if wait := time.Until(deadline); wait > 0 {
				timer := time.NewTimer(wait)
				select {
				case <-ctx.Done():
					timer.Stop()
					return nil, ctx.Err()
				case <-timer.C:
				}
			}
			b.emit("authority", "LEASE_EXPIRE", map[string]any{"unit_id": q.Unit, "lease_id": "", "owner": "", "epoch": 0, "expires_at_ms": ts})
			return map[string]any{"unit_id": q.Unit, "expires_at_ms": ts}, nil
		}
		return nil, err
	}
	if u.LeaseID == "" {
		return nil, errors.New("unit has no lease")
	}
	deadline := u.LeaseExpiresAt.Add(b.opts.LeaseMargin)
	if wait := time.Until(deadline); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	b.emit("authority", "LEASE_EXPIRE", map[string]any{"unit_id": u.UnitID, "lease_id": u.LeaseID, "owner": u.Owner, "epoch": u.OwnershipEpoch, "expires_at_ms": u.LeaseExpiresAt.UnixMilli()})
	b.emitAuthoritySnapshot(ctx)
	return map[string]any{"unit_id": u.UnitID, "lease_id": u.LeaseID, "expires_at_ms": u.LeaseExpiresAt.UnixMilli()}, nil
}

func (b *Bridge) opFollowerStart(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct {
		Unit             string `json:"unit"`
		Node             string `json:"node"`
		Epoch            uint64 `json:"epoch"`
		AuthorityVersion uint64 `json:"authority_version"`
	}](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	if q.Node == "" {
		q.Node = "node-B"
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	if q.Epoch == 0 {
		q.Epoch = u.OwnershipEpoch
	}
	if q.AuthorityVersion == 0 {
		q.AuthorityVersion = u.AuthorityVersion
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "follower_start", map[string]any{"unit": q.Unit, "epoch": q.Epoch, "authority_version": q.AuthorityVersion}, &out); err != nil {
		return nil, err
	}
	if data, err := b.followerSnapshotData(ctx, u, q.Node); err == nil {
		b.addSnapshot("follower", data)
	}
	return out, nil
}

func (b *Bridge) opFollowerStatus(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Unit, Node string }](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	if q.Node == "" {
		q.Node = "node-B"
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "follower_status", map[string]any{"unit": q.Unit}, &out); err != nil {
		return nil, err
	}
	if data, err := b.followerSnapshotData(ctx, u, q.Node); err == nil {
		b.addSnapshot("follower", data)
	}
	return out, nil
}

func (b *Bridge) opReplicationPause(ctx context.Context, req BridgeRequest, pause bool) (any, error) {
	q, err := decodeParams[struct{ Unit, Node string }](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	if q.Node == "" {
		q.Node = "node-B"
	}
	op := "replication_resume"
	if pause {
		op = "replication_pause"
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, op, map[string]any{"unit": q.Unit}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (b *Bridge) opCheckpointGet(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Unit, Node string }](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	if q.Node == "" {
		q.Node = "node-A"
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "unit_status", map[string]any{"unit_id": q.Unit}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (b *Bridge) opWalScan(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Unit, Node string }](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	if q.Node == "" {
		q.Node = "node-A"
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "wal_scan", map[string]any{"unit": q.Unit}, &out); err != nil {
		return nil, err
	}
	return out, nil
}

func (b *Bridge) opReplicaRead(ctx context.Context, req BridgeRequest) (any, error) {
	q, err := decodeParams[struct{ Unit, Node string }](req)
	if err != nil {
		return nil, err
	}
	if q.Unit == "" {
		q.Unit = "U1"
	}
	if q.Node == "" {
		q.Node = "node-B"
	}
	u, err := b.getUnit(ctx, q.Unit)
	if err != nil {
		return nil, err
	}
	if b.faults["F05"] {
		b.emit("replica", "REPLICA_REJECT", map[string]any{"unit_id": q.Unit, "accepted": false, "reason": "replica gap or checksum fault"})
		return map[string]any{"accepted": false}, nil
	}
	if b.faults["F04"] {
		b.emit("replica", "REPLICA_REJECT", map[string]any{"unit_id": q.Unit, "accepted": false, "reason": "replica catch-up paused"})
		return map[string]any{"accepted": false}, nil
	}
	var delta map[string]any
	if err := b.nodeCall(ctx, u.Owner, "delta", map[string]any{"unit": q.Unit, "after_seq": 0}, &delta); err != nil {
		b.emit("replica", "REPLICA_REJECT", map[string]any{"unit_id": q.Unit, "accepted": false, "reason": err.Error()})
		return map[string]any{"accepted": false}, nil
	}
	av := deltaAuthorityVersion(delta)
	if av == 0 {
		av = u.AuthorityVersion
	}
	if err := b.nodeCall(ctx, q.Node, "replica_apply", map[string]any{"unit": q.Unit, "epoch": u.OwnershipEpoch, "authority_version": av, "delta": delta}, nil); err != nil {
		b.emit("replica", "REPLICA_REJECT", map[string]any{"unit_id": q.Unit, "accepted": false, "reason": err.Error()})
		return map[string]any{"accepted": false}, nil
	}
	var out map[string]any
	if err := b.nodeCall(ctx, q.Node, "replica_read", map[string]any{"unit": q.Unit, "from_seq": 0}, &out); err != nil {
		b.emit("replica", "REPLICA_REJECT", map[string]any{"unit_id": q.Unit, "accepted": false, "reason": err.Error()})
		return map[string]any{"accepted": false}, nil
	}
	cseq, cchecksum, err := b.nodeCommittedStatus(ctx, u.Owner, q.Unit)
	if err != nil {
		return nil, err
	}
	data := map[string]any{"unit_id": q.Unit, "last_seq": jsonUint(out["seq"]), "committed_seq": cseq, "checksum": out["checksum"], "committed_checksum": cchecksum, "epoch": u.OwnershipEpoch, "authority_epoch": u.OwnershipEpoch}
	b.addSnapshot("replica", data)
	b.emit("replica", "REPLICA_READ", map[string]any{"unit_id": q.Unit, "accepted": true, "data_seq": data["last_seq"], "checksum": data["checksum"]})
	return map[string]any{"accepted": true, "unit_id": q.Unit, "seq": data["last_seq"], "checksum": data["checksum"]}, nil
}

func fmtInt(v any) string { return fmt.Sprint(v) }
