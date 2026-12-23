package unitauthority

import (
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

func regionSet(regions []Region) map[Region]bool {
	out := make(map[Region]bool, len(regions))
	for _, r := range regions {
		out[r] = true
	}
	return out
}

func overlaps(a, b map[Region]bool) bool {
	for r := range a {
		if b[r] {
			return true
		}
	}
	return false
}

func validatePlan(p UnitPlan) error {
	if p.UnitID == "" || p.World == "" || p.Owner == "" || p.Shape != "1x1" {
		return ErrInvalid
	}
	if len(p.CoreRegions) != 1 || len(p.HaloRegions) != 9 {
		return ErrInvalid
	}
	core := p.CoreRegions[0]
	halo := regionSet(p.HaloRegions)
	if len(halo) != 9 || !halo[core] {
		return ErrInvalid
	}
	for _, r := range p.HaloRegions {
		if r.X < core.X-1 || r.X > core.X+1 || r.Z < core.Z-1 || r.Z > core.Z+1 {
			return ErrInvalid
		}
	}
	if len(halo)-1 != 8 {
		return ErrInvalid
	}
	if p.HBaseline.Source == "" || p.HBaseline.Checksum == "" || p.HBaseline.SnapshotRef == "" || p.HBaseline.MaxStaleness <= 0 {
		return ErrInvalid
	}
	return nil
}

func unitAll(unit Unit) map[Region]bool {
	out := map[Region]bool{}
	for _, r := range unit.CoreRegions {
		out[r] = true
	}
	for _, r := range unit.HaloRegions {
		out[r] = true
	}
	return out
}

func (s *Store) CreateUnit(caller, opID string, p UnitPlan) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		replay, err := withIdem(tx, caller, "CreateUnit", opID, p, &out, func() error {
			if err := validatePlan(p); err != nil {
				return err
			}
			if _, err := getUnit(tx, p.UnitID); err == nil {
				return ErrAlreadyExists
			} else if err != ErrNotFound {
				return err
			}
			planned := unitAll(Unit{CoreRegions: p.CoreRegions, HaloRegions: p.HaloRegions})
			if err := tx.Bucket(unitsBucket).ForEach(func(_, v []byte) error {
				var other Unit
				if err := jsonUnmarshal(v, &other); err != nil {
					return err
				}
				if overlaps(planned, unitAll(other)) {
					return ErrOverlap
				}
				return nil
			}); err != nil {
				return err
			}
			hb := p.HBaseline
			if hb.AcquiredAt.IsZero() {
				hb.AcquiredAt = s.nowTime()
			}
			out = Unit{UnitID: p.UnitID, World: p.World, Shape: p.Shape, CoreRegions: p.CoreRegions, HaloRegions: p.HaloRegions,
				Owner: p.Owner, OwnershipEpoch: 0, PlacementGeneration: p.PlacementGeneration, State: StatePlanned,
				HighWaterEpoch: 0, AuthorityVersion: 1, Players: append([]string(nil), p.Players...), Entities: append([]string(nil), p.Entities...), HBaseline: hb}
			return putUnit(tx, out)
		})
		_ = replay
		return err
	})
	return out, err
}

func (s *Store) BootstrapUnit(caller, opID, unitID, owner string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	if owner == "" {
		return Unit{}, ErrInvalid
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "BootstrapUnit", opID, map[string]any{"unit_id": unitID, "owner": owner}, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.State != StatePlanned {
				return ErrConflict
			}
			u.Owner = owner
			u.OwnershipEpoch = 1
			u.HighWaterEpoch = 1
			u.State = StateActive
			u.AuthorityVersion++
			m, err := generateHManifestForWorld(u, u.HBaseline, s.worldID, s.nowTime())
			if err != nil {
				return err
			}
			u.HManifest = &m
			out = u
			if err := setCoreRegionFences(tx, u, owner, 1, 1); err != nil {
				return err
			}
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) AcquirePlayer(caller, opID, unitID, node, player string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "AcquirePlayer", opID, map[string]any{"unit_id": unitID, "node": node, "player": player}, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.State != StateActive || u.Owner != node {
				return ErrNotOwner
			}
			if _, err := s.session.AcquireTx(tx, node, player); err != nil {
				return err
			}
			found := false
			for _, p := range u.Players {
				if p == player {
					found = true
				}
			}
			if !found {
				u.Players = append(u.Players, player)
				u.AuthorityVersion++
				if err := putUnit(tx, u); err != nil {
					return err
				}
			}
			out = u
			return nil
		})
		return err
	})
	return out, err
}

func (s *Store) BindEntity(caller, opID, unitID, node, entityID string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "BindEntity", opID, map[string]any{"unit_id": unitID, "node": node, "entity": entityID}, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.State != StateActive || u.Owner != node {
				return ErrNotOwner
			}
			if err := unresolvedEntityHandoffTx(tx, unitID, entityID); err != nil {
				return err
			}
			if err := entityExistsElsewhereTx(tx, unitID, entityID); err != nil {
				return err
			}
			found := false
			for _, e := range u.Entities {
				if e == entityID {
					found = true
				}
			}
			if !found {
				u.Entities = append(u.Entities, entityID)
				u.AuthorityVersion++
			}
			ef := EntityFence{UnitID: unitID, EntityID: entityID, Owner: node, Epoch: u.OwnershipEpoch, State: "ACTIVE", Version: 1}
			if existing, err := getEntity(tx, unitID, entityID); err == nil {
				ef.Version = existing.Version + 1
				ef.Epoch = existing.Epoch
				ef.Owner = existing.Owner
				ef.State = existing.State
			}
			if err := putEntity(tx, ef); err != nil {
				return err
			}
			out = u
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) AcquireUnitLease(caller, opID, unitID, node string, ttl time.Duration) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Lease{}, err
	}
	if ttl <= 0 {
		ttl = s.leaseTTL
	}
	if ttl > 5*time.Minute {
		return Lease{}, ErrInvalid
	}
	var out Lease
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "AcquireUnitLease", opID, map[string]any{"unit_id": unitID, "node": node, "ttl_ns": int64(ttl)}, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.State != StateActive || u.Owner != node {
				return ErrNotOwner
			}
			if u.LeaseID != "" {
				if old, err := getLease(tx, u.LeaseID); err == nil && !old.Revoked && s.nowTime().Before(old.ExpiresAt) {
					return ErrLeaseHeld
				}
			}
			leaseID, err := newLeaseID(u.UnitID, u.OwnershipEpoch)
			if err != nil {
				return err
			}
			issued := s.nowTime()
			expiry := issued.Add(ttl)
			claims := TokenClaims{FormatVersion: 1, LeaseID: leaseID, UnitID: u.UnitID, OwnerNode: node, OwnershipEpoch: u.OwnershipEpoch,
				IssuedAtMs: issued.UnixMilli(), ExpiresAtMs: expiry.UnixMilli(), TTLMs: ttl.Milliseconds(), AuthorityVersion: u.AuthorityVersion + 1}
			token, err := s.signer.Sign(claims)
			if err != nil {
				return err
			}
			out = Lease{LeaseID: leaseID, UnitID: u.UnitID, Owner: node, Epoch: u.OwnershipEpoch, IssuedAt: issued, ExpiresAt: expiry,
				KeyID: s.signer.CurrentKeyID(), Token: token, AuthorityVersion: u.AuthorityVersion + 1}
			u.LeaseID = leaseID
			u.LeaseExpiresAt = expiry
			u.AuthorityVersion++
			if err := putLease(tx, out); err != nil {
				return err
			}
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) RenewUnitLease(caller, opID, leaseID, node string, ttl time.Duration) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Lease{}, err
	}
	if ttl <= 0 {
		ttl = s.leaseTTL
	}
	if ttl > 5*time.Minute {
		return Lease{}, ErrInvalid
	}
	var out Lease
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "RenewUnitLease", opID, map[string]any{"lease_id": leaseID, "node": node, "ttl_ns": int64(ttl)}, &out, func() error {
			l, err := getLease(tx, leaseID)
			if err != nil {
				return err
			}
			if l.Revoked {
				return ErrLeaseRevoked
			}
			if l.Owner != node {
				return ErrNotOwner
			}
			if !s.nowTime().Before(l.ExpiresAt) {
				return ErrLeaseExpired
			}
			u, err := getUnit(tx, l.UnitID)
			if err != nil {
				return err
			}
			if u.State != StateActive || u.Owner != node || u.OwnershipEpoch != l.Epoch || u.LeaseID != leaseID {
				return ErrOldEpoch
			}
			expiry := s.nowTime().Add(ttl)
			claims := TokenClaims{FormatVersion: 1, LeaseID: leaseID, UnitID: u.UnitID, OwnerNode: node, OwnershipEpoch: u.OwnershipEpoch,
				IssuedAtMs: s.nowTime().UnixMilli(), ExpiresAtMs: expiry.UnixMilli(), TTLMs: ttl.Milliseconds(), AuthorityVersion: u.AuthorityVersion + 1}
			token, err := s.signer.Sign(claims)
			if err != nil {
				return err
			}
			l.ExpiresAt = expiry
			l.Token = token
			l.KeyID = s.signer.CurrentKeyID()
			l.AuthorityVersion = u.AuthorityVersion + 1
			u.LeaseExpiresAt = expiry
			u.AuthorityVersion++
			out = l
			if err := putLease(tx, l); err != nil {
				return err
			}
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) ReleaseUnitLease(caller, opID, leaseID, node string) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Lease{}, err
	}
	var out Lease
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "ReleaseUnitLease", opID, map[string]any{"lease_id": leaseID, "node": node}, &out, func() error {
			l, err := getLease(tx, leaseID)
			if err != nil {
				return err
			}
			if l.Owner != node {
				return ErrNotOwner
			}
			l.Revoked = true
			if u, err := getUnit(tx, l.UnitID); err == nil {
				if u.LeaseID == leaseID {
					u.LeaseID = ""
					u.LeaseExpiresAt = time.Time{}
					u.AuthorityVersion++
					if err := putUnit(tx, u); err != nil {
						return err
					}
				}
			}
			out = l
			return putLease(tx, l)
		})
		return err
	})
	return out, err
}

func (s *Store) RevokeUnitLease(caller, opID, leaseID string) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Lease{}, err
	}
	var out Lease
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "RevokeUnitLease", opID, map[string]any{"lease_id": leaseID}, &out, func() error {
			l, err := getLease(tx, leaseID)
			if err != nil {
				return err
			}
			l.Revoked = true
			if u, err := getUnit(tx, l.UnitID); err == nil {
				if u.LeaseID == leaseID {
					u.LeaseID = ""
					u.LeaseExpiresAt = time.Time{}
					u.AuthorityVersion++
					if err := putUnit(tx, u); err != nil {
						return err
					}
				}
			}
			out = l
			return putLease(tx, l)
		})
		return err
	})
	return out, err
}

// validateLeaseTx validates lease/token/unit/fence bindings in one caller tx.
// It never opens a second transaction; all ownership/epoch/high-water checks
// use the same snapshot as lease revocation/expiry checks.
func (s *Store) validateLeaseTx(tx *bolt.Tx, leaseID, node string) (Lease, Unit, error) {
	l, err := getLease(tx, leaseID)
	if err != nil {
		return Lease{}, Unit{}, err
	}
	if l.Revoked {
		return Lease{}, Unit{}, ErrLeaseRevoked
	}
	u, err := getUnit(tx, l.UnitID)
	if err != nil {
		return Lease{}, Unit{}, err
	}
	if l.Owner != node || l.Epoch != u.OwnershipEpoch || u.Owner != node || u.State != StateActive || u.LeaseID != leaseID || u.HighWaterEpoch != l.Epoch {
		return Lease{}, Unit{}, ErrOldEpoch
	}
	claims, err := s.signer.Verify(l.Token, s.nowTime())
	if err != nil {
		return Lease{}, Unit{}, err
	}
	if claims.LeaseID != leaseID || claims.UnitID != u.UnitID || claims.OwnerNode != node || claims.OwnershipEpoch != u.OwnershipEpoch ||
		claims.ExpiresAtMs != l.ExpiresAt.UnixMilli() || claims.AuthorityVersion != l.AuthorityVersion {
		return Lease{}, Unit{}, ErrTokenInvalid
	}
	if !s.nowTime().Before(l.ExpiresAt) || !s.nowTime().Add(s.safetyMargin).Before(l.ExpiresAt) {
		return Lease{}, Unit{}, ErrLeaseExpired
	}
	for _, r := range u.CoreRegions {
		f, err := getRegionFence(tx, u.World, r)
		if err != nil || f.UnitID != u.UnitID || f.Owner != node || f.OwnershipEpoch != u.OwnershipEpoch || f.HighWaterEpoch != u.HighWaterEpoch {
			return Lease{}, Unit{}, ErrOldEpoch
		}
	}
	return l, u, nil
}

// ValidateLease verifies the authority-issued token, expiry, revocation,
// owner/epoch and unit current lease binding in one read transaction.
func (s *Store) ValidateLease(leaseID, node string) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Lease{}, err
	}
	var out Lease
	err := s.db.View(func(tx *bolt.Tx) error {
		l, _, err := s.validateLeaseTx(tx, leaseID, node)
		if err != nil {
			return err
		}
		out = l
		return nil
	})
	return out, err
}

// AuthorizeUnitWrite is the boundary write check (not a per-tick RPC). It runs
// as a single write transaction so lease revocation/ownership changes cannot
// race between the lease and unit/fence checks, and it requires the lease to
// belong to the requested unit (same-owner U1/U2 leases are not fungible).
func (s *Store) AuthorizeUnitWrite(unitID, node string, epoch uint64, leaseID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		l, u, err := s.validateLeaseTx(tx, leaseID, node)
		if err != nil {
			return err
		}
		if l.UnitID != unitID || u.UnitID != unitID {
			return ErrOldEpoch
		}
		if u.State != StateActive || u.Owner != node || u.OwnershipEpoch != epoch || u.HighWaterEpoch != epoch || l.Epoch != epoch {
			return ErrOldEpoch
		}
		for _, r := range u.CoreRegions {
			f, err := getRegionFence(tx, u.World, r)
			if err != nil || f.UnitID != u.UnitID || f.Owner != node || f.OwnershipEpoch != epoch || f.HighWaterEpoch != epoch {
				return ErrOldEpoch
			}
		}
		return nil
	})
}

func (s *Store) SealUnitBoundary(caller, opID, unitID string, epoch, seq uint64, checksum string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	if checksum == "" {
		return Unit{}, ErrInvalid
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "SealUnitBoundary", opID, map[string]any{"unit_id": unitID, "epoch": epoch, "seq": seq, "checksum": checksum}, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.State != StateActive && u.State != StateDraining {
				return ErrConflict
			}
			if epoch != 0 && u.OwnershipEpoch != epoch {
				return ErrOldEpoch
			}
			u.SealedSeq = seq
			u.SealedChecksum = checksum
			u.AuthorityVersion++
			out = u
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) PrepareUnitTransfer(caller, opID, transferID, unitID, source, target string, expectedEpoch, sealedSeq uint64, sealedChecksum string) (Transfer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Transfer{}, err
	}
	if transferID == "" || source == "" || target == "" || source == target || sealedSeq == 0 || sealedChecksum == "" {
		return Transfer{}, ErrInvalid
	}
	var out Transfer
	err := s.db.Update(func(tx *bolt.Tx) error {
		req := map[string]any{"transfer_id": transferID, "unit_id": unitID, "source": source, "target": target, "expected_epoch": expectedEpoch, "sealed_seq": sealedSeq, "sealed_checksum": sealedChecksum}
		_, err := withIdem(tx, caller, "PrepareUnitTransfer", opID, req, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.State != StateActive || u.Owner != source || u.OwnershipEpoch != expectedEpoch {
				return ErrNotOwner
			}
			if u.TransferID != "" {
				return ErrConflict
			}
			if _, err := getTransfer(tx, transferID); err == nil {
				return ErrConflict
			} else if err != ErrNotFound {
				return err
			}
			if err := unresolvedHandoffForUnitTx(tx, unitID); err != nil {
				return err
			}
			tr := Transfer{TransferID: transferID, UnitID: unitID, Source: source, Target: target, SourceEpoch: expectedEpoch, TargetEpoch: expectedEpoch + 1,
				Phase: TransferPrepared, SealedSeq: sealedSeq, SealedChecksum: sealedChecksum, AuthorityVersion: u.AuthorityVersion + 1}
			for _, player := range u.Players {
				rec, ok, err := s.session.GetTx(tx, player)
				if err != nil {
					return err
				}
				if !ok || rec.State != session.Active || rec.OwnerNodeID != source {
					return ErrConflict
				}
				if _, err := s.session.BeginTransferTx(tx, source, player, rec.SessionEpoch, target, transferID); err != nil {
					return err
				}
				lr := LedgerRecord{Kind: "player", UUID: player, OpID: transferID, SourceUnit: unitID, SourceOwner: source, SourceEpoch: expectedEpoch,
					TargetUnit: unitID, TargetOwner: target, TargetEpoch: expectedEpoch + 1, State: LedgerPrepared}
				if err := putLedger(tx, lr); err != nil {
					return err
				}
			}
			for _, entityID := range u.Entities {
				lr := LedgerRecord{Kind: "entity", UUID: entityID, OpID: transferID, SourceUnit: unitID, SourceOwner: source, SourceEpoch: expectedEpoch,
					TargetUnit: unitID, TargetOwner: target, TargetEpoch: expectedEpoch + 1, State: LedgerPrepared}
				if err := putLedger(tx, lr); err != nil {
					return err
				}
				ef, err := getEntity(tx, unitID, entityID)
				if err == ErrNotFound {
					ef = EntityFence{UnitID: unitID, EntityID: entityID, Owner: source, Epoch: u.OwnershipEpoch, State: "ACTIVE", Version: 1}
				} else if err != nil {
					return err
				}
				ef.Owner = source
				ef.Epoch = u.OwnershipEpoch
				ef.State = "PREPARED"
				ef.Version++
				if err := putEntity(tx, ef); err != nil {
					return err
				}
			}
			u.State = StateDraining
			u.TransferID = transferID
			u.SealedSeq = sealedSeq
			u.SealedChecksum = sealedChecksum
			u.AuthorityVersion++
			out = tr
			if err := putTransfer(tx, tr); err != nil {
				return err
			}
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) JoinUnitTransfer(caller, opID, transferID, target string, caughtUpSeq uint64, checksum string) (Transfer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Transfer{}, err
	}
	var out Transfer
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "JoinUnitTransfer", opID, map[string]any{"transfer_id": transferID, "target": target, "caught_up_seq": caughtUpSeq, "checksum": checksum}, &out, func() error {
			tr, err := getTransfer(tx, transferID)
			if err != nil {
				return err
			}
			if tr.Target != target {
				return ErrNotOwner
			}
			if tr.Phase != TransferPrepared {
				if tr.Phase == TransferJoined && tr.TargetCaughtUpSeq == caughtUpSeq && tr.TargetCaughtUpChecksum == checksum {
					out = tr
					return nil
				}
				return ErrTransferPhase
			}
			if caughtUpSeq < tr.SealedSeq || checksum != tr.SealedChecksum {
				return ErrTargetNotJoined
			}
			tr.Phase = TransferJoined
			tr.TargetCaughtUpSeq = caughtUpSeq
			tr.TargetCaughtUpChecksum = checksum
			tr.AuthorityVersion++
			out = tr
			return putTransfer(tx, tr)
		})
		return err
	})
	return out, err
}

func (s *Store) ActivateUnitTransfer(caller, opID, transferID, target string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "ActivateUnitTransfer", opID, map[string]any{"transfer_id": transferID, "target": target}, &out, func() error {
			tr, err := getTransfer(tx, transferID)
			if err != nil {
				return err
			}
			if tr.Phase != TransferJoined {
				return ErrTransferPhase
			}
			if tr.Target != target {
				return ErrNotOwner
			}
			if tr.TargetCaughtUpSeq < tr.SealedSeq || tr.TargetCaughtUpChecksum != tr.SealedChecksum {
				return ErrTargetNotJoined
			}
			u, err := getUnit(tx, tr.UnitID)
			if err != nil {
				return err
			}
			if u.State != StateDraining || u.Owner != tr.Source || u.OwnershipEpoch != tr.SourceEpoch || u.TransferID != transferID {
				return ErrOldEpoch
			}
			newEpoch := u.OwnershipEpoch + 1
			for _, player := range u.Players {
				rec, ok, err := s.session.GetTx(tx, player)
				if err != nil {
					return err
				}
				if !ok {
					return ErrNotFound
				}
				// W5: a sealed session may not activate until the target loaded the payload
				// (TARGET_READY/COMMITTED); legacy sealing sessions keep W1 behavior.
				if rec.State == session.Sealed {
					return ErrTargetNotJoined
				}
				if rec.State != session.Sealing && rec.State != session.TargetReady && rec.State != session.Committed {
					return ErrConflict
				}
				if _, err := s.session.ActivateOwnerTx(tx, player, tr.Source, target, transferID, rec.SessionEpoch); err != nil {
					return err
				}
				if s.faultAfterSession {
					return ErrInjected
				}
				lr, err := getLedger(tx, ledgerKey("player", player, transferID))
				if err != nil {
					return err
				}
				if lr.State != LedgerPrepared {
					return ErrConflict
				}
				lr.State = LedgerCommitted
				lr.TargetEpoch = newEpoch
				lr.Version++
				if err := putLedger(tx, lr); err != nil {
					return err
				}
			}
			for _, entityID := range u.Entities {
				lr, err := getLedger(tx, ledgerKey("entity", entityID, transferID))
				if err != nil {
					return err
				}
				if lr.State != LedgerPrepared {
					return ErrConflict
				}
				lr.State = LedgerCommitted
				lr.TargetEpoch = newEpoch
				lr.Version++
				if err := putLedger(tx, lr); err != nil {
					return err
				}
				ef, err := getEntity(tx, u.UnitID, entityID)
				if err != nil {
					return err
				}
				ef.Owner = target
				ef.Epoch = newEpoch
				ef.State = "ACTIVE"
				ef.Version++
				if err := putEntity(tx, ef); err != nil {
					return err
				}
			}
			if u.LeaseID != "" {
				if old, err := getLease(tx, u.LeaseID); err == nil {
					old.Revoked = true
					if err := putLease(tx, old); err != nil {
						return err
					}
				}
			}
			u.Owner = target
			u.OwnershipEpoch = newEpoch
			u.HighWaterEpoch = newEpoch
			u.State = StateActive
			u.LeaseID = ""
			u.LeaseExpiresAt = time.Time{}
			u.TransferID = ""
			u.AuthorityVersion++
			if err := setCoreRegionFences(tx, u, target, newEpoch, newEpoch); err != nil {
				return err
			}
			tr.Phase = TransferActivated
			tr.TargetEpoch = newEpoch
			tr.AuthorityVersion++
			out = u
			if err := putTransfer(tx, tr); err != nil {
				return err
			}
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) CompleteUnitTransfer(caller, opID, transferID string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "CompleteUnitTransfer", opID, map[string]any{"transfer_id": transferID}, &out, func() error {
			tr, err := getTransfer(tx, transferID)
			if err != nil {
				return err
			}
			if tr.Phase != TransferActivated {
				return ErrTransferPhase
			}
			u, err := getUnit(tx, tr.UnitID)
			if err != nil {
				return err
			}
			if u.Owner != tr.Target || u.OwnershipEpoch != tr.TargetEpoch {
				return ErrOldEpoch
			}
			for _, player := range u.Players {
				lr, err := getLedger(tx, ledgerKey("player", player, transferID))
				if err != nil {
					return err
				}
				if lr.State == LedgerCommitted {
					lr.State = LedgerAcked
					lr.Version++
					if err := putLedger(tx, lr); err != nil {
						return err
					}
				}
			}
			for _, entityID := range u.Entities {
				lr, err := getLedger(tx, ledgerKey("entity", entityID, transferID))
				if err != nil {
					return err
				}
				if lr.State == LedgerCommitted {
					lr.State = LedgerAcked
					lr.Version++
					if err := putLedger(tx, lr); err != nil {
						return err
					}
				}
			}
			tr.Phase = TransferCompleted
			tr.AuthorityVersion++
			u.AuthorityVersion++
			out = u
			if err := putTransfer(tx, tr); err != nil {
				return err
			}
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) AbortUnitTransfer(caller, opID, transferID string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "AbortUnitTransfer", opID, map[string]any{"transfer_id": transferID}, &out, func() error {
			tr, err := getTransfer(tx, transferID)
			if err != nil {
				return err
			}
			if tr.Phase != TransferPrepared && tr.Phase != TransferJoined {
				return ErrTransferPhase
			}
			u, err := getUnit(tx, tr.UnitID)
			if err != nil {
				return err
			}
			if u.State != StateDraining || u.Owner != tr.Source || u.OwnershipEpoch != tr.SourceEpoch || u.TransferID != transferID {
				return ErrOldEpoch
			}
			for _, player := range u.Players {
				rec, ok, err := s.session.GetTx(tx, player)
				if err != nil {
					return err
				}
				if !ok {
					return ErrNotFound
				}
				if _, err := s.session.AbortTransferTx(tx, player, tr.Source, tr.Target, transferID, rec.SessionEpoch); err != nil {
					return err
				}
				lr, err := getLedger(tx, ledgerKey("player", player, transferID))
				if err == nil && lr.State == LedgerPrepared {
					lr.State = LedgerAborted
					lr.Version++
					if err := putLedger(tx, lr); err != nil {
						return err
					}
				} else if err != nil && err != ErrNotFound {
					return err
				}
			}
			for _, entityID := range u.Entities {
				if lr, err := getLedger(tx, ledgerKey("entity", entityID, transferID)); err == nil && lr.State == LedgerPrepared {
					lr.State = LedgerAborted
					lr.Version++
					if err := putLedger(tx, lr); err != nil {
						return err
					}
				} else if err != nil && err != ErrNotFound {
					return err
				}
				if ef, err := getEntity(tx, u.UnitID, entityID); err == nil {
					ef.Owner = tr.Source
					ef.Epoch = u.OwnershipEpoch
					ef.State = "ACTIVE"
					ef.Version++
					if err := putEntity(tx, ef); err != nil {
						return err
					}
				} else if err != ErrNotFound {
					return err
				}
			}
			tr.Phase = TransferAborted
			tr.AuthorityVersion++
			u.State = StateActive
			u.TransferID = ""
			u.AuthorityVersion++
			if err := setCoreRegionFences(tx, u, tr.Source, u.OwnershipEpoch, u.HighWaterEpoch); err != nil {
				return err
			}
			out = u
			if err := putTransfer(tx, tr); err != nil {
				return err
			}
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}

func (s *Store) ForceTakeover(caller, opID, unitID, target string, expectedEpoch, requiredSeq uint64, requiredChecksum string, targetCaughtUpSeq uint64, targetCaughtUpChecksum string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	if target == "" || requiredSeq == 0 || requiredChecksum == "" {
		return Unit{}, ErrInvalid
	}
	var out Unit
	err := s.db.Update(func(tx *bolt.Tx) error {
		req := map[string]any{"unit_id": unitID, "target": target, "expected_epoch": expectedEpoch, "required_seq": requiredSeq, "required_checksum": requiredChecksum, "caught_up_seq": targetCaughtUpSeq, "caught_up_checksum": targetCaughtUpChecksum}
		_, err := withIdem(tx, caller, "ForceTakeover", opID, req, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.TransferID != "" {
				return ErrUnresolvedHandoff
			}
			if u.Owner == target {
				return ErrConflict
			}
			if u.OwnershipEpoch != expectedEpoch {
				return ErrOldEpoch
			}
			if err := tx.Bucket(ledgerBucket).ForEach(func(_, v []byte) error {
				var lr LedgerRecord
				if err := jsonUnmarshal(v, &lr); err != nil {
					return err
				}
				if (lr.SourceUnit == unitID || lr.TargetUnit == unitID) && lr.State == LedgerPrepared {
					return ErrUnresolvedHandoff
				}
				return nil
			}); err != nil {
				return err
			}
			if u.LeaseID == "" {
				return ErrLeaseExpired
			}
			oldLease, err := getLease(tx, u.LeaseID)
			if err != nil {
				return err
			}
			if !oldLease.Revoked && s.nowTime().Before(oldLease.ExpiresAt.Add(s.safetyMargin)) {
				return ErrLeaseHeld
			}
			if requiredSeq > 0 && requiredSeq < u.SealedSeq {
				return ErrRequiredBoundary
			}
			if requiredChecksum != u.SealedChecksum {
				return ErrRequiredBoundary
			}
			if targetCaughtUpSeq < requiredSeq || targetCaughtUpChecksum != requiredChecksum {
				return ErrRequiredBoundary
			}
			newEpoch := u.OwnershipEpoch + 1
			source := u.Owner
			oldLease.Revoked = true
			if err := putLease(tx, oldLease); err != nil {
				return err
			}
			for _, player := range u.Players {
				rec, ok, err := s.session.GetTx(tx, player)
				if err != nil {
					return err
				}
				if !ok {
					return ErrNotFound
				}
				if _, err := s.session.ForceTakeoverTx(tx, player, source, target, rec.SessionEpoch); err != nil {
					return err
				}
				if s.faultAfterSession {
					return ErrInjected
				}
				lr := LedgerRecord{Kind: "player", UUID: player, OpID: fmt.Sprintf("force:%s:e%d", unitID, newEpoch), SourceUnit: unitID, SourceOwner: source, SourceEpoch: expectedEpoch,
					TargetUnit: unitID, TargetOwner: target, TargetEpoch: newEpoch, State: LedgerCommitted, Version: 1}
				if err := putLedger(tx, lr); err != nil {
					return err
				}
			}
			for _, entityID := range u.Entities {
				lr := LedgerRecord{Kind: "entity", UUID: entityID, OpID: fmt.Sprintf("force:%s:e%d", unitID, newEpoch), SourceUnit: unitID, SourceOwner: source, SourceEpoch: expectedEpoch,
					TargetUnit: unitID, TargetOwner: target, TargetEpoch: newEpoch, State: LedgerCommitted, Version: 1}
				if err := putLedger(tx, lr); err != nil {
					return err
				}
				ef, err := getEntity(tx, unitID, entityID)
				if err != nil {
					return err
				}
				ef.Owner = target
				ef.Epoch = newEpoch
				ef.State = "ACTIVE"
				ef.Version++
				if err := putEntity(tx, ef); err != nil {
					return err
				}
			}
			u.Owner = target
			u.OwnershipEpoch = newEpoch
			u.HighWaterEpoch = newEpoch
			u.State = StateActive
			u.LeaseID = ""
			u.LeaseExpiresAt = time.Time{}
			u.TransferID = ""
			u.AuthorityVersion++
			if err := setCoreRegionFences(tx, u, target, newEpoch, newEpoch); err != nil {
				return err
			}
			out = u
			return putUnit(tx, u)
		})
		return err
	})
	return out, err
}
