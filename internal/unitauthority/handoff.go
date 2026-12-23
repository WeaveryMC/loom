package unitauthority

import (
	bolt "go.etcd.io/bbolt"
)

const (
	HandoffKindPlayer = "player"
	HandoffKindEntity = "entity"
)

// HandoffRequest is the W5 cross-unit player/entity handoff intent. Source and
// target unit ownership/epoch must still match at Prepare and Commit; the
// handoff ledger and player/entity fences commit in one authority transaction.
type HandoffRequest struct {
	Kind                 string `json:"kind"`
	UUID                 string `json:"uuid"`
	SourceUnit           string `json:"source_unit"`
	TargetUnit           string `json:"target_unit"`
	SourceOwner          string `json:"source_owner"`
	TargetOwner          string `json:"target_owner"`
	SourceEpoch          uint64 `json:"source_epoch"`
	TargetEpoch          uint64 `json:"target_epoch"`
	ExpectedSessionEpoch uint64 `json:"expected_session_epoch,omitempty"`
	Checksum             string `json:"checksum,omitempty"`
}

func validateHandoffRequest(req HandoffRequest) error {
	if req.Kind != HandoffKindPlayer && req.Kind != HandoffKindEntity {
		return ErrInvalid
	}
	if req.UUID == "" || req.SourceUnit == "" || req.TargetUnit == "" || req.SourceUnit == req.TargetUnit || req.SourceOwner == "" || req.TargetOwner == "" || req.SourceEpoch == 0 || req.TargetEpoch == 0 {
		return ErrInvalid
	}
	if req.Kind == HandoffKindPlayer {
		if req.ExpectedSessionEpoch == 0 {
			return ErrInvalid
		}
		if err := validatePlayerUUID(req.UUID); err != nil {
			return err
		}
	}
	return nil
}

func validatePlayerUUID(uuid string) error {
	// session.ValidatePlayer is not exported; keep the same canonical UUID shape.
	if len(uuid) != 36 || uuid[8] != '-' || uuid[13] != '-' || uuid[18] != '-' || uuid[23] != '-' {
		return ErrInvalid
	}
	return nil
}

func (s *Store) handoffUnits(tx *bolt.Tx, req HandoffRequest) (Unit, Unit, error) {
	source, err := getUnit(tx, req.SourceUnit)
	if err != nil {
		return Unit{}, Unit{}, err
	}
	target, err := getUnit(tx, req.TargetUnit)
	if err != nil {
		return Unit{}, Unit{}, err
	}
	if source.State != StateActive || source.Owner != req.SourceOwner || source.OwnershipEpoch != req.SourceEpoch {
		return Unit{}, Unit{}, ErrOldEpoch
	}
	if target.State != StateActive || target.Owner != req.TargetOwner || target.OwnershipEpoch != req.TargetEpoch {
		return Unit{}, Unit{}, ErrOldEpoch
	}
	return source, target, nil
}

func containsMember(list []string, member string) bool {
	for _, v := range list {
		if v == member {
			return true
		}
	}
	return false
}

func removeMember(list []string, member string) []string {
	out := make([]string, 0, len(list))
	for _, v := range list {
		if v != member {
			out = append(out, v)
		}
	}
	return out
}
func addMember(list []string, member string) []string {
	for _, v := range list {
		if v == member {
			return list
		}
	}
	return append(list, member)
}

func (s *Store) PrepareHandoff(caller, opID string, req HandoffRequest) (LedgerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return LedgerRecord{}, err
	}
	if err := validateHandoffRequest(req); err != nil {
		return LedgerRecord{}, err
	}
	if caller != req.SourceOwner && caller != req.TargetOwner {
		return LedgerRecord{}, ErrNotOwner
	}
	var out LedgerRecord
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "PrepareHandoff", opID, req, &out, func() error {
			key := ledgerKey(req.Kind, req.UUID, opID)
			if _, err := getLedger(tx, key); err == nil {
				return ErrConflict
			} else if err != ErrNotFound {
				return err
			}
			if err := unresolvedHandoffForIdentityTx(tx, req.Kind, req.UUID); err != nil {
				return err
			}
			source, target, err := s.handoffUnits(tx, req)
			if err != nil {
				return err
			}
			switch req.Kind {
			case HandoffKindPlayer:
				if !containsMember(source.Players, req.UUID) || containsMember(target.Players, req.UUID) {
					return ErrConflict
				}
			case HandoffKindEntity:
				if !containsMember(source.Entities, req.UUID) || containsMember(target.Entities, req.UUID) {
					return ErrConflict
				}
			}
			switch req.Kind {
			case HandoffKindPlayer:
				if _, err := s.session.HandoffPrepareTx(tx, req.UUID, req.SourceOwner, req.TargetOwner, opID, req.ExpectedSessionEpoch); err != nil {
					return err
				}
			case HandoffKindEntity:
				e, err := getEntity(tx, req.SourceUnit, req.UUID)
				if err != nil {
					return err
				}
				if e.Owner != req.SourceOwner || e.Epoch != req.SourceEpoch || e.State != "ACTIVE" {
					return ErrOldEpoch
				}
				if _, err := getEntity(tx, req.TargetUnit, req.UUID); err == nil {
					return ErrConflict
				} else if err != ErrNotFound {
					return err
				}
				e.State = "FENCING"
				e.Version++
				if err := putEntity(tx, e); err != nil {
					return err
				}
			}
			source.AuthorityVersion++
			if err := putUnit(tx, source); err != nil {
				return err
			}
			out = LedgerRecord{Kind: req.Kind, UUID: req.UUID, OpID: opID, SourceUnit: req.SourceUnit, SourceOwner: req.SourceOwner, SourceEpoch: req.SourceEpoch,
				TargetUnit: req.TargetUnit, TargetOwner: req.TargetOwner, TargetEpoch: req.TargetEpoch, State: LedgerPrepared, Checksum: req.Checksum, Version: 1, ExpectedSessionEpoch: req.ExpectedSessionEpoch}
			return putLedger(tx, out)
		})
		return err
	})
	return out, err
}

func (s *Store) CommitHandoff(caller, opID, kind, uuid string, expectedVersion uint64) (LedgerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return LedgerRecord{}, err
	}
	if (kind != HandoffKindPlayer && kind != HandoffKindEntity) || uuid == "" || opID == "" || expectedVersion == 0 {
		return LedgerRecord{}, ErrInvalid
	}
	var out LedgerRecord
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "CommitHandoff", opID, map[string]any{"kind": kind, "uuid": uuid, "expected_version": expectedVersion}, &out, func() error {
			l, err := getLedger(tx, ledgerKey(kind, uuid, opID))
			if err != nil {
				return err
			}
			if l.State != LedgerPrepared || l.Version != expectedVersion {
				return ErrConflict
			}
			if caller != l.SourceOwner && caller != l.TargetOwner {
				return ErrNotOwner
			}
			req := HandoffRequest{Kind: l.Kind, UUID: l.UUID, SourceUnit: l.SourceUnit, TargetUnit: l.TargetUnit, SourceOwner: l.SourceOwner, TargetOwner: l.TargetOwner, SourceEpoch: l.SourceEpoch, TargetEpoch: l.TargetEpoch, ExpectedSessionEpoch: l.ExpectedSessionEpoch}
			source, target, err := s.handoffUnits(tx, req)
			if err != nil {
				return err
			}
			if l.Kind == HandoffKindPlayer && (!containsMember(source.Players, l.UUID) || containsMember(target.Players, l.UUID)) {
				return ErrConflict
			}
			if l.Kind == HandoffKindEntity && (!containsMember(source.Entities, l.UUID) || containsMember(target.Entities, l.UUID)) {
				return ErrConflict
			}
			switch l.Kind {
			case HandoffKindPlayer:
				if _, err := s.session.HandoffCommitTx(tx, l.UUID, l.SourceOwner, l.TargetOwner, l.OpID, l.ExpectedSessionEpoch); err != nil {
					return err
				}
				source.Players = removeMember(source.Players, l.UUID)
				target.Players = addMember(target.Players, l.UUID)
			case HandoffKindEntity:
				e, err := getEntity(tx, l.SourceUnit, l.UUID)
				if err != nil {
					return err
				}
				if e.Owner != l.SourceOwner || e.Epoch != l.SourceEpoch || e.State != "FENCING" {
					return ErrOldEpoch
				}
				if _, err := getEntity(tx, l.TargetUnit, l.UUID); err == nil {
					return ErrConflict
				} else if err != ErrNotFound {
					return err
				}
				if err := tx.Bucket(entitiesBucket).Delete(entityKey(l.SourceUnit, l.UUID)); err != nil {
					return err
				}
				e.UnitID = l.TargetUnit
				e.Owner = l.TargetOwner
				e.Epoch = l.TargetEpoch
				e.State = "ACTIVE"
				e.Version++
				if err := putEntity(tx, e); err != nil {
					return err
				}
				source.Entities = removeMember(source.Entities, l.UUID)
				target.Entities = addMember(target.Entities, l.UUID)
			}
			source.AuthorityVersion++
			target.AuthorityVersion++
			if err := putUnit(tx, source); err != nil {
				return err
			}
			if err := putUnit(tx, target); err != nil {
				return err
			}
			l.State = LedgerCommitted
			l.Version++
			out = l
			return putLedger(tx, l)
		})
		return err
	})
	return out, err
}

func (s *Store) AckHandoff(caller, opID, kind, uuid string, expectedVersion uint64) (LedgerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return LedgerRecord{}, err
	}
	if (kind != HandoffKindPlayer && kind != HandoffKindEntity) || uuid == "" || opID == "" || expectedVersion == 0 {
		return LedgerRecord{}, ErrInvalid
	}
	var out LedgerRecord
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "AckHandoff", opID, map[string]any{"kind": kind, "uuid": uuid, "expected_version": expectedVersion}, &out, func() error {
			l, err := getLedger(tx, ledgerKey(kind, uuid, opID))
			if err != nil {
				return err
			}
			if l.State != LedgerCommitted || l.Version != expectedVersion {
				return ErrConflict
			}
			if caller != l.TargetOwner {
				return ErrNotOwner
			}
			target, err := getUnit(tx, l.TargetUnit)
			if err != nil {
				return err
			}
			if target.State != StateActive || target.Owner != l.TargetOwner || target.OwnershipEpoch != l.TargetEpoch {
				return ErrOldEpoch
			}
			l.State = LedgerAcked
			l.Version++
			target.AuthorityVersion++
			if err := putUnit(tx, target); err != nil {
				return err
			}
			out = l
			return putLedger(tx, l)
		})
		return err
	})
	return out, err
}

func (s *Store) AbortHandoff(caller, opID, kind, uuid string, expectedVersion uint64) (LedgerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return LedgerRecord{}, err
	}
	if (kind != HandoffKindPlayer && kind != HandoffKindEntity) || uuid == "" || opID == "" || expectedVersion == 0 {
		return LedgerRecord{}, ErrInvalid
	}
	var out LedgerRecord
	err := s.db.Update(func(tx *bolt.Tx) error {
		_, err := withIdem(tx, caller, "AbortHandoff", opID, map[string]any{"kind": kind, "uuid": uuid, "expected_version": expectedVersion}, &out, func() error {
			l, err := getLedger(tx, ledgerKey(kind, uuid, opID))
			if err != nil {
				return err
			}
			if l.State != LedgerPrepared || l.Version != expectedVersion {
				return ErrConflict
			}
			if caller != l.SourceOwner {
				return ErrNotOwner
			}
			source, err := getUnit(tx, l.SourceUnit)
			if err != nil {
				return err
			}
			if source.State != StateActive || source.Owner != l.SourceOwner || source.OwnershipEpoch != l.SourceEpoch {
				return ErrOldEpoch
			}
			switch l.Kind {
			case HandoffKindPlayer:
				if _, err := s.session.HandoffAbortTx(tx, l.UUID, l.SourceOwner, l.TargetOwner, l.OpID, l.ExpectedSessionEpoch); err != nil {
					return err
				}
			case HandoffKindEntity:
				e, err := getEntity(tx, l.SourceUnit, l.UUID)
				if err != nil {
					return err
				}
				if e.Owner != l.SourceOwner || e.Epoch != l.SourceEpoch || e.State != "FENCING" {
					return ErrOldEpoch
				}
				e.State = "ACTIVE"
				e.Version++
				if err := putEntity(tx, e); err != nil {
					return err
				}
			}
			source.AuthorityVersion++
			if err := putUnit(tx, source); err != nil {
				return err
			}
			l.State = LedgerAborted
			l.Version++
			out = l
			return putLedger(tx, l)
		})
		return err
	})
	return out, err
}

func (s *Store) GetHandoff(kind, uuid, opID string) (LedgerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return LedgerRecord{}, err
	}
	var out LedgerRecord
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		out, err = getLedger(tx, ledgerKey(kind, uuid, opID))
		return err
	})
	return out, err
}

func (s *Store) GetEntityFence(unitID, entityID string) (EntityFence, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return EntityFence{}, err
	}
	var out EntityFence
	err := s.db.View(func(tx *bolt.Tx) error { var err error; out, err = getEntity(tx, unitID, entityID); return err })
	return out, err
}

// unresolvedHandoffForUnitTx rejects a second unit transfer while any W5
// player/entity handoff ledger touching the unit is still PREPARED.
func unresolvedHandoffForUnitTx(tx *bolt.Tx, unitID string) error {
	return tx.Bucket(ledgerBucket).ForEach(func(_, v []byte) error {
		var lr LedgerRecord
		if err := jsonUnmarshal(v, &lr); err != nil {
			return err
		}
		if lr.State == LedgerPrepared && (lr.SourceUnit == unitID || lr.TargetUnit == unitID) {
			return ErrUnresolvedHandoff
		}
		return nil
	})
}

func unresolvedEntityHandoffTx(tx *bolt.Tx, unitID, entityID string) error {
	return tx.Bucket(ledgerBucket).ForEach(func(_, v []byte) error {
		var lr LedgerRecord
		if err := jsonUnmarshal(v, &lr); err != nil {
			return err
		}
		if lr.State == LedgerPrepared && lr.Kind == HandoffKindEntity && lr.UUID == entityID && lr.TargetUnit == unitID {
			return ErrUnresolvedHandoff
		}
		return nil
	})
}

func entityExistsElsewhereTx(tx *bolt.Tx, unitID, entityID string) error {
	var found bool
	if err := tx.Bucket(entitiesBucket).ForEach(func(k, v []byte) error {
		var ef EntityFence
		if err := jsonUnmarshal(v, &ef); err != nil {
			return err
		}
		if ef.EntityID == entityID && ef.UnitID != unitID && (ef.State == "ACTIVE" || ef.State == "FENCING" || ef.State == "PREPARED") {
			found = true
		}
		return nil
	}); err != nil {
		return err
	}
	if found {
		return ErrConflict
	}
	return nil
}

func unresolvedHandoffForIdentityTx(tx *bolt.Tx, kind, uuid string) error {
	return tx.Bucket(ledgerBucket).ForEach(func(_, v []byte) error {
		var lr LedgerRecord
		if err := jsonUnmarshal(v, &lr); err != nil {
			return err
		}
		if lr.State == LedgerPrepared && lr.Kind == kind && lr.UUID == uuid {
			return ErrConflict
		}
		return nil
	})
}
