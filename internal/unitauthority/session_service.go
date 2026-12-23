package unitauthority

import (
	"context"
	"sync"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

// PlayerSessionService is the W5 unitized facade: the full public
// PlayerSessionService API executed inside one authority transaction with
// unit ownership/lease/fence verification and no nested session transaction.
type PlayerSessionService struct {
	authority *Store
	mu        sync.Mutex
	closed    bool
}

// PlayerSessions returns the unitized public PlayerSessionService facade.
func (s *Store) PlayerSessions() *PlayerSessionService { return &PlayerSessionService{authority: s} }

// OpenPlayerSessionService opens a unitized authority-owned store and returns
// its facade. Authority.Close remains the only DB close point; after it the
// facade returns ErrNotReady. Legacy standalone DB open is session.Open and is
// not offered through this unitized facade.
func OpenPlayerSessionService(root string, seed []byte, opts Options) (*PlayerSessionService, error) {
	a, err := Open(root, seed, opts)
	if err != nil {
		return nil, err
	}
	if err := a.Recover(); err != nil {
		_ = a.Close()
		return nil, err
	}
	return a.PlayerSessions(), nil
}

// Open is rejected on the unitized facade; only authority-owned OpenAtDB (via
// Open/OpenPlayerSessionService) is a valid unitized constructor. Legacy
// callers must use session.Open on a standalone sessions.db.
func (svc *PlayerSessionService) Open(root string) error { return session.ErrUnitizedBypass }

// Close closes only this facade handle; it must never close the shared authority DB.
func (svc *PlayerSessionService) Close() error {
	svc.mu.Lock()
	svc.closed = true
	svc.mu.Unlock()
	return nil
}

// Authority returns the authority store that owns this unitized DB. Callers
// that opened via OpenPlayerSessionService must close this handle (not the
// facade) to release the DB.
func (svc *PlayerSessionService) Authority() *Store { return svc.authority }

// CloseAuthority explicitly closes the authority-owned DB; facade Close alone
// is intentionally a no-op handle close.
func (svc *PlayerSessionService) CloseAuthority() error {
	if svc.authority == nil {
		return nil
	}
	return svc.authority.Close()
}

func (svc *PlayerSessionService) isClosed() bool {
	svc.mu.Lock()
	defer svc.mu.Unlock()
	return svc.closed
}

// serviceUnitForCallTx resolves the caller's active unit containing the player
// (or, for a newly acquired player on a write, the unique active unit owned by
// the caller) and validates the unit's live authority lease/fences. In
// unitized mode a second unit-owned session write is impossible to authorize
// without this check.
func (s *Store) serviceUnitForCallTx(tx *bolt.Tx, node, player string, create, allowTarget bool) (Unit, error) {
	var found Unit
	hasFound := false
	memberships := 0
	if err := tx.Bucket(unitsBucket).ForEach(func(_, v []byte) error {
		var u Unit
		if err := jsonUnmarshal(v, &u); err != nil {
			return err
		}
		if containsMember(u.Players, player) {
			memberships++
			found = u
			hasFound = true
		}
		return nil
	}); err != nil {
		return Unit{}, err
	}
	if memberships > 1 {
		return Unit{}, ErrConflict
	}
	if hasFound && found.Owner == node && (found.State == StateActive || found.State == StateDraining) {
		if found.State == StateActive {
			if _, _, err := s.validateLeaseTx(tx, found.LeaseID, node); err != nil {
				return Unit{}, err
			}
		} else if err := s.validateDrainingLeaseTx(tx, found.LeaseID, node); err != nil {
			return Unit{}, err
		}
		return found, nil
	}
	if !hasFound && !create && !allowTarget {
		return Unit{}, ErrNotFound
	}
	if hasFound && !allowTarget {
		return Unit{}, ErrNotOwner
	}
	if true {
		var candidates []Unit
		if err := tx.Bucket(unitsBucket).ForEach(func(_, v []byte) error {
			var u Unit
			if err := jsonUnmarshal(v, &u); err != nil {
				return err
			}
			if u.State != StateActive || u.Owner != node || u.LeaseID == "" {
				return nil
			}
			if _, _, err := s.validateLeaseTx(tx, u.LeaseID, node); err != nil {
				return nil
			}
			candidates = append(candidates, u)
			return nil
		}); err != nil {
			return Unit{}, err
		}
		if len(candidates) != 1 {
			return Unit{}, ErrNotFound
		}
		found = candidates[0]
		if !hasFound && create {
			found.Players = addMember(found.Players, player)
			found.AuthorityVersion++
			if err := putUnit(tx, found); err != nil {
				return Unit{}, err
			}
		}
		if _, _, err := s.validateLeaseTx(tx, found.LeaseID, node); err != nil {
			return Unit{}, err
		}
		return found, nil
	}
	return Unit{}, ErrNotFound
}

func (svc *PlayerSessionService) run(ctx context.Context, writable bool, node, player string, fn func(context.Context) error) error {
	return svc.runEx(ctx, writable, node, player, false, fn)
}

func (svc *PlayerSessionService) runMove(ctx context.Context, node, player string, fn func(context.Context) error) error {
	s := svc.authority
	if s == nil {
		return ErrNotReady
	}
	if svc.isClosed() {
		return session.ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return err
	}
	return s.db.Update(func(tx *bolt.Tx) error {
		target, err := s.serviceUnitForCallTx(tx, node, player, true, true)
		if err != nil {
			return err
		}
		if err := fn(session.WithTx(ctx, tx)); err != nil {
			return err
		}
		return s.movePlayerMembershipTx(tx, target.UnitID, player)
	})
}

func (s *Store) movePlayerMembershipTx(tx *bolt.Tx, targetUnitID, player string) error {
	return tx.Bucket(unitsBucket).ForEach(func(k, v []byte) error {
		var u Unit
		if err := jsonUnmarshal(v, &u); err != nil {
			return err
		}
		want := u.UnitID == targetUnitID
		has := containsMember(u.Players, player)
		if want && !has {
			u.Players = addMember(u.Players, player)
			u.AuthorityVersion++
			return putUnit(tx, u)
		}
		if !want && has {
			u.Players = removeMember(u.Players, player)
			u.AuthorityVersion++
			return putUnit(tx, u)
		}
		return nil
	})
}

func (svc *PlayerSessionService) runEx(ctx context.Context, writable bool, node, player string, allowTarget bool, fn func(context.Context) error) error {
	s := svc.authority
	if s == nil {
		return ErrNotReady
	}
	if svc.isClosed() {
		return session.ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return err
	}
	if writable {
		return s.db.Update(func(tx *bolt.Tx) error {
			if _, err := s.serviceUnitForCallTx(tx, node, player, true, allowTarget); err != nil {
				return err
			}
			return fn(session.WithTx(ctx, tx))
		})
	}
	return s.db.View(func(tx *bolt.Tx) error {
		if _, err := s.serviceUnitForCallTx(tx, node, player, false, allowTarget); err != nil {
			return err
		}
		return fn(session.WithTx(ctx, tx))
	})
}

func (svc *PlayerSessionService) Query(ctx context.Context, nodeID, playerUUID string) (session.Record, error) {
	var out session.Record
	err := svc.run(ctx, false, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.Query(txctx, nodeID, playerUUID)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) Acquire(ctx context.Context, nodeID, playerUUID string) (session.Record, error) {
	var out session.Record
	err := svc.run(ctx, true, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.Acquire(txctx, nodeID, playerUUID)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) Begin(ctx context.Context, nodeID, playerUUID string, expectedEpoch uint64, targetNodeID, transferID string) (session.Record, error) {
	var out session.Record
	err := svc.run(ctx, true, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.Begin(txctx, nodeID, playerUUID, expectedEpoch, targetNodeID, transferID)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) Seal(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, snapshot []byte, checksum string) (session.Record, error) {
	var out session.Record
	err := svc.run(ctx, true, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.Seal(txctx, nodeID, playerUUID, transferID, expectedEpoch, snapshot, checksum)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) TargetReady(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (session.Record, error) {
	var out session.Record
	err := svc.runEx(ctx, true, nodeID, playerUUID, true, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.TargetReady(txctx, nodeID, playerUUID, transferID, expectedEpoch, checksum)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) Commit(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (session.Record, error) {
	var out session.Record
	err := svc.runEx(ctx, true, nodeID, playerUUID, true, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.Commit(txctx, nodeID, playerUUID, transferID, expectedEpoch, checksum)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) MarkTransferSent(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (session.Record, error) {
	var out session.Record
	err := svc.runEx(ctx, true, nodeID, playerUUID, true, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.MarkTransferSent(txctx, nodeID, playerUUID, transferID, expectedEpoch, checksum)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) PrepareJoin(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (session.Record, []byte, bool, error) {
	var out session.Record
	var snap []byte
	var exact bool
	err := svc.runEx(ctx, true, nodeID, playerUUID, true, func(txctx context.Context) error {
		var err error
		out, snap, exact, err = svc.authority.session.PrepareJoin(txctx, nodeID, playerUUID, transferID, expectedEpoch, checksum)
		return err
	})
	return out, snap, exact, err
}

func (svc *PlayerSessionService) PrepareJoinWithIntent(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string, transferredIntent bool) (session.Record, []byte, bool, error) {
	var out session.Record
	var snap []byte
	var exact bool
	err := svc.runEx(ctx, true, nodeID, playerUUID, true, func(txctx context.Context) error {
		var err error
		out, snap, exact, err = svc.authority.session.PrepareJoinWithIntent(txctx, nodeID, playerUUID, transferID, expectedEpoch, checksum, transferredIntent)
		return err
	})
	return out, snap, exact, err
}

func (svc *PlayerSessionService) JoinComplete(ctx context.Context, nodeID, playerUUID, transferID string, expectedEpoch uint64, checksum string) (session.Record, error) {
	var out session.Record
	err := svc.runEx(ctx, true, nodeID, playerUUID, true, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.JoinComplete(txctx, nodeID, playerUUID, transferID, expectedEpoch, checksum)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) PutPlayerData(ctx context.Context, nodeID, playerUUID string, sessionEpoch, expectedVersion uint64, snapshot []byte, checksum string, playerRegion region.ID) (session.PlayerDataRecord, error) {
	var out session.PlayerDataRecord
	err := svc.run(ctx, true, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.PutPlayerData(txctx, nodeID, playerUUID, sessionEpoch, expectedVersion, snapshot, checksum, playerRegion)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) GetPlayerData(ctx context.Context, nodeID, playerUUID string, sessionEpoch uint64) (session.PlayerDataRecord, []byte, error) {
	var out session.PlayerDataRecord
	var snap []byte
	err := svc.run(ctx, false, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, snap, err = svc.authority.session.GetPlayerData(txctx, nodeID, playerUUID, sessionEpoch)
		return err
	})
	return out, snap, err
}

func (svc *PlayerSessionService) GetPreviousPlayerData(ctx context.Context, nodeID, playerUUID string, sessionEpoch uint64) (session.PlayerDataRecord, []byte, error) {
	var out session.PlayerDataRecord
	var snap []byte
	err := svc.run(ctx, false, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, snap, err = svc.authority.session.GetPreviousPlayerData(txctx, nodeID, playerUUID, sessionEpoch)
		return err
	})
	return out, snap, err
}

func (svc *PlayerSessionService) QueryPlayerData(ctx context.Context, nodeID, playerUUID string) (session.PlayerDataQuery, error) {
	var out session.PlayerDataQuery
	err := svc.run(ctx, false, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.QueryPlayerData(txctx, nodeID, playerUUID)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) Takeover(ctx context.Context, nodeID, playerUUID string, expectedEpoch uint64, playerRegion region.ID, lease session.RegionLeasePrecondition) (session.Record, error) {
	var out session.Record
	err := svc.runMove(ctx, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.Takeover(txctx, nodeID, playerUUID, expectedEpoch, playerRegion, lease)
		return err
	})
	return out, err
}

func (svc *PlayerSessionService) Claim(ctx context.Context, nodeID, playerUUID string, playerRegion region.ID, lease session.RegionLeasePrecondition) (session.Record, error) {
	var out session.Record
	err := svc.runMove(ctx, nodeID, playerUUID, func(txctx context.Context) error {
		var err error
		out, err = svc.authority.session.Claim(txctx, nodeID, playerUUID, playerRegion, lease)
		return err
	})
	return out, err
}

func (s *Store) validateDrainingLeaseTx(tx *bolt.Tx, leaseID, node string) error {
	l, err := getLease(tx, leaseID)
	if err != nil {
		return err
	}
	if l.Revoked {
		return ErrLeaseRevoked
	}
	u, err := getUnit(tx, l.UnitID)
	if err != nil {
		return err
	}
	if u.State != StateDraining || l.Owner != node || l.Epoch != u.OwnershipEpoch || u.Owner != node || u.LeaseID != leaseID || u.HighWaterEpoch != l.Epoch {
		return ErrOldEpoch
	}
	claims, err := s.signer.Verify(l.Token, s.nowTime())
	if err != nil {
		return err
	}
	if claims.LeaseID != leaseID || claims.UnitID != u.UnitID || claims.OwnerNode != node || claims.OwnershipEpoch != u.OwnershipEpoch || claims.ExpiresAtMs != l.ExpiresAt.UnixMilli() || claims.AuthorityVersion != l.AuthorityVersion {
		return ErrTokenInvalid
	}
	if !s.nowTime().Before(l.ExpiresAt) || !s.nowTime().Add(s.safetyMargin).Before(l.ExpiresAt) {
		return ErrLeaseExpired
	}
	for _, r := range u.CoreRegions {
		f, err := getRegionFence(tx, u.World, r)
		if err != nil || f.UnitID != u.UnitID || f.Owner != node || f.OwnershipEpoch != u.OwnershipEpoch || f.HighWaterEpoch != u.HighWaterEpoch {
			return ErrOldEpoch
		}
	}
	return nil
}
