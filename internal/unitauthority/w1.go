package unitauthority

import (
	"errors"
	"sort"

	bolt "go.etcd.io/bbolt"
)

// W1 stable read APIs for W2/W5 projections; they never expose private keys.
func (s *Store) GetUnit(unitID string) (Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Unit{}, err
	}
	var u Unit
	err := s.db.View(func(tx *bolt.Tx) error { var err error; u, err = getUnit(tx, unitID); return err })
	return u, err
}

func (s *Store) ListUnits() ([]Unit, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return nil, err
	}
	var out []Unit
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(unitsBucket).ForEach(func(_, v []byte) error {
			var u Unit
			if err := jsonUnmarshal(v, &u); err != nil {
				return err
			}
			out = append(out, u)
			return nil
		})
	})
	sort.Slice(out, func(i, j int) bool { return out[i].UnitID < out[j].UnitID })
	return out, err
}

func (s *Store) GetTransfer(transferID string) (Transfer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Transfer{}, err
	}
	var tr Transfer
	err := s.db.View(func(tx *bolt.Tx) error { var err error; tr, err = getTransfer(tx, transferID); return err })
	return tr, err
}

func (s *Store) GetLedger(kind, uuid, opID string) (LedgerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return LedgerRecord{}, err
	}
	var lr LedgerRecord
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		lr, err = getLedger(tx, ledgerKey(kind, uuid, opID))
		return err
	})
	return lr, err
}

func (s *Store) GetRegionFence(world string, r Region) (RegionFence, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return RegionFence{}, err
	}
	var f RegionFence
	err := s.db.View(func(tx *bolt.Tx) error { var err error; f, err = getRegionFence(tx, world, r); return err })
	return f, err
}

// GetKeyset returns the public AuthorityKeySet (no private material).
func (s *Store) GetKeyset() AuthorityKeySet {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.signer.KeySet()
}

func setCoreRegionFences(tx *bolt.Tx, u Unit, owner string, epoch, highWater uint64) error {
	for _, r := range u.CoreRegions {
		f, err := getRegionFence(tx, u.World, r)
		if err == ErrNotFound {
			f = RegionFence{UnitID: u.UnitID, World: u.World, Region: r, AuthorityVersion: 1}
		} else if err != nil {
			return err
		} else {
			if f.UnitID != "" && f.UnitID != u.UnitID {
				return ErrConflict
			}
			f.AuthorityVersion++
		}
		f.UnitID = u.UnitID
		f.World = u.World
		f.Region = r
		f.Owner = owner
		f.OwnershipEpoch = epoch
		f.HighWaterEpoch = highWater
		f.AuthorityVersion = u.AuthorityVersion
		if err := putRegionFence(tx, f); err != nil {
			return err
		}
	}
	return nil
}

// W0/W1 stable error codes; errors remain Go sentinel values for errors.Is.
func ErrorCode(err error) string {
	switch {
	case err == nil:
		return "OK"
	case errors.Is(err, ErrNotReady):
		return "UNAVAILABLE"
	case errors.Is(err, ErrNotFound):
		return "NOT_FOUND"
	case errors.Is(err, ErrIdempotencyConflict):
		return "IDEMPOTENCY_CONFLICT"
	case errors.Is(err, ErrOverlap), errors.Is(err, ErrHOutOfRange):
		return "OUT_OF_RANGE"
	case errors.Is(err, ErrNotOwner), errors.Is(err, ErrLeaseRevoked), errors.Is(err, ErrTokenInvalid), errors.Is(err, ErrHWriteDenied):
		return "PERMISSION_DENIED"
	case errors.Is(err, ErrInvalid), errors.Is(err, ErrHUnavailable), errors.Is(err, ErrHExpired), errors.Is(err, ErrHEpoch):
		return "INVALID_ARGUMENT"
	case errors.Is(err, ErrConflict), errors.Is(err, ErrOldEpoch), errors.Is(err, ErrLeaseExpired), errors.Is(err, ErrLeaseHeld), errors.Is(err, ErrTransferPhase), errors.Is(err, ErrTargetNotJoined), errors.Is(err, ErrRequiredBoundary), errors.Is(err, ErrUnresolvedHandoff):
		return "FAILED_PRECONDITION"
	case errors.Is(err, ErrInjected):
		return "INTERNAL"
	default:
		return "UNKNOWN"
	}
}
