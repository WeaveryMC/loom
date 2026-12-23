package unitauthority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

// PlayerPayload is one player's W5 transfer payload (16MiB snapshot/checksum)
// sealed atomically with unit/session/entity/ledger state.
type PlayerPayload struct {
	UUID                 string `json:"uuid"`
	Snapshot             []byte `json:"-"`
	Checksum             string `json:"checksum"`
	ExpectedSessionEpoch uint64 `json:"expected_session_epoch"`
}

// PrepareUnitTransferWithPayloads is the W5 full-payload unit transfer
// prepare: it seals every unit player's snapshot and fences all player/entity
// ledger records in the same authority transaction as the unit DRAINING state.
func (s *Store) PrepareUnitTransferWithPayloads(caller, opID, transferID, unitID, source, target string, expectedEpoch, sealedSeq uint64, sealedChecksum string, payloads []PlayerPayload) (Transfer, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.requireReady(); err != nil {
		return Transfer{}, err
	}
	if transferID == "" || source == "" || target == "" || source == target || sealedSeq == 0 || sealedChecksum == "" {
		return Transfer{}, ErrInvalid
	}
	payloadByUUID := map[string]PlayerPayload{}
	for _, p := range payloads {
		if p.UUID == "" || len(p.Snapshot) == 0 || len(p.Snapshot) > session.MaxSnapshotBytes || p.Checksum == "" || p.ExpectedSessionEpoch == 0 {
			return Transfer{}, ErrInvalid
		}
		if _, dup := payloadByUUID[p.UUID]; dup {
			return Transfer{}, ErrInvalid
		}
		sum := sha256.Sum256(p.Snapshot)
		if hex.EncodeToString(sum[:]) != p.Checksum {
			return Transfer{}, ErrInvalid
		}
		payloadByUUID[p.UUID] = p
	}
	var out Transfer
	err := s.db.Update(func(tx *bolt.Tx) error {
		checksums := map[string]string{}
		for uuid, p := range payloadByUUID {
			checksums[uuid] = p.Checksum
		}
		req := map[string]any{"transfer_id": transferID, "unit_id": unitID, "source": source, "target": target, "expected_epoch": expectedEpoch, "sealed_seq": sealedSeq, "sealed_checksum": sealedChecksum, "payload_checksums": checksums}
		_, err := withIdem(tx, caller, "PrepareUnitTransferWithPayloads", opID, req, &out, func() error {
			u, err := getUnit(tx, unitID)
			if err != nil {
				return err
			}
			if u.State != StateActive || u.Owner != source || u.OwnershipEpoch != expectedEpoch {
				return ErrNotOwner
			}
			if caller != source {
				return ErrNotOwner
			}
			if _, _, err := s.validateLeaseTx(tx, u.LeaseID, source); err != nil {
				return err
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
			if len(payloadByUUID) != len(u.Players) {
				return ErrConflict
			}
			tr := Transfer{TransferID: transferID, UnitID: unitID, Source: source, Target: target, SourceEpoch: expectedEpoch, TargetEpoch: expectedEpoch + 1, Phase: TransferPrepared, SealedSeq: sealedSeq, SealedChecksum: sealedChecksum, AuthorityVersion: u.AuthorityVersion + 1}
			tctx := session.WithTx(context.Background(), tx)
			for _, player := range u.Players {
				payload, ok := payloadByUUID[player]
				if !ok {
					return ErrConflict
				}
				rec, found, err := s.session.GetTx(tx, player)
				if err != nil {
					return err
				}
				if !found || rec.State != session.Active || rec.OwnerNodeID != source || rec.SessionEpoch != payload.ExpectedSessionEpoch {
					return ErrConflict
				}
				if _, err := s.session.BeginTransferTx(tx, source, player, rec.SessionEpoch, target, transferID); err != nil {
					return err
				}
				if _, err := s.session.Seal(tctx, source, player, transferID, rec.SessionEpoch, payload.Snapshot, payload.Checksum); err != nil {
					return err
				}
				if s.faultAfterSession {
					return ErrInjected
				}
				lr := LedgerRecord{Kind: "player", UUID: player, OpID: transferID, SourceUnit: unitID, SourceOwner: source, SourceEpoch: expectedEpoch, TargetUnit: unitID, TargetOwner: target, TargetEpoch: expectedEpoch + 1, State: LedgerPrepared, Checksum: payload.Checksum, ExpectedSessionEpoch: rec.SessionEpoch}
				if err := putLedger(tx, lr); err != nil {
					return err
				}
			}
			for _, entityID := range u.Entities {
				lr := LedgerRecord{Kind: "entity", UUID: entityID, OpID: transferID, SourceUnit: unitID, SourceOwner: source, SourceEpoch: expectedEpoch, TargetUnit: unitID, TargetOwner: target, TargetEpoch: expectedEpoch + 1, State: LedgerPrepared}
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
