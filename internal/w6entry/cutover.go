package w6entry

import (
	"errors"
	"fmt"
	"time"
)

var ErrInvalidCutover = errors.New("invalid cutover mapping/plan")

// CutoverEpochs is the strict W6 epoch mapping. Every value is strictly above
// every applicable legacy value; no legacy token/session/route/placement can
// be replayed.
type CutoverEpochs struct {
	OwnershipEpoch      uint64 `json:"ownership_epoch"`
	HighWaterEpoch      uint64 `json:"high_water_epoch"`
	PlacementGeneration uint64 `json:"placement_generation"`
	SessionEpoch        uint64 `json:"session_epoch"`
}

type LegacyEpochInput struct {
	RegionEpochs         []uint64
	HighWaterEpochs      []uint64
	PlacementGenerations []uint64
	SessionEpochs        []uint64
}

func maxUint64(v []uint64) uint64 {
	var m uint64
	for _, x := range v {
		if x > m {
			m = x
		}
	}
	return m
}

func ComputeCutoverEpochs(in LegacyEpochInput) (CutoverEpochs, error) {
	maxRegion := maxUint64(in.RegionEpochs)
	maxHW := maxUint64(in.HighWaterEpochs)
	maxPlacement := maxUint64(in.PlacementGenerations)
	maxSession := maxUint64(in.SessionEpochs)
	if maxRegion == ^uint64(0) || maxHW == ^uint64(0) || maxPlacement == ^uint64(0) || maxSession == ^uint64(0) {
		return CutoverEpochs{}, fmt.Errorf("%w: epoch overflow", ErrInvalidCutover)
	}
	ownershipBase := maxRegion
	if maxHW > ownershipBase {
		ownershipBase = maxHW
	}
	if ownershipBase == ^uint64(0) {
		return CutoverEpochs{}, fmt.Errorf("%w: ownership overflow", ErrInvalidCutover)
	}
	ownership := ownershipBase + 1
	placement := maxPlacement + 1
	sessionBase := maxSession
	if ownership > sessionBase {
		sessionBase = ownership
	}
	if sessionBase == ^uint64(0) {
		return CutoverEpochs{}, fmt.Errorf("%w: session overflow", ErrInvalidCutover)
	}
	return CutoverEpochs{OwnershipEpoch: ownership, HighWaterEpoch: ownership, PlacementGeneration: placement, SessionEpoch: sessionBase + 1}, nil
}

type CutoverPhase string

const (
	CutoverBeforeActivate CutoverPhase = "before-activate"
	CutoverAfterActivate  CutoverPhase = "after-activate"
)

// RollbackDecision is a policy record, not an executor. W6 never performs an
// in-place rollback or mounts unitized data as legacy.
type RollbackDecision struct {
	Phase               CutoverPhase `json:"phase"`
	RestoreLegacyBackup bool         `json:"restore_legacy_backup"`
	InPlace             bool         `json:"in_place"`
	IsolateUnitized     bool         `json:"isolate_unitized"`
	RequiresApproval    bool         `json:"requires_approval"`
	RPO                 time.Time    `json:"rpo"`
	DataLoss            string       `json:"data_loss"`
}

func RollbackFor(phase CutoverPhase, backupAt time.Time) (RollbackDecision, error) {
	if backupAt.IsZero() {
		return RollbackDecision{}, fmt.Errorf("%w: backup time required", ErrInvalidCutover)
	}
	switch phase {
	case CutoverBeforeActivate:
		return RollbackDecision{Phase: phase, RestoreLegacyBackup: true, InPlace: false, IsolateUnitized: true, RequiresApproval: true, RPO: backupAt, DataLoss: "cutover not activated; restore pre-cutover legacy backup; no committed unitized writes"}, nil
	case CutoverAfterActivate:
		return RollbackDecision{Phase: phase, RestoreLegacyBackup: true, InPlace: false, IsolateUnitized: true, RequiresApproval: true, RPO: backupAt, DataLoss: "all unitized/post-cutover player/world writes after pre-cutover backup are lost; RPO=pre-cutover backup point; no live merge"}, nil
	default:
		return RollbackDecision{}, fmt.Errorf("%w: unknown cutover phase", ErrInvalidCutover)
	}
}

// Required cutover import interfaces (freeze/implement/accept before W6-G4).
const (
	W1CutoverImportAPI = "W1ImportCutoverUnitized(CutoverPlan) single authority tx"
	W3CutoverImportAPI = "W3ImportCutoverSnapshot(UnitDir,Identity,RegionSeq/checksum,checkpoint,WAL)"
	W5CutoverImportAPI = "W5 session/ledger/entity cutover export/import boundary"
)

// ModeConsistency is the W6 mode guard invariant also used by cutover: the
// authority mode record is authoritative; marker is a guard; mismatch never
// auto-repairs and never admits.
func ModeConsistency(configured Mode, rec ModeRecord, marker ModeMarker) error {
	if rec.WorldID == "" || marker.WorldID == "" || rec.WorldID != marker.WorldID {
		return ErrModeMismatch
	}
	if !configured.valid() || !rec.Mode.valid() || !marker.Mode.valid() {
		return ErrModeMismatch
	}
	if configured != rec.Mode || configured != marker.Mode {
		return ErrModeMismatch
	}
	if rec.Mode != marker.Mode || rec.CutoverID != marker.CutoverID {
		return ErrCutoverRecovery
	}
	return nil
}
