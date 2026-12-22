// Package unitauthority is the isolated B1 W0.5 spike authority. It is not a
// product implementation and is not merged into Loom.
package unitauthority

import (
	"errors"
	"time"
)

const (
	StatePlanned  = "PLANNED"
	StateActive   = "ACTIVE"
	StateDraining = "DRAINING"
	StateFenced   = "FENCED"
	StateFailed   = "FAILED"

	TransferPrepared  = "PREPARED"
	TransferJoined    = "JOINED"
	TransferActivated = "ACTIVATED"
	TransferCompleted = "COMPLETED"
	TransferAborted   = "ABORTED"

	LedgerPrepared  = "PREPARED"
	LedgerCommitted = "COMMITTED"
	LedgerAcked     = "ACKED"
	LedgerAborted   = "ABORTED"
)

var (
	ErrNotReady            = errors.New("unit authority is not recovered/ready")
	ErrInvalid             = errors.New("invalid unit authority request")
	ErrNotFound            = errors.New("unit authority record not found")
	ErrConflict            = errors.New("unit authority conflict")
	ErrAlreadyExists       = errors.New("unit authority object already exists")
	ErrOverlap             = errors.New("unit T/H overlaps an existing unit (including same owner)")
	ErrNotOwner            = errors.New("caller is not the current unit owner")
	ErrOldEpoch            = errors.New("ownership epoch is stale")
	ErrLeaseHeld           = errors.New("unit already has an active lease")
	ErrLeaseExpired        = errors.New("lease expired")
	ErrLeaseRevoked        = errors.New("lease revoked")
	ErrTokenInvalid        = errors.New("lease token invalid")
	ErrTransferPhase       = errors.New("transfer phase does not allow this operation")
	ErrTargetNotJoined     = errors.New("target is not joined/caught up")
	ErrRequiredBoundary    = errors.New("target did not reach the authority required boundary")
	ErrUnresolvedHandoff   = errors.New("unresolved handoff ledger entry")
	ErrIdempotencyConflict = errors.New("idempotency key reused with a different request")
	ErrInjected            = errors.New("injected test failure")
	ErrHUnavailable        = errors.New("H baseline unavailable")
	ErrHExpired            = errors.New("H baseline stale/expired")
	ErrHEpoch              = errors.New("H baseline epoch mismatch")
	ErrHOutOfRange         = errors.New("H read outside H\\T footprint")
	ErrHWriteDenied        = errors.New("H is read-only; writes are not allowed")
	ErrUnauthenticated     = errors.New("unauthenticated authority caller/token")
	ErrResourceExhausted   = errors.New("authority resource exhausted")
	ErrAborted             = errors.New("authority operation aborted")
)

// AuthorityEvent is the W1 watch/event projection for W2/W5. It is appended
// in the same authority transaction as ownership/lease/transfer mutations
// (keyset changes use store key-rotation methods).
type AuthorityEvent struct {
	Sequence         uint64 `json:"sequence"`
	Kind             string `json:"kind"` // ownership | lease | transfer | keyset
	UnitID           string `json:"unit_id,omitempty"`
	LeaseID          string `json:"lease_id,omitempty"`
	TransferID       string `json:"transfer_id,omitempty"`
	Owner            string `json:"owner,omitempty"`
	State            string `json:"state,omitempty"`
	OwnershipEpoch   uint64 `json:"ownership_epoch,omitempty"`
	AuthorityVersion uint64 `json:"authority_version,omitempty"`
	AtMs             int64  `json:"at_ms"`
}

type Region struct {
	X int `json:"x"`
	Z int `json:"z"`
}

type HBaseline struct {
	Source       string        `json:"source"`
	Epoch        uint64        `json:"epoch"`
	Sequence     uint64        `json:"sequence"`
	Checksum     string        `json:"checksum"`
	SnapshotRef  string        `json:"snapshot_ref"`
	AcquiredAt   time.Time     `json:"acquired_at"`
	MaxStaleness time.Duration `json:"max_staleness"`
	Available    bool          `json:"available"`
}

type UnitPlan struct {
	UnitID              string    `json:"unit_id"`
	World               string    `json:"world"`
	Shape               string    `json:"shape"`
	CoreRegions         []Region  `json:"core_regions"`
	HaloRegions         []Region  `json:"halo_regions"`
	Owner               string    `json:"owner"`
	PlacementGeneration uint64    `json:"placement_generation"`
	Players             []string  `json:"players"`
	Entities            []string  `json:"entities"`
	HBaseline           HBaseline `json:"h_baseline"`
}

type Unit struct {
	UnitID              string     `json:"unit_id"`
	World               string     `json:"world"`
	Shape               string     `json:"shape"`
	CoreRegions         []Region   `json:"core_regions"`
	HaloRegions         []Region   `json:"halo_regions"`
	Owner               string     `json:"owner"`
	OwnershipEpoch      uint64     `json:"ownership_epoch"`
	PlacementGeneration uint64     `json:"placement_generation"`
	State               string     `json:"state"`
	LeaseID             string     `json:"lease_id,omitempty"`
	LeaseExpiresAt      time.Time  `json:"lease_expires_at,omitempty"`
	HighWaterEpoch      uint64     `json:"high_water_epoch"`
	AuthorityVersion    uint64     `json:"authority_version"`
	TransferID          string     `json:"transfer_id,omitempty"`
	SealedSeq           uint64     `json:"sealed_seq"`
	SealedChecksum      string     `json:"sealed_checksum,omitempty"`
	Players             []string   `json:"players"`
	Entities            []string   `json:"entities"`
	HBaseline           HBaseline  `json:"h_baseline"`
	HManifest           *HManifest `json:"h_manifest,omitempty"`
}

type Lease struct {
	LeaseID          string    `json:"lease_id"`
	UnitID           string    `json:"unit_id"`
	Owner            string    `json:"owner"`
	Epoch            uint64    `json:"epoch"`
	IssuedAt         time.Time `json:"issued_at"`
	ExpiresAt        time.Time `json:"expires_at"`
	KeyID            string    `json:"key_id"`
	Token            string    `json:"token"`
	Revoked          bool      `json:"revoked"`
	AuthorityVersion uint64    `json:"authority_version"`
}

type Transfer struct {
	TransferID             string `json:"transfer_id"`
	UnitID                 string `json:"unit_id"`
	Source                 string `json:"source"`
	Target                 string `json:"target"`
	SourceEpoch            uint64 `json:"source_epoch"`
	TargetEpoch            uint64 `json:"target_epoch"`
	Phase                  string `json:"phase"`
	SealedSeq              uint64 `json:"sealed_seq"`
	SealedChecksum         string `json:"sealed_checksum"`
	TargetCaughtUpSeq      uint64 `json:"target_caught_up_seq"`
	TargetCaughtUpChecksum string `json:"target_caught_up_checksum"`
	AuthorityVersion       uint64 `json:"authority_version"`
}

type LedgerRecord struct {
	Kind                 string `json:"kind"`
	UUID                 string `json:"uuid"`
	OpID                 string `json:"op_id"`
	SourceUnit           string `json:"source_unit"`
	SourceOwner          string `json:"source_owner"`
	SourceEpoch          uint64 `json:"source_epoch"`
	TargetUnit           string `json:"target_unit"`
	TargetOwner          string `json:"target_owner"`
	TargetEpoch          uint64 `json:"target_epoch"`
	State                string `json:"state"`
	Checksum             string `json:"checksum"`
	Version              uint64 `json:"version"`
	ExpectedSessionEpoch uint64 `json:"expected_session_epoch,omitempty"`
}

type EntityFence struct {
	UnitID   string `json:"unit_id"`
	EntityID string `json:"entity_id"`
	Owner    string `json:"owner"`
	Epoch    uint64 `json:"epoch"`
	State    string `json:"state"`
	Version  uint64 `json:"version"`
}

type RegionFence struct {
	UnitID           string `json:"unit_id"`
	World            string `json:"world"`
	Region           Region `json:"region"`
	Owner            string `json:"owner"`
	OwnershipEpoch   uint64 `json:"ownership_epoch"`
	HighWaterEpoch   uint64 `json:"high_water_epoch"`
	AuthorityVersion uint64 `json:"authority_version"`
}

type TokenClaims struct {
	FormatVersion    int    `json:"format_version"`
	AuthorityID      string `json:"authority_id"`
	LeaseID          string `json:"lease_id"`
	UnitID           string `json:"unit_id"`
	OwnerNode        string `json:"owner_node"`
	OwnershipEpoch   uint64 `json:"ownership_epoch"`
	AuthorityVersion uint64 `json:"authority_version"`
	IssuedAtMs       int64  `json:"issued_at_ms"`
	ExpiresAtMs      int64  `json:"expires_at_ms"`
	TTLMs            int64  `json:"ttl_ms"`
	KeyID            string `json:"key_id"`
	SignatureHex     string `json:"signature_hex"`
}
