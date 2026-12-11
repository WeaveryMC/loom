// Package authority owns cluster-wide Region leases separately from replica data.
package authority

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

const (
	formatVersion = 1
	maxEpoch      = math.MaxInt64 // The JVM bridge represents epochs as positive longs.
	MinLease      = time.Second
	MaxLease      = 5 * time.Minute
)

var nodeIDPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

func ValidNodeID(id string) bool { return nodeIDPattern.MatchString(id) }

type Lease struct {
	Epoch     uint64           `json:"epoch"`
	Owner     string           `json:"owner"`
	State     region.Lifecycle `json:"state"`
	ExpiresAt time.Time        `json:"lease_expires_at"`
}

// Plan is a control-plane handoff, not a checkpoint or a readiness proof for live world data.
type Plan struct {
	Region     region.ID
	Epoch      uint64
	Source     string
	Target     string
	DrainUntil time.Time
	Activated  bool
}

type transferPhase string

const (
	prepared  transferPhase = "prepared"
	joined    transferPhase = "joined"
	activated transferPhase = "activated"
)

type handoff struct {
	Source     string        `json:"source"`
	Target     string        `json:"target"`
	Phase      transferPhase `json:"phase"`
	DrainUntil time.Time     `json:"drain_until"`
	Duration   time.Duration `json:"lease_duration_ns"`
}

type record struct {
	FormatVersion uint64    `json:"format_version"`
	Region        region.ID `json:"region"`
	Lease
	Handoff  *handoff `json:"handoff,omitempty"`
	Checksum string   `json:"checksum"`
}

func (state record) digest() (string, error) {
	state.Checksum = ""
	encoded, err := json.Marshal(state)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

func (state record) validate() error {
	if state.FormatVersion != formatVersion || state.Epoch == 0 || state.Epoch > maxEpoch {
		return errors.New("invalid Region authority format or epoch")
	}
	if err := state.Region.Validate(); err != nil {
		return err
	}
	if !ValidNodeID(state.Owner) || state.ExpiresAt.IsZero() {
		return errors.New("invalid owner or lease expiry")
	}
	switch state.State {
	case region.Leader, region.Migrating, region.Follower:
	default:
		return errors.New("invalid Region authority lifecycle")
	}
	if transfer := state.Handoff; transfer != nil {
		if !ValidNodeID(transfer.Source) || !ValidNodeID(transfer.Target) || transfer.Source == transfer.Target ||
			transfer.Duration < MinLease || transfer.Duration > MaxLease || transfer.DrainUntil.IsZero() {
			return errors.New("invalid Region handoff")
		}
		switch transfer.Phase {
		case prepared, joined:
			if state.State != region.Migrating || state.Owner != transfer.Source || !state.ExpiresAt.Equal(transfer.DrainUntil) {
				return errors.New("invalid pending handoff state")
			}
		case activated:
			if state.State != region.Leader || state.Owner != transfer.Target || !state.ExpiresAt.After(transfer.DrainUntil) {
				return errors.New("invalid activated handoff state")
			}
		default:
			return errors.New("invalid Region handoff phase")
		}
	} else if state.State == region.Migrating {
		return errors.New("migrating Region has no handoff")
	}
	digest, err := state.digest()
	if err != nil {
		return err
	}
	if digest != state.Checksum {
		return errors.New("Region authority checksum mismatch")
	}
	return nil
}

func (state record) plan() Plan {
	transfer := state.Handoff
	return Plan{Region: state.Region, Epoch: state.Epoch, Source: transfer.Source, Target: transfer.Target,
		DrainUntil: transfer.DrainUntil, Activated: transfer.Phase == activated}
}
