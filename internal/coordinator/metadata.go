// Package coordinator implements single-primary metadata backup and migration.
package coordinator

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/WeaveryMC/loom/internal/roles"
)

const FormatVersion = 1

type Lifecycle string

const (
	Leader    Lifecycle = "leader"
	Standby   Lifecycle = "standby"
	Migrating Lifecycle = "migrating"
	Follower  Lifecycle = "follower"
)

type Metadata struct {
	FormatVersion uint64             `json:"format_version"`
	Term          uint64             `json:"term"`
	Leader        string             `json:"leader"`
	State         Lifecycle          `json:"state"`
	ConfigVersion uint64             `json:"config_version"`
	Assignments   []roles.Assignment `json:"assignments"`
	Placements    []Placement        `json:"placements,omitempty"`
	Checksum      string             `json:"checksum"`
}

func (metadata Metadata) clone() Metadata {
	metadata.Assignments = append([]roles.Assignment(nil), metadata.Assignments...)
	metadata.Placements = append([]Placement(nil), metadata.Placements...)
	return metadata
}

func (metadata Metadata) canonical() ([]byte, error) {
	copy := metadata.clone()
	copy.Checksum = ""
	sort.Slice(copy.Assignments, func(i, j int) bool {
		return copy.Assignments[i].Key() < copy.Assignments[j].Key()
	})
	sort.Slice(copy.Placements, func(i, j int) bool {
		left, right := copy.Placements[i], copy.Placements[j]
		if left.World != right.World {
			return left.World < right.World
		}
		if left.X != right.X {
			return left.X < right.X
		}
		return left.Z < right.Z
	})
	return json.Marshal(copy)
}

func (metadata *Metadata) seal() error {
	canonical, err := metadata.canonical()
	if err != nil {
		return fmt.Errorf("encode metadata: %w", err)
	}
	sum := sha256.Sum256(canonical)
	metadata.Checksum = hex.EncodeToString(sum[:])
	return nil
}

func (metadata Metadata) validate() error {
	if metadata.FormatVersion != FormatVersion {
		return fmt.Errorf("unsupported metadata format %d", metadata.FormatVersion)
	}
	if metadata.Term == 0 {
		return errors.New("term must be positive")
	}
	if metadata.Leader == "" {
		return errors.New("leader is required")
	}
	switch metadata.State {
	case Leader, Standby, Migrating, Follower:
	default:
		return fmt.Errorf("invalid lifecycle %q", metadata.State)
	}
	desired := roles.DesiredState{ConfigVersion: metadata.ConfigVersion, Assignments: metadata.Assignments}
	if err := desired.Validate(); err != nil {
		return fmt.Errorf("validate assignments: %w", err)
	}
	if err := validatePlacements(metadata.Placements); err != nil {
		return fmt.Errorf("validate placements: %w", err)
	}
	canonical, err := metadata.canonical()
	if err != nil {
		return err
	}
	sum := sha256.Sum256(canonical)
	if metadata.Checksum != hex.EncodeToString(sum[:]) {
		return errors.New("metadata checksum mismatch")
	}
	return nil
}
