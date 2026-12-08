// Package region implements single-writer regions, checkpoints, and recovery.
package region

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

const FormatVersion = 1

type ID struct {
	World string `json:"world"`
	X     int    `json:"x"`
	Z     int    `json:"z"`
}

func (id ID) String() string {
	return fmt.Sprintf("%s/%d/%d", id.World, id.X, id.Z)
}

// Validate checks a Minecraft namespaced world ID or a legacy safe world name.
func (id ID) Validate() error {
	return id.validate()
}

func (id ID) validate() error {
	if id.World == "" {
		return errors.New("world is required")
	}
	for _, r := range id.World {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' || r == '.' || r == ':' {
			continue
		}
		return fmt.Errorf("world %q contains unsafe characters", id.World)
	}
	return nil
}

type Lifecycle string

const (
	Leader    Lifecycle = "leader"
	Standby   Lifecycle = "standby"
	Migrating Lifecycle = "migrating"
	Follower  Lifecycle = "follower"
)

type Snapshot struct {
	FormatVersion  uint64            `json:"format_version"`
	Region         ID                `json:"region"`
	Epoch          uint64            `json:"epoch"`
	Owner          string            `json:"owner"`
	State          Lifecycle         `json:"state"`
	LeaseExpiresAt time.Time         `json:"lease_expires_at"`
	Sequence       uint64            `json:"sequence"`
	Chunks         map[string][]byte `json:"chunks"`
	Checksum       string            `json:"checksum"`
}

type Update struct {
	FormatVersion uint64 `json:"format_version"`
	Region        ID     `json:"region"`
	Epoch         uint64 `json:"epoch"`
	Sequence      uint64 `json:"sequence"`
	Key           string `json:"key"`
	Data          []byte `json:"data"`
}

func (snapshot Snapshot) canonical() ([]byte, error) {
	snapshot.Checksum = ""
	snapshot.LeaseExpiresAt = snapshot.LeaseExpiresAt.UTC().Round(0)
	return json.Marshal(snapshot)
}

// Validate checks the payload fields and integrity checksum of a wire snapshot.
func (snapshot Snapshot) Validate() error {
	return snapshot.validate()
}

func (snapshot *Snapshot) seal() error {
	snapshot.LeaseExpiresAt = snapshot.LeaseExpiresAt.UTC().Round(0)
	canonical, err := snapshot.canonical()
	if err != nil {
		return err
	}
	sum := sha256.Sum256(canonical)
	snapshot.Checksum = hex.EncodeToString(sum[:])
	return nil
}

func (snapshot Snapshot) validate() error {
	if snapshot.FormatVersion != FormatVersion {
		return errors.New("unsupported snapshot format")
	}
	if err := snapshot.Region.validate(); err != nil {
		return err
	}
	if snapshot.Epoch == 0 {
		return errors.New("epoch must be positive")
	}
	if snapshot.Owner == "" {
		return errors.New("owner is required")
	}
	if snapshot.LeaseExpiresAt.IsZero() {
		return errors.New("lease_expires_at is required")
	}
	switch snapshot.State {
	case Leader, Standby, Migrating, Follower:
	default:
		return fmt.Errorf("invalid lifecycle %q", snapshot.State)
	}
	canonical, err := snapshot.canonical()
	if err != nil {
		return err
	}
	sum := sha256.Sum256(canonical)
	if snapshot.Checksum != hex.EncodeToString(sum[:]) {
		return errors.New("snapshot checksum mismatch")
	}
	return nil
}

func (update Update) validate() error {
	if update.FormatVersion != FormatVersion {
		return errors.New("unsupported update format")
	}
	if err := update.Region.validate(); err != nil {
		return err
	}
	if update.Epoch == 0 || update.Sequence == 0 {
		return errors.New("epoch and sequence must be positive")
	}
	if update.Key == "" {
		return errors.New("chunk key is required")
	}
	return nil
}
