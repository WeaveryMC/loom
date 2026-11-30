// Package roles implements declarative role assignments and generation fencing.
package roles

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// Role identifies a deployable Loom responsibility.
type Role string

const (
	RoleCoordinator   Role = "coordinator"
	RoleWorldStore    Role = "world-store"
	RoleWorker        Role = "worker"
	RoleStandbyWorker Role = "standby-worker"
	RoleIngress       Role = "ingress"
	RoleRelay         Role = "relay"
	RoleObserver      Role = "observer"
)

func (role Role) Validate() error {
	switch role {
	case RoleCoordinator, RoleWorldStore, RoleWorker, RoleStandbyWorker,
		RoleIngress, RoleRelay, RoleObserver:
		return nil
	default:
		return fmt.Errorf("unknown role %q", role)
	}
}

// Assignment is one role instance on a stable node identity.
type Assignment struct {
	NodeID         string    `json:"node_id"`
	Role           Role      `json:"role"`
	Generation     uint64    `json:"generation"`
	Epoch          uint64    `json:"epoch"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
}

func (assignment Assignment) Key() string {
	return assignment.NodeID + "/" + string(assignment.Role)
}

func (assignment Assignment) Validate() error {
	if strings.TrimSpace(assignment.NodeID) == "" || len(assignment.NodeID) > 128 {
		return errors.New("node_id must be non-empty and at most 128 bytes")
	}
	if err := assignment.Role.Validate(); err != nil {
		return err
	}
	if assignment.Generation == 0 {
		return errors.New("generation must be positive")
	}
	if assignment.Epoch == 0 {
		return errors.New("epoch must be positive")
	}
	if assignment.LeaseExpiresAt.IsZero() {
		return errors.New("lease_expires_at is required")
	}
	return nil
}

// DesiredState is the complete desired role set for a cluster.
type DesiredState struct {
	ConfigVersion uint64       `json:"config_version"`
	Assignments   []Assignment `json:"assignments"`
}

func (desired DesiredState) Validate() error {
	if desired.ConfigVersion == 0 {
		return errors.New("config_version must be positive")
	}
	seen := make(map[string]struct{}, len(desired.Assignments))
	for _, assignment := range desired.Assignments {
		if err := assignment.Validate(); err != nil {
			return fmt.Errorf("%s: %w", assignment.Key(), err)
		}
		if _, exists := seen[assignment.Key()]; exists {
			return fmt.Errorf("duplicate assignment %s", assignment.Key())
		}
		seen[assignment.Key()] = struct{}{}
	}
	return nil
}

// Snapshot is the currently accepted role set.
type Snapshot struct {
	ConfigVersion uint64       `json:"config_version"`
	Assignments   []Assignment `json:"assignments"`
}

// OperationKind describes one reconciliation result.
type OperationKind string

const (
	OperationStart      OperationKind = "start"
	OperationStop       OperationKind = "stop"
	OperationReplace    OperationKind = "replace"
	OperationRenewLease OperationKind = "renew-lease"
	OperationKeep       OperationKind = "keep"
	OperationReject     OperationKind = "reject"
)

// Operation is deterministic and safe to inspect without executing anything.
type Operation struct {
	Kind       OperationKind `json:"kind"`
	Assignment Assignment    `json:"assignment"`
	Previous   *Assignment   `json:"previous,omitempty"`
	Reason     string        `json:"reason"`
}
