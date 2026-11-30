package roles

import (
	"fmt"
	"sort"
	"time"
)

// Plan computes deterministic operations without changing current state.
func Plan(current Snapshot, desired DesiredState, now time.Time) ([]Operation, error) {
	if err := desired.Validate(); err != nil {
		return nil, err
	}
	if desired.ConfigVersion < current.ConfigVersion {
		return nil, fmt.Errorf("desired config version %d is older than current %d", desired.ConfigVersion, current.ConfigVersion)
	}

	currentByKey := make(map[string]Assignment, len(current.Assignments))
	for _, assignment := range current.Assignments {
		currentByKey[assignment.Key()] = assignment
	}
	desiredByKey := make(map[string]Assignment, len(desired.Assignments))
	for _, assignment := range desired.Assignments {
		desiredByKey[assignment.Key()] = assignment
	}

	keys := make([]string, 0, len(desiredByKey))
	for key := range desiredByKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	operations := make([]Operation, 0, len(desired.Assignments)+len(current.Assignments))
	for _, key := range keys {
		assignment := desiredByKey[key]
		previous, exists := currentByKey[key]
		if exists && !previous.LeaseExpiresAt.After(now) {
			if assignment.Generation > previous.Generation && assignment.Epoch >= previous.Epoch && assignment.LeaseExpiresAt.After(now) {
				operations = append(operations, Operation{Kind: OperationReplace, Assignment: assignment, Previous: assignmentPointer(previous), Reason: "replace expired lease with a new generation"})
			} else {
				operations = append(operations, Operation{Kind: OperationStop, Assignment: previous, Previous: assignmentPointer(previous), Reason: "accepted lease expired without a valid new generation"})
			}
			continue
		}
		if !assignment.LeaseExpiresAt.After(now) {
			operations = append(operations, reject(assignment, previous, exists, "lease is expired"))
			continue
		}
		if !exists {
			operations = append(operations, Operation{Kind: OperationStart, Assignment: assignment, Reason: "new assignment"})
			continue
		}
		if assignment.Generation < previous.Generation {
			operations = append(operations, reject(assignment, previous, true, "generation is older than accepted generation"))
			continue
		}
		if assignment.Epoch < previous.Epoch {
			operations = append(operations, reject(assignment, previous, true, "epoch is older than accepted epoch"))
			continue
		}
		if assignment.Generation == previous.Generation && assignment.Epoch != previous.Epoch {
			operations = append(operations, reject(assignment, previous, true, "epoch changed without a new generation"))
			continue
		}
		if assignment.Generation == previous.Generation {
			switch {
			case assignment.LeaseExpiresAt.Before(previous.LeaseExpiresAt):
				operations = append(operations, reject(assignment, previous, true, "lease expiration moves backwards"))
			case assignment.LeaseExpiresAt.Equal(previous.LeaseExpiresAt):
				operations = append(operations, Operation{Kind: OperationKeep, Assignment: assignment, Previous: assignmentPointer(previous), Reason: "assignment is unchanged"})
			default:
				operations = append(operations, Operation{Kind: OperationRenewLease, Assignment: assignment, Previous: assignmentPointer(previous), Reason: "lease was extended"})
			}
			continue
		}
		operations = append(operations, Operation{Kind: OperationReplace, Assignment: assignment, Previous: assignmentPointer(previous), Reason: "new generation"})
	}

	stopKeys := make([]string, 0)
	for key := range currentByKey {
		if _, exists := desiredByKey[key]; !exists {
			stopKeys = append(stopKeys, key)
		}
	}
	sort.Strings(stopKeys)
	for _, key := range stopKeys {
		assignment := currentByKey[key]
		operations = append(operations, Operation{Kind: OperationStop, Assignment: assignment, Previous: assignmentPointer(assignment), Reason: "assignment was removed"})
	}
	return operations, nil
}

func reject(assignment, previous Assignment, hasPrevious bool, reason string) Operation {
	operation := Operation{Kind: OperationReject, Assignment: assignment, Reason: reason}
	if hasPrevious {
		operation.Previous = assignmentPointer(previous)
	}
	return operation
}

func assignmentPointer(assignment Assignment) *Assignment {
	copy := assignment
	return &copy
}
