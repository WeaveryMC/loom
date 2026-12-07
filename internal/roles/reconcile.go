package roles

import (
	"context"
	"fmt"
	"time"
)

// Executor starts and stops role instances. Implementations must honor fencing.
type Executor interface {
	Start(ctx context.Context, assignment Assignment) error
	Stop(ctx context.Context, assignment Assignment) error
}

// DryRunExecutor records effects without launching real services.
type DryRunExecutor struct {
	Started []Assignment
	Stopped []Assignment
}

func (executor *DryRunExecutor) Start(_ context.Context, assignment Assignment) error {
	executor.Started = append(executor.Started, assignment)
	return nil
}

func (executor *DryRunExecutor) Stop(_ context.Context, assignment Assignment) error {
	executor.Stopped = append(executor.Stopped, assignment)
	return nil
}

// Reconciler applies planned operations sequentially to an executor.
type Reconciler struct {
	current  Snapshot
	executor Executor
}

func NewReconciler(current Snapshot, executor Executor) (*Reconciler, error) {
	if executor == nil {
		return nil, fmt.Errorf("executor is required")
	}
	for _, assignment := range current.Assignments {
		if err := assignment.Validate(); err != nil {
			return nil, fmt.Errorf("current %s: %w", assignment.Key(), err)
		}
	}
	current.Assignments = append([]Assignment(nil), current.Assignments...)
	return &Reconciler{current: current, executor: executor}, nil
}

func (reconciler *Reconciler) Reconcile(ctx context.Context, desired DesiredState, now time.Time) ([]Operation, error) {
	operations, err := Plan(reconciler.current, desired, now)
	if err != nil {
		return nil, err
	}
	for _, operation := range operations {
		if err := reconciler.apply(ctx, operation); err != nil {
			return operations, err
		}
	}
	reconciler.current.ConfigVersion = desired.ConfigVersion
	return operations, nil
}

func (reconciler *Reconciler) Snapshot() Snapshot {
	return Snapshot{
		ConfigVersion: reconciler.current.ConfigVersion,
		Assignments:   append([]Assignment(nil), reconciler.current.Assignments...),
	}
}

func (reconciler *Reconciler) apply(ctx context.Context, operation Operation) error {
	switch operation.Kind {
	case OperationStart:
		if err := reconciler.executor.Start(ctx, operation.Assignment); err != nil {
			return fmt.Errorf("start %s: %w", operation.Assignment.Key(), err)
		}
		reconciler.upsert(operation.Assignment)
	case OperationStop:
		if err := reconciler.executor.Stop(ctx, operation.Assignment); err != nil {
			return fmt.Errorf("stop %s: %w", operation.Assignment.Key(), err)
		}
		reconciler.remove(operation.Assignment.Key())
	case OperationReplace:
		previous := *operation.Previous
		if err := reconciler.executor.Stop(ctx, previous); err != nil {
			return fmt.Errorf("stop previous %s: %w", previous.Key(), err)
		}
		reconciler.remove(previous.Key())
		if err := reconciler.executor.Start(ctx, operation.Assignment); err != nil {
			return fmt.Errorf("start replacement %s: %w", operation.Assignment.Key(), err)
		}
		reconciler.upsert(operation.Assignment)
	case OperationRenewLease:
		reconciler.upsert(operation.Assignment)
	case OperationKeep, OperationReject:
		// No effect.
	}
	return nil
}

func (reconciler *Reconciler) upsert(assignment Assignment) {
	for index, current := range reconciler.current.Assignments {
		if current.Key() == assignment.Key() {
			reconciler.current.Assignments[index] = assignment
			return
		}
	}
	reconciler.current.Assignments = append(reconciler.current.Assignments, assignment)
}

func (reconciler *Reconciler) remove(key string) {
	for index, current := range reconciler.current.Assignments {
		if current.Key() == key {
			reconciler.current.Assignments = append(
				reconciler.current.Assignments[:index], reconciler.current.Assignments[index+1:]...,
			)
			return
		}
	}
}
