package roles

import (
	"context"
	"testing"
	"time"
)

func TestExpiredCurrentLeaseStopsWithoutValidNewGeneration(t *testing.T) {
	currentAssignment := testAssignment("node-a", RoleWorker, 2, 2)
	currentAssignment.LeaseExpiresAt = testNow.Add(-time.Second)
	desired := currentAssignment
	desired.LeaseExpiresAt = testNow.Add(time.Hour)
	executor := new(DryRunExecutor)
	reconciler, err := NewReconciler(Snapshot{ConfigVersion: 1, Assignments: []Assignment{currentAssignment}}, executor)
	if err != nil {
		t.Fatal(err)
	}
	operations, err := reconciler.Reconcile(context.Background(), DesiredState{
		ConfigVersion: 2, Assignments: []Assignment{desired},
	}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || operations[0].Kind != OperationStop {
		t.Fatalf("expected expired assignment to stop: %+v", operations)
	}
	if len(executor.Started) != 0 || len(reconciler.Snapshot().Assignments) != 0 {
		t.Fatalf("expired assignment remained active: %+v", reconciler.Snapshot())
	}
}

func TestExpiredCurrentLeaseCanBeReplacedByNewGeneration(t *testing.T) {
	currentAssignment := testAssignment("node-a", RoleWorker, 2, 2)
	currentAssignment.LeaseExpiresAt = testNow.Add(-time.Second)
	replacement := testAssignment("node-a", RoleWorker, 3, 3)
	operations, err := Plan(Snapshot{ConfigVersion: 1, Assignments: []Assignment{currentAssignment}}, DesiredState{
		ConfigVersion: 2, Assignments: []Assignment{replacement},
	}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || operations[0].Kind != OperationReplace {
		t.Fatalf("expected valid replacement: %+v", operations)
	}
}
