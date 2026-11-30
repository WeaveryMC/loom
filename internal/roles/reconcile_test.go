package roles

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

type recordingExecutor struct {
	events    []string
	failStart bool
}

func (executor *recordingExecutor) Start(_ context.Context, assignment Assignment) error {
	executor.events = append(executor.events, "start:"+assignment.Key())
	if executor.failStart {
		return errors.New("synthetic start failure")
	}
	return nil
}

func (executor *recordingExecutor) Stop(_ context.Context, assignment Assignment) error {
	executor.events = append(executor.events, "stop:"+assignment.Key())
	return nil
}

func TestReconcileStopsBeforeStartingReplacement(t *testing.T) {
	executor := new(recordingExecutor)
	current := Snapshot{ConfigVersion: 1, Assignments: []Assignment{
		testAssignment("node-a", RoleCoordinator, 1, 1),
	}}
	reconciler, err := NewReconciler(current, executor)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reconciler.Reconcile(context.Background(), DesiredState{
		ConfigVersion: 2, Assignments: []Assignment{
			testAssignment("node-a", RoleCoordinator, 2, 2),
		},
	}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"stop:node-a/coordinator", "start:node-a/coordinator"}
	if !reflect.DeepEqual(executor.events, want) {
		t.Fatalf("got events %v, want %v", executor.events, want)
	}
}

func TestReconcileRejectsStaleRoleAndStartsUnrelatedRole(t *testing.T) {
	executor := new(DryRunExecutor)
	current := Snapshot{ConfigVersion: 1, Assignments: []Assignment{
		testAssignment("node-a", RoleCoordinator, 5, 5),
	}}
	reconciler, err := NewReconciler(current, executor)
	if err != nil {
		t.Fatal(err)
	}
	operations, err := reconciler.Reconcile(context.Background(), DesiredState{
		ConfigVersion: 2, Assignments: []Assignment{
			testAssignment("node-a", RoleCoordinator, 4, 5),
			testAssignment("node-b", RoleWorker, 1, 1),
		},
	}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if operations[0].Kind != OperationReject || operations[1].Kind != OperationStart {
		t.Fatalf("unexpected operations: %+v", operations)
	}
	if len(executor.Started) != 1 || executor.Started[0].Role != RoleWorker {
		t.Fatalf("unexpected started roles: %+v", executor.Started)
	}
	if len(executor.Stopped) != 0 {
		t.Fatalf("stale role was stopped: %+v", executor.Stopped)
	}
	if reconciler.Snapshot().ConfigVersion != 2 {
		t.Fatalf("config version was not advanced: %+v", reconciler.Snapshot())
	}
}

func TestReconcileRenewsWithoutRestart(t *testing.T) {
	executor := new(DryRunExecutor)
	currentAssignment := testAssignment("node-a", RoleWorker, 1, 1)
	renewed := currentAssignment
	renewed.LeaseExpiresAt = testNow.Add(2 * time.Hour)
	reconciler, err := NewReconciler(Snapshot{ConfigVersion: 1, Assignments: []Assignment{currentAssignment}}, executor)
	if err != nil {
		t.Fatal(err)
	}
	operations, err := reconciler.Reconcile(context.Background(), DesiredState{
		ConfigVersion: 2, Assignments: []Assignment{renewed},
	}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || operations[0].Kind != OperationRenewLease {
		t.Fatalf("unexpected operations: %+v", operations)
	}
	if len(executor.Started) != 0 || len(executor.Stopped) != 0 {
		t.Fatalf("renewal restarted a role: %+v %+v", executor.Started, executor.Stopped)
	}
	if !reconciler.Snapshot().Assignments[0].LeaseExpiresAt.Equal(renewed.LeaseExpiresAt) {
		t.Fatal("lease was not renewed")
	}
}

func TestReconcileFailedReplacementDoesNotKeepOldAssignment(t *testing.T) {
	executor := &recordingExecutor{failStart: true}
	current := Snapshot{ConfigVersion: 1, Assignments: []Assignment{
		testAssignment("node-a", RoleCoordinator, 1, 1),
	}}
	reconciler, err := NewReconciler(current, executor)
	if err != nil {
		t.Fatal(err)
	}
	_, err = reconciler.Reconcile(context.Background(), DesiredState{
		ConfigVersion: 2, Assignments: []Assignment{
			testAssignment("node-a", RoleCoordinator, 2, 2),
		},
	}, testNow)
	if err == nil {
		t.Fatal("expected start failure")
	}
	if len(reconciler.Snapshot().Assignments) != 0 {
		t.Fatalf("stopped assignment remained active: %+v", reconciler.Snapshot())
	}
}
