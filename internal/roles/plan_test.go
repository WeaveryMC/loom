package roles

import (
	"testing"
	"time"
)

var testNow = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

func testAssignment(node string, role Role, generation, epoch uint64) Assignment {
	return Assignment{
		NodeID: node, Role: role, Generation: generation, Epoch: epoch,
		LeaseExpiresAt: testNow.Add(time.Hour),
	}
}

func TestPlanLifecycle(t *testing.T) {
	current := Snapshot{ConfigVersion: 1, Assignments: []Assignment{
		testAssignment("node-a", RoleCoordinator, 1, 1),
		testAssignment("node-old", RoleObserver, 1, 1),
	}}
	desired := DesiredState{ConfigVersion: 2, Assignments: []Assignment{
		testAssignment("node-b", RoleWorker, 1, 1),
		testAssignment("node-a", RoleCoordinator, 2, 2),
		testAssignment("node-b", RoleStandbyWorker, 1, 1),
	}}
	operations, err := Plan(current, desired, testNow)
	if err != nil {
		t.Fatal(err)
	}
	want := []OperationKind{OperationReplace, OperationStart, OperationStart, OperationStop}
	if len(operations) != len(want) {
		t.Fatalf("got %d operations, want %d: %+v", len(operations), len(want), operations)
	}
	for index, kind := range want {
		if operations[index].Kind != kind {
			t.Fatalf("operation %d is %s, want %s", index, operations[index].Kind, kind)
		}
	}
	if operations[0].Previous == nil || operations[0].Previous.Generation != 1 {
		t.Fatalf("replacement lost previous generation: %+v", operations[0])
	}
}

func TestPlanRejectsStaleGenerationWithoutBlockingUnrelatedRole(t *testing.T) {
	current := Snapshot{ConfigVersion: 1, Assignments: []Assignment{
		testAssignment("node-a", RoleCoordinator, 5, 5),
	}}
	desired := DesiredState{ConfigVersion: 2, Assignments: []Assignment{
		testAssignment("node-a", RoleCoordinator, 4, 5),
		testAssignment("node-b", RoleWorker, 1, 1),
	}}
	operations, err := Plan(current, desired, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if operations[0].Kind != OperationReject || operations[1].Kind != OperationStart {
		t.Fatalf("unexpected operations: %+v", operations)
	}
	if operations[0].Previous.Generation != 5 {
		t.Fatalf("rejection does not preserve accepted generation: %+v", operations[0])
	}
}

func TestPlanRejectsEpochChangeWithoutGeneration(t *testing.T) {
	current := Snapshot{ConfigVersion: 1, Assignments: []Assignment{
		testAssignment("node-a", RoleWorker, 2, 2),
	}}
	desired := DesiredState{ConfigVersion: 2, Assignments: []Assignment{
		testAssignment("node-a", RoleWorker, 2, 3),
	}}
	operations, err := Plan(current, desired, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || operations[0].Kind != OperationReject {
		t.Fatalf("expected epoch rejection: %+v", operations)
	}
}

func TestPlanRejectsExpiredLease(t *testing.T) {
	assignment := testAssignment("node-a", RoleWorker, 1, 1)
	assignment.LeaseExpiresAt = testNow.Add(-time.Second)
	operations, err := Plan(Snapshot{}, DesiredState{
		ConfigVersion: 1, Assignments: []Assignment{assignment},
	}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	if len(operations) != 1 || operations[0].Kind != OperationReject {
		t.Fatalf("expected expired lease rejection: %+v", operations)
	}
}

func TestPlanRejectsDuplicateAssignments(t *testing.T) {
	assignment := testAssignment("node-a", RoleWorker, 1, 1)
	_, err := Plan(Snapshot{}, DesiredState{
		ConfigVersion: 1, Assignments: []Assignment{assignment, assignment},
	}, testNow)
	if err == nil {
		t.Fatal("expected duplicate assignment error")
	}
}

func TestPlanRejectsOlderConfigVersion(t *testing.T) {
	_, err := Plan(Snapshot{ConfigVersion: 3}, DesiredState{ConfigVersion: 2}, testNow)
	if err == nil {
		t.Fatal("expected older config version error")
	}
}
