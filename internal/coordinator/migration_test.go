package coordinator

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/WeaveryMC/loom/internal/roles"
)

func TestBackupRestore(t *testing.T) {
	directory := t.TempDir()
	sourceStore, _ := NewFileStore(filepath.Join(directory, "source.json"))
	source, err := Initialize("node-a", sourceStore)
	if err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(directory, "backup.json")
	if err := source.Backup(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	targetStore, _ := NewFileStore(filepath.Join(directory, "target.json"))
	target, err := Open("node-b", targetStore)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.Restore(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	status, err := target.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if status.Leader != "node-b" || status.State != Standby || status.Term != 1 {
		t.Fatalf("unexpected restored metadata: %+v", status)
	}
}

func TestPlannedMigrationAndFencing(t *testing.T) {
	directory := t.TempDir()
	sourceStore, _ := NewFileStore(filepath.Join(directory, "source.json"))
	source, err := Initialize("node-a", sourceStore)
	if err != nil {
		t.Fatal(err)
	}
	migration, err := source.PrepareMigration(context.Background(), "node-b")
	if err != nil {
		t.Fatal(err)
	}
	migrationPath := filepath.Join(directory, "migration.json")
	if err := WriteMigration(migrationPath, migration); err != nil {
		t.Fatal(err)
	}
	targetStore, _ := NewFileStore(filepath.Join(directory, "target.json"))
	target, err := Open("node-b", targetStore)
	if err != nil {
		t.Fatal(err)
	}
	if err := target.JoinMigration(context.Background(), migration); err != nil {
		t.Fatal(err)
	}
	if err := source.Update(context.Background(), roles.DesiredState{ConfigVersion: 2}); err == nil {
		t.Fatal("expected source writes to be fenced during migration")
	}
	migration, err = target.ActivateMigration(context.Background(), migration)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteMigration(migrationPath, migration); err != nil {
		t.Fatal(err)
	}
	if err := source.CompleteMigration(context.Background(), migration); err != nil {
		t.Fatal(err)
	}
	sourceStatus, _ := source.Status(context.Background())
	targetStatus, _ := target.Status(context.Background())
	if sourceStatus.State != Follower || targetStatus.State != Leader || sourceStatus.Term != 2 || targetStatus.Term != 2 {
		t.Fatalf("unexpected migration state: source=%+v target=%+v", sourceStatus, targetStatus)
	}
	if err := source.Update(context.Background(), roles.DesiredState{ConfigVersion: 3}); err == nil {
		t.Fatal("expected old source to remain fenced")
	}
	if err := target.Update(context.Background(), roles.DesiredState{ConfigVersion: 3}); err != nil {
		t.Fatal(err)
	}
}

func TestAbortBeforeAndAfterActivation(t *testing.T) {
	directory := t.TempDir()
	sourceStore, _ := NewFileStore(filepath.Join(directory, "source.json"))
	source, _ := Initialize("node-a", sourceStore)
	migration, err := source.PrepareMigration(context.Background(), "node-b")
	if err != nil {
		t.Fatal(err)
	}
	targetStore, _ := NewFileStore(filepath.Join(directory, "target.json"))
	target, _ := Open("node-b", targetStore)
	if err := target.JoinMigration(context.Background(), migration); err != nil {
		t.Fatal(err)
	}
	if err := source.AbortMigration(context.Background(), migration); err != nil {
		t.Fatal(err)
	}
	if err := target.AbortMigration(context.Background(), migration); err != nil {
		t.Fatal(err)
	}
	migration, err = source.PrepareMigration(context.Background(), "node-b")
	if err != nil {
		t.Fatal(err)
	}
	if err := target.JoinMigration(context.Background(), migration); err != nil {
		t.Fatal(err)
	}
	migration, err = target.ActivateMigration(context.Background(), migration)
	if err != nil {
		t.Fatal(err)
	}
	if err := source.AbortMigration(context.Background(), migration); err == nil {
		t.Fatal("expected abort after activation to fail")
	}
}

func TestCompleteRequiresActivation(t *testing.T) {
	directory := t.TempDir()
	sourceStore, _ := NewFileStore(filepath.Join(directory, "source.json"))
	source, _ := Initialize("node-a", sourceStore)
	migration, err := source.PrepareMigration(context.Background(), "node-b")
	if err != nil {
		t.Fatal(err)
	}
	if err := source.CompleteMigration(context.Background(), migration); err == nil {
		t.Fatal("expected complete before activation to fail")
	}
}
