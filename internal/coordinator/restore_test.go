package coordinator

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/WeaveryMC/loom/internal/roles"
)

func TestRestoreRequiresExplicitPromotion(t *testing.T) {
	directory := t.TempDir()
	sourceStore, _ := NewFileStore(filepath.Join(directory, "source.json"))
	source, _ := Initialize("node-a", sourceStore)
	backup := filepath.Join(directory, "backup.json")
	if err := source.Backup(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	targetStore, _ := NewFileStore(filepath.Join(directory, "target.json"))
	target, _ := Open("node-b", targetStore)
	if err := target.Restore(context.Background(), backup); err != nil {
		t.Fatal(err)
	}
	if err := target.Update(context.Background(), desiredConfig(3)); err == nil {
		t.Fatal("expected restored node to remain standby")
	}
	if err := target.Promote(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := target.Update(context.Background(), desiredConfig(3)); err != nil {
		t.Fatal(err)
	}
	if err := target.Promote(context.Background()); err == nil {
		t.Fatal("expected second promote to be rejected")
	}
}

func desiredConfig(version uint64) roles.DesiredState {
	return roles.DesiredState{ConfigVersion: version}
}
