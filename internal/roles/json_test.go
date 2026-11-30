package roles

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadDesiredState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "desired.json")
	content := `{
		"config_version": 2,
		"assignments": [{
			"node_id": "node-a",
			"role": "worker",
			"generation": 1,
			"epoch": 1,
			"lease_expires_at": "2030-01-01T00:00:00Z"
		}]
	}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	desired, err := LoadDesiredState(path)
	if err != nil {
		t.Fatal(err)
	}
	if desired.ConfigVersion != 2 || len(desired.Assignments) != 1 {
		t.Fatalf("unexpected desired state: %+v", desired)
	}
}

func TestLoadDesiredStateRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "desired.json")
	if err := os.WriteFile(path, []byte(`{"config_version": 1, "assignments": [], "secret": true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadDesiredState(path); err == nil {
		t.Fatal("expected unknown field error")
	}
}
