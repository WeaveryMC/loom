package coordinator

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/roles"
)

func testMetadata() Metadata {
	return Metadata{
		FormatVersion: FormatVersion,
		Term:          1,
		Leader:        "node-a",
		State:         Leader,
		ConfigVersion: 1,
		Assignments: []roles.Assignment{{
			NodeID: "node-a", Role: roles.RoleCoordinator, Generation: 1, Epoch: 1,
			LeaseExpiresAt: time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC),
		}},
	}
}

func TestFileStoreRoundTripAndPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "metadata.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	metadata := testMetadata()
	if err := store.Save(context.Background(), metadata); err != nil {
		t.Fatal(err)
	}
	loaded, err := store.Load(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if loaded.Term != metadata.Term || loaded.Leader != metadata.Leader || loaded.Checksum == "" {
		t.Fatalf("unexpected metadata: %+v", loaded)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("metadata permissions are %o", info.Mode().Perm())
	}
}

func TestMetadataRejectsTampering(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.json")
	store, err := NewFileStore(path)
	if err != nil {
		t.Fatal(err)
	}
	metadata := testMetadata()
	if err := store.Save(context.Background(), metadata); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var tampered Metadata
	if err := json.Unmarshal(raw, &tampered); err != nil {
		t.Fatal(err)
	}
	tampered.Term++
	if err := writeMetadata(path, tampered); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Load(context.Background()); err == nil {
		t.Fatal("expected checksum mismatch")
	}
}

func TestMetadataRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metadata.json")
	if err := os.WriteFile(path, []byte(`{"format_version":1,"term":1,"leader":"a","state":"leader","config_version":1,"assignments":[],"checksum":"x","extra":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readMetadata(path); err == nil {
		t.Fatal("expected unknown field error")
	}
}
