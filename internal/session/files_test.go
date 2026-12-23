package session

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestPlayerFilesThreeFileMatrix(t *testing.T) {
	data := []byte("lpsn-playerdata")
	stats := []byte(`{"stat":1}`)
	adv := []byte(`{"adv":true}`)
	b, err := EncodePlayerFiles(PlayerFiles{Data: data, Stats: stats, Advancements: adv, World: "minecraft:overworld"})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.HasPrefix(b, playerFilesMagic) {
		t.Fatal("missing magic")
	}
	f, found, err := DecodePlayerFiles(b)
	if err != nil || !found {
		t.Fatalf("decode: %+v %v %v", f, found, err)
	}
	if !bytes.Equal(f.Data, data) || !bytes.Equal(f.Stats, stats) || !bytes.Equal(f.Advancements, adv) {
		t.Fatalf("roundtrip mismatch: %+v", f)
	}
	// Absent optional files are distinct and materialization deletes stale optional files.
	root := t.TempDir()
	id := "123e4567-e89b-42d3-a456-426614174000"
	if err := MaterializePlayerFiles(root, id, f); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "stats", id+".json")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "advancements", id+".json")); err != nil {
		t.Fatal(err)
	}
	only, err := EncodePlayerFiles(PlayerFiles{Data: data})
	if err != nil {
		t.Fatal(err)
	}
	f2, found, err := DecodePlayerFiles(only)
	if err != nil || !found || f2.Stats != nil || f2.Advancements != nil {
		t.Fatalf("absent optional: %+v %v %v", f2, found, err)
	}
	if err := MaterializePlayerFiles(root, id, f2); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "stats", id+".json")); !os.IsNotExist(err) {
		t.Fatalf("stale stats not deleted: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "advancements", id+".json")); !os.IsNotExist(err) {
		t.Fatalf("stale advancements not deleted: %v", err)
	}
	// Target mapping/respawn cleanup drops optional files and records target world.
	mapped, err := ApplyTargetMapping(f, "minecraft:the_nether", true)
	if err != nil || mapped.Stats != nil || mapped.Advancements != nil || !mapped.Respawn {
		t.Fatalf("mapping: %+v %v", mapped, err)
	}
	// Unsupported vehicle/pearls markers fail closed; malformed envelopes fail closed.
	if _, err := EncodePlayerFiles(PlayerFiles{Data: []byte("Riding: minecart")}); !errors.Is(err, ErrUnsupportedPlayerFiles) {
		t.Fatalf("unsupported marker err=%v", err)
	}
	if _, _, err := DecodePlayerFiles(append(append([]byte{}, playerFilesMagic...), 1, 0, 0, 0)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("malformed err=%v", err)
	}
	// Required LPSN data missing and total >16MiB are rejected.
	if _, err := EncodePlayerFiles(PlayerFiles{}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("missing data err=%v", err)
	}
	big := make([]byte, MaxSnapshotBytes)
	if _, err := EncodePlayerFiles(PlayerFiles{Data: big}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("oversize err=%v", err)
	}
	// Legacy opaque bytes remain accepted by validation.
	if err := ValidatePlayerFilesSnapshot([]byte("legacy-opaque")); err != nil {
		t.Fatalf("legacy validation: %v", err)
	}
}

func TestPlayerFilesEncodeRejectsMalformedAndTruncated(t *testing.T) {
	b, err := EncodePlayerFiles(PlayerFiles{Data: []byte("d"), Stats: []byte("s")})
	if err != nil {
		t.Fatal(err)
	}
	for _, cut := range []int{8, 12, len(b) - 1} {
		if _, _, err := DecodePlayerFiles(b[:cut]); err == nil {
			t.Fatalf("truncated %d accepted", cut)
		}
	}
}
