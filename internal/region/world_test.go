package region

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMinecraftWorldIDAndStoragePath(t *testing.T) {
	store, err := NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	worker, err := NewWorker("node-a", store)
	if err != nil {
		t.Fatal(err)
	}
	id := ID{World: "minecraft:overworld", X: 0, Z: 0}
	if _, err := worker.Acquire(context.Background(), id, time.Minute); err != nil {
		t.Fatal(err)
	}
	path := store.snapshotPath(id)
	if !strings.Contains(path, string(filepath.Separator)+"minecraft%3Aoverworld"+string(filepath.Separator)) {
		t.Fatalf("world was not escaped in storage path: %s", path)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"../world", "minecraft:../world", "minecraft/overworld", "minecraft:the_nether/.."} {
		if err := (ID{World: invalid}).Validate(); err == nil {
			t.Fatalf("unsafe world was accepted: %q", invalid)
		}
	}
}
