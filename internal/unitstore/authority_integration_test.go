package unitstore_test

import (
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitstore"
)

// W1 CreateUnit/Bootstrap -> W3 per-unit directory/identity boundary. The
// authority control store and the unit's local store are separate files; W3
// does not use the authority bbolt for unit data.
func TestW1CreateUnitToUnitStoreIdentity(t *testing.T) {
	root := t.TempDir()
	auth, err := unitauthority.Open(root, []byte("w3-integration-seed"), unitauthority.Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer auth.Close()
	if err := auth.Recover(); err != nil {
		t.Fatal(err)
	}
	p1, _ := unitauthority.FixedPlans(time.Now())
	if _, err := auth.CreateUnit("authority", "create-u1", p1); err != nil {
		t.Fatal(err)
	}
	unit, err := auth.BootstrapUnit("authority", "boot-u1", "U1", "node-a")
	if err != nil {
		t.Fatal(err)
	}
	dir, err := unitstore.UnitDir(root, unit.UnitID)
	if err != nil {
		t.Fatal(err)
	}
	us, err := unitstore.Open(dir, unitstore.Identity{UnitID: unit.UnitID, World: unit.World, OwnershipEpoch: unit.OwnershipEpoch})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := us.Commit([]unitstore.Record{{Region: unitstore.Region{X: 100, Z: 100}, Cell: "c1", OpID: "op1", Type: "chunk", Payload: []byte("unit-data")}}); err != nil {
		t.Fatal(err)
	}
	if err := us.Close(); err != nil {
		t.Fatal(err)
	}
	// Reopen with the W1 ownership epoch; old epoch is rejected.
	if _, err := unitstore.Open(dir, unitstore.Identity{UnitID: unit.UnitID, World: unit.World, OwnershipEpoch: unit.OwnershipEpoch + 1}); err == nil {
		t.Fatal("epoch mismatch accepted")
	}
	us2, err := unitstore.Open(dir, unitstore.Identity{UnitID: unit.UnitID, World: unit.World, OwnershipEpoch: unit.OwnershipEpoch})
	if err != nil {
		t.Fatal(err)
	}
	defer us2.Close()
	rec := us2.Recovery()
	if rec.CommittedSeq != 1 || len(rec.Records) != 1 || string(rec.Records[0].Payload) != "unit-data" {
		t.Fatalf("unit store recovery: %+v", rec)
	}
}
