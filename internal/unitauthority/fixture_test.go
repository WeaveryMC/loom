package unitauthority

import (
	"errors"
	"testing"
	"time"
)

func TestFixedHFixtureAndReadOnlyBaseline(t *testing.T) {
	now := time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)
	u1p, u2p := FixedPlans(now)
	if FixtureOverlap(u1p, u2p) {
		t.Fatal("U1/U2 T/H overlap")
	}
	for name, p := range map[string]UnitPlan{"U1": u1p, "U2": u2p} {
		if p.CoreRegions[0] != (Region{X: map[string]int{"U1": 100, "U2": 104}[name], Z: 100}) {
			t.Fatalf("%s core: %+v", name, p.CoreRegions)
		}
		u := Unit{CoreRegions: p.CoreRegions, HaloRegions: p.HaloRegions, OwnershipEpoch: 1}
		hr, hc, hor, hoc := FixtureCounts(u)
		if hr != 9 || hc != 576 || hor != 8 || hoc != 512 {
			t.Fatalf("%s counts: halo=%d/%d hOnly=%d/%d", name, hr, hc, hor, hoc)
		}
	}
	u1 := Unit{CoreRegions: u1p.CoreRegions, HaloRegions: u1p.HaloRegions, OwnershipEpoch: 1, HBaseline: u1p.HBaseline}
	// H\T read is valid at fixture time.
	if err := ValidateHRead(u1, u1p.HBaseline, now, Region{X: 99, Z: 99}); err != nil {
		t.Fatalf("valid H read: %v", err)
	}
	if err := ValidateHRead(u1, u1p.HBaseline, now, Region{X: 100, Z: 100}); !errors.Is(err, ErrHOutOfRange) {
		t.Fatalf("core read must fail out-of-range: %v", err)
	}
	if err := ValidateHRead(u1, u1p.HBaseline, now, Region{X: 110, Z: 100}); !errors.Is(err, ErrHOutOfRange) {
		t.Fatalf("outside read must fail out-of-range: %v", err)
	}
	if err := ValidateHRead(u1, u1p.HBaseline, now.Add(300*time.Millisecond), Region{X: 99, Z: 99}); !errors.Is(err, ErrHExpired) {
		t.Fatalf("stale baseline must fail: %v", err)
	}
	b := u1p.HBaseline
	b.Available = false
	if err := ValidateHRead(u1, b, now, Region{X: 99, Z: 99}); !errors.Is(err, ErrHUnavailable) {
		t.Fatalf("unavailable baseline must fail: %v", err)
	}
	b = u1p.HBaseline
	b.Epoch = 2
	if err := ValidateHRead(u1, b, now, Region{X: 99, Z: 99}); !errors.Is(err, ErrHEpoch) {
		t.Fatalf("epoch mismatch must fail: %v", err)
	}
	if err := HWrite(Region{X: 99, Z: 99}); !errors.Is(err, ErrHWriteDenied) {
		t.Fatalf("H write must be denied: %v", err)
	}
}

func TestHManifestEntriesCoverageAndNegative(t *testing.T) {
	now := time.Date(2026, 12, 23, 6, 0, 0, 0, time.UTC)
	u1p, _ := FixedPlans(now)
	unit := Unit{UnitID: "U1", World: FixtureWorld, CoreRegions: u1p.CoreRegions, HaloRegions: u1p.HaloRegions,
		OwnershipEpoch: 1, PlacementGeneration: 1}
	m, err := GenerateHManifest(unit, u1p.HBaseline, now)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Verify(); err != nil {
		t.Fatalf("manifest verify: %v", err)
	}
	if len(m.Entries) != 8 {
		t.Fatalf("entries=%d", len(m.Entries))
	}
	core := regionSet(unit.CoreRegions)
	for _, e := range m.Entries {
		if core[e.Region] {
			t.Fatalf("manifest includes core region %+v", e.Region)
		}
	}
	if err := ValidateHManifestRead(m, unit, now, Region{X: 99, Z: 99}); err != nil {
		t.Fatalf("valid manifest read: %v", err)
	}
	if err := ValidateHManifestRead(m, unit, now, Region{X: 100, Z: 100}); !errors.Is(err, ErrHOutOfRange) {
		t.Fatalf("core manifest read: %v", err)
	}
	if err := ValidateHManifestRead(m, unit, now.Add(300*time.Millisecond), Region{X: 99, Z: 99}); !errors.Is(err, ErrHExpired) {
		t.Fatalf("stale manifest read: %v", err)
	}
	bad := m
	bad.Entries = append([]HManifestEntry(nil), m.Entries...)
	bad.Entries[0].Available = false
	if err := ValidateHManifestRead(bad, unit, now, bad.Entries[0].Region); err == nil {
		t.Fatal("unavailable manifest entry accepted")
	}
	// Missing entry must fail closed.
	short := m
	short.Entries = m.Entries[:7]
	if err := short.Verify(); err == nil {
		t.Fatal("incomplete manifest accepted")
	}
}
