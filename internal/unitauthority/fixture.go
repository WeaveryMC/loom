package unitauthority

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"
)

const (
	Player1       = "00000000-0000-0000-0000-000000000001"
	Player2       = "00000000-0000-0000-0000-000000000002"
	Player3       = "00000000-0000-0000-0000-000000000003"
	FixtureWorld  = "minecraft:overworld"
	MaxHStaleness = 250 * time.Millisecond
	RegionChunks  = 64
)

func fixtureChecksum(label string) string {
	sum := sha256.Sum256([]byte("b1-w05-h-baseline:" + label))
	return hex.EncodeToString(sum[:])
}

func fixtureHalo(cx, cz int) []Region {
	out := make([]Region, 0, 9)
	for x := cx - 1; x <= cx+1; x++ {
		for z := cz - 1; z <= cz+1; z++ {
			out = append(out, Region{X: x, Z: z})
		}
	}
	return out
}

// FixedPlans returns the frozen W0.5 H fixture: U1 core (100,100), U2 core
// (104,100), each H=3x3; U1 H is x/z 99..101, U2 H is x 103..105/z 99..101.
// T and H are disjoint between the two units (gap at x=102).
func FixedPlans(acquiredAt time.Time) (UnitPlan, UnitPlan) {
	u1 := UnitPlan{
		UnitID: "U1", World: FixtureWorld, Shape: "1x1",
		CoreRegions: []Region{{X: 100, Z: 99}}, // replaced below
		HaloRegions: fixtureHalo(100, 100),
		Owner:       "node-a", PlacementGeneration: 1,
		Players: []string{Player1, Player2}, Entities: []string{"E1"},
		HBaseline: HBaseline{Source: "authority-snapshot:U1:1", Epoch: 1, Sequence: 1, Checksum: fixtureChecksum("U1"),
			SnapshotRef: "snapshot://U1/halo/v1", AcquiredAt: acquiredAt, MaxStaleness: MaxHStaleness, Available: true},
	}
	u1.CoreRegions = []Region{{X: 100, Z: 100}}
	u2 := UnitPlan{
		UnitID: "U2", World: FixtureWorld, Shape: "1x1",
		CoreRegions: []Region{{X: 104, Z: 100}},
		HaloRegions: fixtureHalo(104, 100),
		Owner:       "node-b", PlacementGeneration: 1,
		Players: []string{Player3}, Entities: nil,
		HBaseline: HBaseline{Source: "authority-snapshot:U2:1", Epoch: 1, Sequence: 1, Checksum: fixtureChecksum("U2"),
			SnapshotRef: "snapshot://U2/halo/v1", AcquiredAt: acquiredAt, MaxStaleness: MaxHStaleness, Available: true},
	}
	return u1, u2
}

func FixtureOverlap(u1, u2 UnitPlan) bool {
	return overlaps(unitAll(Unit{CoreRegions: u1.CoreRegions, HaloRegions: u1.HaloRegions}), unitAll(Unit{CoreRegions: u2.CoreRegions, HaloRegions: u2.HaloRegions}))
}

func FixtureCounts(u Unit) (haloRegions, haloChunks, hOnlyRegions, hOnlyChunks int) {
	haloRegions = len(u.HaloRegions)
	haloChunks = haloRegions * RegionChunks
	core := regionSet(u.CoreRegions)
	hOnly := 0
	for _, r := range u.HaloRegions {
		if !core[r] {
			hOnly++
		}
	}
	return haloRegions, haloChunks, hOnly, hOnly * RegionChunks
}

// ValidateHRead is the W0.5 read-only baseline check. H is only H\\T, must be
// available, not stale, epoch-matched and within the unit halo; H writes fail.
func ValidateHRead(unit Unit, baseline HBaseline, now time.Time, requested Region) error {
	if !baseline.Available || baseline.Source == "" || baseline.Checksum == "" || baseline.SnapshotRef == "" {
		return ErrHUnavailable
	}
	if baseline.MaxStaleness <= 0 || now.Sub(baseline.AcquiredAt) > baseline.MaxStaleness {
		return ErrHExpired
	}
	if baseline.Epoch != unit.OwnershipEpoch || baseline.Sequence == 0 {
		return ErrHEpoch
	}
	if regionSet(unit.CoreRegions)[requested] {
		return ErrHOutOfRange
	}
	if !regionSet(unit.HaloRegions)[requested] {
		return ErrHOutOfRange
	}
	return nil
}

func HWrite(region Region) error {
	_ = region
	return ErrHWriteDenied
}

func (b HBaseline) String() string {
	return fmt.Sprintf("source=%s epoch=%d seq=%d checksum=%s snapshot=%s max_staleness=%s available=%v",
		b.Source, b.Epoch, b.Sequence, b.Checksum, b.SnapshotRef, b.MaxStaleness, b.Available)
}
