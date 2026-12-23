package unitauthority

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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

// HManifest follows the W0 fixture manifest shape: one entry per H\\T Region,
// fixed fields, and a checksum over the canonical manifest entries.
type HManifestEntry struct {
	Region         Region `json:"region"`
	Available      bool   `json:"available"`
	Source         string `json:"source"`
	Epoch          uint64 `json:"epoch"`
	Sequence       uint64 `json:"sequence"`
	Checksum       string `json:"checksum"`
	SnapshotRef    string `json:"snapshot_ref"`
	AcquiredAtMs   int64  `json:"acquired_at_ms"`
	MaxStalenessMs int64  `json:"max_staleness_ms"`
}

type HManifest struct {
	FixtureVersion      string           `json:"fixture_version"`
	UnitID              string           `json:"unit_id"`
	World               string           `json:"world"`
	OwnershipEpoch      uint64           `json:"ownership_epoch"`
	PlacementGeneration uint64           `json:"placement_generation"`
	ManifestChecksum    string           `json:"manifest_checksum"`
	GeneratedAtMs       int64            `json:"generated_at_ms"`
	Entries             []HManifestEntry `json:"entries"`
}

const W0FixtureVersion = "t110-b1-h-fixture-v1"

func manifestEntries(unit Unit, baseline HBaseline, now time.Time) ([]HManifestEntry, error) {
	core := regionSet(unit.CoreRegions)
	entries := []HManifestEntry{}
	for _, r := range unit.HaloRegions {
		if core[r] {
			continue
		}
		sum := sha256.Sum256([]byte("b1-w05-h-entry:" + baseline.Checksum + ":" + fmt.Sprintf("%d,%d", r.X, r.Z)))
		entries = append(entries, HManifestEntry{Region: r, Available: baseline.Available, Source: baseline.Source, Epoch: baseline.Epoch,
			Sequence: baseline.Sequence, Checksum: hex.EncodeToString(sum[:]), SnapshotRef: baseline.SnapshotRef,
			AcquiredAtMs: baseline.AcquiredAt.UnixMilli(), MaxStalenessMs: baseline.MaxStaleness.Milliseconds()})
	}
	// stable sort by x then z
	for i := 1; i < len(entries); i++ {
		for j := i; j > 0 && (entries[j].Region.X < entries[j-1].Region.X || (entries[j].Region.X == entries[j-1].Region.X && entries[j].Region.Z < entries[j-1].Region.Z)); j-- {
			entries[j], entries[j-1] = entries[j-1], entries[j]
		}
	}
	if len(entries) != 8 {
		return nil, ErrHOutOfRange
	}
	_ = now
	return entries, nil
}

func manifestChecksum(m HManifest) (string, error) {
	copyM := m
	copyM.ManifestChecksum = ""
	b, err := json.Marshal(copyM)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// GenerateHManifest fixes the H baseline manifest at authority reservation/handoff.
func GenerateHManifest(unit Unit, baseline HBaseline, now time.Time) (HManifest, error) {
	return generateHManifestForWorld(unit, baseline, FixtureWorld, now)
}

func generateHManifestForWorld(unit Unit, baseline HBaseline, world string, now time.Time) (HManifest, error) {
	if world == "" {
		world = FixtureWorld
	}
	if unit.World != world || len(unit.CoreRegions) != 1 || len(unit.HaloRegions) != 9 {
		return HManifest{}, ErrHOutOfRange
	}
	entries, err := manifestEntries(unit, baseline, now)
	if err != nil {
		return HManifest{}, err
	}
	m := HManifest{FixtureVersion: W0FixtureVersion, UnitID: unit.UnitID, World: unit.World, OwnershipEpoch: unit.OwnershipEpoch,
		PlacementGeneration: unit.PlacementGeneration, GeneratedAtMs: now.UnixMilli(), Entries: entries}
	m.ManifestChecksum, err = manifestChecksum(m)
	if err != nil {
		return HManifest{}, err
	}
	return m, nil
}

func (m HManifest) Verify() error {
	if m.World != FixtureWorld {
		return ErrInvalid
	}
	return m.verifyCommon()
}

func (m HManifest) verifyCommon() error {
	if m.FixtureVersion != W0FixtureVersion || m.UnitID == "" || m.World == "" || m.OwnershipEpoch == 0 || m.GeneratedAtMs == 0 {
		return ErrInvalid
	}
	if len(m.Entries) != 8 {
		return ErrHOutOfRange
	}
	seen := map[Region]bool{}
	for _, e := range m.Entries {
		if seen[e.Region] {
			return ErrInvalid
		}
		seen[e.Region] = true
		if e.Source == "" || e.Checksum == "" || e.SnapshotRef == "" || e.MaxStalenessMs <= 0 {
			return ErrHUnavailable
		}
	}
	want, err := manifestChecksum(m)
	if err != nil || want != m.ManifestChecksum {
		return ErrInvalid
	}
	return nil
}

// VerifyForUnit additionally checks that the manifest covers exactly the
// unit's H\T regions and matches its identity/epoch.
func (m HManifest) VerifyForUnit(unit Unit) error {
	if err := m.verifyCommon(); err != nil {
		return err
	}
	if m.UnitID != unit.UnitID || m.World != unit.World || m.OwnershipEpoch != unit.OwnershipEpoch {
		return ErrHEpoch
	}
	core := regionSet(unit.CoreRegions)
	expected := map[Region]bool{}
	for _, r := range unit.HaloRegions {
		if !core[r] {
			expected[r] = true
		}
	}
	seen := map[Region]bool{}
	for _, e := range m.Entries {
		if !expected[e.Region] || seen[e.Region] {
			return ErrHOutOfRange
		}
		seen[e.Region] = true
	}
	if len(seen) != len(expected) || len(seen) != 8 {
		return ErrHOutOfRange
	}
	return nil
}

// ValidateHManifestRead validates a manifest entry for an H\\T read.
func ValidateHManifestRead(m HManifest, unit Unit, now time.Time, requested Region) error {
	if err := m.VerifyForUnit(unit); err != nil {
		return err
	}
	if m.UnitID != unit.UnitID || m.World != unit.World || m.OwnershipEpoch != unit.OwnershipEpoch {
		return ErrHEpoch
	}
	if regionSet(unit.CoreRegions)[requested] {
		return ErrHOutOfRange
	}
	if !regionSet(unit.HaloRegions)[requested] {
		return ErrHOutOfRange
	}
	for _, e := range m.Entries {
		if e.Region != requested {
			continue
		}
		if !e.Available {
			return ErrHUnavailable
		}
		if e.MaxStalenessMs <= 0 || now.Sub(time.UnixMilli(e.AcquiredAtMs)) > time.Duration(e.MaxStalenessMs)*time.Millisecond {
			return ErrHExpired
		}
		if e.Epoch != unit.OwnershipEpoch || e.Sequence == 0 {
			return ErrHEpoch
		}
		return nil
	}
	return ErrHOutOfRange
}
