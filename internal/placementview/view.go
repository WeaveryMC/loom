// Package placementview exposes a read-only coordinator placement view for the
// ingress route service. It reads coordinator metadata and the failover unit
// configuration on a co-located host and serves a revisioned projection. It is
// not a mutation or authority API; production can host the same view inside or
// behind the coordinator with an authenticated read-only identity.
package placementview

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/WeaveryMC/loom/internal/coordinator"
	"github.com/WeaveryMC/loom/internal/ingress"
)

// Config configures the read-only placement projection.
type Config struct {
	MetadataPath       string
	FailoverConfigPath string
	StaleMillis        int64
	Now                func() time.Time
}

type failoverConfig struct {
	Units []failoverUnit `json:"units"`
}

type failoverUnit struct {
	Name            string              `json:"name"`
	Worlds          []string            `json:"worlds"`
	X               int                 `json:"x"`
	Z               int                 `json:"z"`
	ExtraFootprints []failoverFootprint `json:"extra_footprints"`
}

type failoverFootprint struct {
	X int `json:"x"`
	Z int `json:"z"`
}

func (config Config) now() time.Time {
	if config.Now != nil {
		return config.Now()
	}
	return time.Now()
}

// Build reads the coordinator metadata and failover unit configuration and
// returns a validated, revisioned placement view. Main 3x3 footprints and
// extras come from the failover units; extra footprints are marked for the
// route engine as non-tick/WorldStore domains.
func Build(config Config) (ingress.PlacementView, error) {
	if strings.TrimSpace(config.MetadataPath) == "" || strings.TrimSpace(config.FailoverConfigPath) == "" {
		return ingress.PlacementView{}, errors.New("metadata path and failover config path are required")
	}
	if config.StaleMillis < ingress.MinStaleMillis || config.StaleMillis > ingress.MaxStaleMillis {
		return ingress.PlacementView{}, fmt.Errorf("stale_ms must be %d..%d", ingress.MinStaleMillis, ingress.MaxStaleMillis)
	}
	metadata, err := coordinator.LoadMetadata(config.MetadataPath)
	if err != nil {
		return ingress.PlacementView{}, fmt.Errorf("load coordinator metadata: %w", err)
	}
	raw, err := os.ReadFile(config.FailoverConfigPath)
	if err != nil {
		return ingress.PlacementView{}, fmt.Errorf("read failover config: %w", err)
	}
	var failover failoverConfig
	if err := json.Unmarshal(raw, &failover); err != nil {
		return ingress.PlacementView{}, fmt.Errorf("decode failover config: %w", err)
	}
	if len(failover.Units) == 0 {
		return ingress.PlacementView{}, errors.New("failover config has no units")
	}
	units := make([]ingress.UnitFootprint, 0)
	seenUnitNames := make(map[string]struct{}, len(failover.Units))
	for unitIndex, unit := range failover.Units {
		if strings.TrimSpace(unit.Name) == "" {
			return ingress.PlacementView{}, fmt.Errorf("units[%d]: name is required", unitIndex)
		}
		if _, exists := seenUnitNames[unit.Name]; exists {
			return ingress.PlacementView{}, fmt.Errorf("units[%d]: duplicate unit name %q", unitIndex, unit.Name)
		}
		seenUnitNames[unit.Name] = struct{}{}
		if len(unit.Worlds) == 0 {
			return ingress.PlacementView{}, fmt.Errorf("units[%d]: worlds are required", unitIndex)
		}
		seenWorlds := make(map[string]struct{}, len(unit.Worlds))
		extras := make([]ingress.FootprintCenter, 0, len(unit.ExtraFootprints))
		for _, extra := range unit.ExtraFootprints {
			extras = append(extras, ingress.FootprintCenter{X: extra.X, Z: extra.Z})
		}
		for _, world := range unit.Worlds {
			if _, exists := seenWorlds[world]; exists {
				return ingress.PlacementView{}, fmt.Errorf("units[%d]: duplicate world %q", unitIndex, world)
			}
			seenWorlds[world] = struct{}{}
			units = append(units, ingress.UnitFootprint{
				Unit: unit.Name, World: world, MainX: unit.X, MainZ: unit.Z,
				ExtraFootprints: append([]ingress.FootprintCenter(nil), extras...),
			})
		}
	}
	placements := make([]ingress.PlacementRecord, 0, len(metadata.Placements))
	for _, placement := range metadata.Placements {
		placements = append(placements, ingress.PlacementRecord{
			World: placement.World, X: placement.X, Z: placement.Z,
			OwnerNodeID: placement.OwnerNodeID, Generation: placement.Generation, State: string(placement.State),
		})
	}
	now := config.now()
	view := ingress.PlacementView{
		SchemaVersion: ingress.PlacementViewSchemaVersion,
		Units:         units, Placements: placements,
		ObservedAtMillis: now.UnixMilli(), StaleMillis: config.StaleMillis,
	}
	revision, err := revisionFor(units, placements)
	if err != nil {
		return ingress.PlacementView{}, err
	}
	view.Revision = revision
	if _, err := ingress.ValidatePlacementView(view, now); err != nil {
		return ingress.PlacementView{}, err
	}
	return view, nil
}

// revisionFor computes a deterministic content revision over units and
// placements (sorted copies; metadata checksum/term are not required for a
// content revision).
func revisionFor(units []ingress.UnitFootprint, placements []ingress.PlacementRecord) (string, error) {
	sortedUnits := append([]ingress.UnitFootprint(nil), units...)
	for index := range sortedUnits {
		sortedUnits[index].ExtraFootprints = append([]ingress.FootprintCenter(nil), sortedUnits[index].ExtraFootprints...)
		sort.Slice(sortedUnits[index].ExtraFootprints, func(i, j int) bool {
			if sortedUnits[index].ExtraFootprints[i].X != sortedUnits[index].ExtraFootprints[j].X {
				return sortedUnits[index].ExtraFootprints[i].X < sortedUnits[index].ExtraFootprints[j].X
			}
			return sortedUnits[index].ExtraFootprints[i].Z < sortedUnits[index].ExtraFootprints[j].Z
		})
	}
	sort.Slice(sortedUnits, func(i, j int) bool {
		if sortedUnits[i].World != sortedUnits[j].World {
			return sortedUnits[i].World < sortedUnits[j].World
		}
		if sortedUnits[i].MainX != sortedUnits[j].MainX {
			return sortedUnits[i].MainX < sortedUnits[j].MainX
		}
		if sortedUnits[i].MainZ != sortedUnits[j].MainZ {
			return sortedUnits[i].MainZ < sortedUnits[j].MainZ
		}
		return sortedUnits[i].Unit < sortedUnits[j].Unit
	})
	sortedPlacements := append([]ingress.PlacementRecord(nil), placements...)
	sort.Slice(sortedPlacements, func(i, j int) bool {
		if sortedPlacements[i].World != sortedPlacements[j].World {
			return sortedPlacements[i].World < sortedPlacements[j].World
		}
		if sortedPlacements[i].X != sortedPlacements[j].X {
			return sortedPlacements[i].X < sortedPlacements[j].X
		}
		return sortedPlacements[i].Z < sortedPlacements[j].Z
	})
	payload := struct {
		Units      []ingress.UnitFootprint   `json:"units"`
		Placements []ingress.PlacementRecord `json:"placements"`
	}{Units: sortedUnits, Placements: sortedPlacements}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("encode placement revision: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}
