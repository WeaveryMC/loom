package coordinator

import (
	"errors"
	"fmt"
	"regexp"

	"github.com/WeaveryMC/loom/internal/region"
)

// PlacementState describes the coordinator's intended ownership of a Region center.
type PlacementState string

const (
	PlacementPlanned  PlacementState = "planned"
	PlacementActive   PlacementState = "active"
	PlacementDraining PlacementState = "draining"
)

var placementNodeIDPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

// Placement is the persisted desired owner of one Region center. It is not an
// authority lease: the worker must still acquire and fence the Region's epoch.
type Placement struct {
	World       string         `json:"world"`
	X           int            `json:"x"`
	Z           int            `json:"z"`
	OwnerNodeID string         `json:"owner_node_id"`
	Generation  uint64         `json:"generation"`
	State       PlacementState `json:"state"`
}

func (placement Placement) Key() string {
	return fmt.Sprintf("%s/%d/%d", placement.World, placement.X, placement.Z)
}

func (placement Placement) Region() region.ID {
	return region.ID{World: placement.World, X: placement.X, Z: placement.Z}
}

func (placement Placement) Validate() error {
	if err := placement.Region().Validate(); err != nil {
		return err
	}
	if !placementNodeIDPattern.MatchString(placement.OwnerNodeID) {
		return fmt.Errorf("invalid owner node id %q", placement.OwnerNodeID)
	}
	if placement.Generation == 0 {
		return errors.New("placement generation must be positive")
	}
	switch placement.State {
	case PlacementPlanned, PlacementActive, PlacementDraining:
	default:
		return fmt.Errorf("invalid placement state %q", placement.State)
	}
	return nil
}

// Placements that overlap the same 3x3 tick footprint must agree on the owner;
// otherwise two nodes could acquire write epochs into the same footprint.
func validatePlacements(placements []Placement) error {
	byRegion := make(map[string]Placement, len(placements))
	for _, placement := range placements {
		if err := placement.Validate(); err != nil {
			return fmt.Errorf("placement %s: %w", placement.Key(), err)
		}
		if _, exists := byRegion[placement.Key()]; exists {
			return fmt.Errorf("duplicate placement %s", placement.Key())
		}
		byRegion[placement.Key()] = placement
	}
	for _, placement := range placements {
		for dx := -2; dx <= 2; dx++ {
			for dz := -2; dz <= 2; dz++ {
				if dx == 0 && dz == 0 {
					continue
				}
				neighborKey := fmt.Sprintf("%s/%d/%d", placement.World, placement.X+dx, placement.Z+dz)
				neighbor, exists := byRegion[neighborKey]
				if exists && neighbor.OwnerNodeID != placement.OwnerNodeID {
					return fmt.Errorf("placements %s and %s overlap a 3x3 footprint with different owners",
						placement.Key(), neighbor.Key())
				}
			}
		}
	}
	return nil
}

// Footprint returns the 3x3 Region centers touched by a tick at (x,z).
func Footprint(world string, x, z int) []region.ID {
	centers := make([]region.ID, 0, 9)
	for dx := -1; dx <= 1; dx++ {
		for dz := -1; dz <= 1; dz++ {
			centers = append(centers, region.ID{World: world, X: x + dx, Z: z + dz})
		}
	}
	return centers
}

// FootprintOwner returns the common owner of all nine placements for a center.
// It returns ok=false until the entire footprint is assigned and consistent.
func FootprintOwner(placements []Placement, world string, x, z int) (string, bool) {
	byRegion := make(map[string]Placement, len(placements))
	for _, placement := range placements {
		byRegion[placement.Key()] = placement
	}
	owner := ""
	for _, center := range Footprint(world, x, z) {
		placement, exists := byRegion[center.String()]
		if !exists {
			return "", false
		}
		if owner == "" {
			owner = placement.OwnerNodeID
		} else if placement.OwnerNodeID != owner {
			return "", false
		}
	}
	return owner, true
}
