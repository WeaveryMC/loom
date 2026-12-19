package authority

import (
	"context"
	"errors"

	"github.com/WeaveryMC/loom/internal/region"
)

const (
	PlacementPlanned  = "planned"
	PlacementActive   = "active"
	PlacementDraining = "draining"
)

// Placement is the authority's view of the coordinator's desired Region owner.
type Placement struct {
	Owner      string
	Generation uint64
	State      string
}

// PlacementSource returns the current desired placement of every Region.
type PlacementSource interface {
	Placements(context.Context) (map[region.ID]Placement, error)
}

var ErrRegionNotAssigned = errors.New("Region is not assigned to this node")

// SetPlacementSource enables placement enforcement. A nil source keeps the
// legacy un-fenced behavior used by existing single-node tests.
func (service *Service) SetPlacementSource(source PlacementSource) {
	service.placements = source
}

func (service *Service) requirePlacement(ctx context.Context, nodeID string, id region.ID) error {
	if service.placements == nil {
		return nil
	}
	placements, err := service.placements.Placements(ctx)
	if err != nil {
		return err
	}
	placement, exists := placements[id]
	if !exists || placement.Owner != nodeID || placement.State == PlacementDraining {
		return ErrRegionNotAssigned
	}
	if placement.State != PlacementPlanned && placement.State != PlacementActive {
		return ErrRegionNotAssigned
	}
	return nil
}
