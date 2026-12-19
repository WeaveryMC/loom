package coordinator

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/WeaveryMC/loom/internal/roles"
)

type Coordinator struct {
	nodeID string
	store  Store
}

func Open(nodeID string, store Store) (*Coordinator, error) {
	if nodeID == "" {
		return nil, errors.New("node ID is required")
	}
	if store == nil {
		return nil, errors.New("metadata store is required")
	}
	return &Coordinator{nodeID: nodeID, store: store}, nil
}

func Initialize(nodeID string, store Store) (*Coordinator, error) {
	coordinator, err := Open(nodeID, store)
	if err != nil {
		return nil, err
	}
	if _, err := store.Load(context.Background()); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		metadata := Metadata{
			FormatVersion: FormatVersion,
			Term:          1,
			Leader:        nodeID,
			State:         Leader,
			ConfigVersion: 1,
		}
		if err := store.Save(context.Background(), metadata); err != nil {
			return nil, err
		}
	}
	return coordinator, nil
}

func (coordinator *Coordinator) Status(ctx context.Context) (Metadata, error) {
	return coordinator.store.Load(ctx)
}

func (coordinator *Coordinator) Update(ctx context.Context, desired roles.DesiredState) error {
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return err
	}
	if current.State != Leader {
		return fmt.Errorf("node %s is not leader in term %d", current.Leader, current.Term)
	}
	if desired.ConfigVersion < current.ConfigVersion {
		return errors.New("desired config version is older than current")
	}
	if err := desired.Validate(); err != nil {
		return err
	}
	current.ConfigVersion = desired.ConfigVersion
	current.Assignments = append([]roles.Assignment(nil), desired.Assignments...)
	return coordinator.store.Save(ctx, current)
}

// UpdatePlacement persists a desired Region owner with generation fencing and
// leader-only writes. Repeating the current record is idempotent; any other
// same-generation value is rejected. A new Region must start at generation 1.
func (coordinator *Coordinator) UpdatePlacement(ctx context.Context, placement Placement) (Metadata, error) {
	if err := placement.Validate(); err != nil {
		return Metadata{}, err
	}
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return Metadata{}, err
	}
	if current.State != Leader {
		return Metadata{}, fmt.Errorf("node %s is not leader in term %d", current.Leader, current.Term)
	}
	index := -1
	for i := range current.Placements {
		if current.Placements[i].Key() == placement.Key() {
			index = i
			break
		}
	}
	if index < 0 {
		if placement.Generation != 1 {
			return Metadata{}, errors.New("new placement generation must be 1")
		}
		current.Placements = append(current.Placements, placement)
	} else {
		existing := current.Placements[index]
		if placement.Generation < existing.Generation {
			return Metadata{}, fmt.Errorf("placement %s generation %d is older than %d",
				placement.Key(), placement.Generation, existing.Generation)
		}
		if placement.Generation == existing.Generation {
			if existing == placement {
				return current, nil
			}
			return Metadata{}, fmt.Errorf("placement %s generation %d conflicts with the current owner/state",
				placement.Key(), placement.Generation)
		}
		if placement.Generation != existing.Generation+1 {
			return Metadata{}, fmt.Errorf("placement %s generation must advance by exactly one from %d",
				placement.Key(), existing.Generation)
		}
		current.Placements[index] = placement
	}
	if err := validatePlacements(current.Placements); err != nil {
		return Metadata{}, fmt.Errorf("validate placements: %w", err)
	}
	if err := current.seal(); err != nil {
		return Metadata{}, err
	}
	if err := current.validate(); err != nil {
		return Metadata{}, err
	}
	if err := coordinator.store.Save(ctx, current); err != nil {
		return Metadata{}, err
	}
	return current, nil
}

// MoveFootprint atomically assigns the complete 3x3 tick footprint around
// (world, x, z) to one owner/state. Existing records advance generation once;
// missing records start at generation 1. The final metadata is validated as a
// single transaction, so overlapping footprints cannot be left half-moved.
func (coordinator *Coordinator) MoveFootprint(ctx context.Context, world string, x, z int,
	owner string, state PlacementState) (Metadata, error) {
	target := Placement{World: world, X: x, Z: z, OwnerNodeID: owner, Generation: 1, State: state}
	if err := target.Validate(); err != nil {
		return Metadata{}, err
	}
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return Metadata{}, err
	}
	if current.State != Leader {
		return Metadata{}, fmt.Errorf("node %s is not leader in term %d", current.Leader, current.Term)
	}
	byRegion := make(map[string]int, len(current.Placements))
	for i := range current.Placements {
		byRegion[current.Placements[i].Key()] = i
	}
	changed := 0
	for _, center := range Footprint(world, x, z) {
		if index, exists := byRegion[center.String()]; exists {
			existing := current.Placements[index]
			if existing.OwnerNodeID == owner && existing.State == state {
				continue
			}
			updated := existing
			updated.OwnerNodeID = owner
			updated.State = state
			updated.Generation = existing.Generation + 1
			current.Placements[index] = updated
			changed++
			continue
		}
		current.Placements = append(current.Placements, Placement{
			World: center.World, X: center.X, Z: center.Z, OwnerNodeID: owner, Generation: 1, State: state,
		})
		changed++
	}
	if changed == 0 {
		return current, nil
	}
	if err := validatePlacements(current.Placements); err != nil {
		return Metadata{}, fmt.Errorf("validate placements: %w", err)
	}
	if err := current.seal(); err != nil {
		return Metadata{}, err
	}
	if err := current.validate(); err != nil {
		return Metadata{}, err
	}
	if err := coordinator.store.Save(ctx, current); err != nil {
		return Metadata{}, err
	}
	return current, nil
}

func (coordinator *Coordinator) Backup(ctx context.Context, path string) error {
	metadata, err := coordinator.store.Load(ctx)
	if err != nil {
		return err
	}
	return writeMetadata(path, metadata)
}

func (coordinator *Coordinator) Restore(ctx context.Context, path string) error {
	backup, err := readMetadata(path)
	if err != nil {
		return err
	}
	current, err := coordinator.store.Load(ctx)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if backup.Term < current.Term {
		return fmt.Errorf("backup term %d is older than current term %d", backup.Term, current.Term)
	}
	backup.Leader = coordinator.nodeID
	backup.State = Standby
	return coordinator.store.Save(ctx, backup)
}

func (coordinator *Coordinator) Promote(ctx context.Context) error {
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return err
	}
	if current.State != Standby {
		return errors.New("promote is only allowed from standby")
	}
	current.State = Leader
	return coordinator.store.Save(ctx, current)
}

func (coordinator *Coordinator) PrepareMigration(ctx context.Context, target string) (Migration, error) {
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return Migration{}, err
	}
	if current.State != Leader {
		return Migration{}, errors.New("only the current leader can prepare migration")
	}
	if target == coordinator.nodeID {
		return Migration{}, errors.New("migration target must differ from source")
	}
	token, err := newToken()
	if err != nil {
		return Migration{}, err
	}
	migration := Migration{
		FormatVersion: FormatVersion,
		Term:          current.Term,
		Token:         token,
		Source:        coordinator.nodeID,
		Target:        target,
		Snapshot:      current,
	}
	current.State = Migrating
	if err := coordinator.store.Save(ctx, current); err != nil {
		return Migration{}, err
	}
	return migration, nil
}

func (coordinator *Coordinator) JoinMigration(ctx context.Context, migration Migration) error {
	if err := migration.validate(); err != nil {
		return err
	}
	if migration.Activated {
		return errors.New("cannot join an activated migration")
	}
	if migration.Target != coordinator.nodeID {
		return errors.New("migration target does not match this node")
	}
	current, err := coordinator.store.Load(ctx)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if current.Term > migration.Term {
		return errors.New("migration term is older than current term")
	}
	if current.State == Leader || current.State == Migrating {
		return errors.New("target is already leader or migrating")
	}
	migration.Snapshot.Leader = coordinator.nodeID
	migration.Snapshot.State = Standby
	return coordinator.store.Save(ctx, migration.Snapshot)
}

func (coordinator *Coordinator) ActivateMigration(ctx context.Context, migration Migration) (Migration, error) {
	if err := migration.validate(); err != nil {
		return Migration{}, err
	}
	if migration.Activated {
		return Migration{}, errors.New("migration was already activated")
	}
	if migration.Target != coordinator.nodeID {
		return Migration{}, errors.New("migration target does not match this node")
	}
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return Migration{}, err
	}
	if current.Term != migration.Term || current.State != Standby {
		return Migration{}, errors.New("target did not join the migration as standby")
	}
	migration.Activated = true
	current.Term = migration.Term + 1
	current.Leader = coordinator.nodeID
	current.State = Leader
	if err := coordinator.store.Save(ctx, current); err != nil {
		return Migration{}, err
	}
	return migration, nil
}

func (coordinator *Coordinator) CompleteMigration(ctx context.Context, migration Migration) error {
	if err := migration.validate(); err != nil {
		return err
	}
	if !migration.Activated {
		return errors.New("cannot complete before target activation")
	}
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return err
	}
	if current.Term != migration.Term || current.State != Migrating || current.Leader != migration.Source {
		return errors.New("source is not stopped in the expected migration term")
	}
	current.Term = migration.Term + 1
	current.State = Follower
	return coordinator.store.Save(ctx, current)
}

func (coordinator *Coordinator) AbortMigration(ctx context.Context, migration Migration) error {
	if err := migration.validate(); err != nil {
		return err
	}
	if migration.Activated {
		return errors.New("cannot abort after target activation")
	}
	current, err := coordinator.store.Load(ctx)
	if err != nil {
		return err
	}
	if current.Term != migration.Term {
		return errors.New("migration term does not match current term")
	}
	switch current.State {
	case Migrating:
		if current.Leader != migration.Source {
			return errors.New("source does not match migration")
		}
		current.Term = migration.Term + 1
		current.State = Leader
	case Standby:
		if current.Leader != migration.Target {
			return errors.New("target does not match migration")
		}
		current.Term = migration.Term + 1
		current.State = Follower
	default:
		return errors.New("node is not participating in migration")
	}
	return coordinator.store.Save(ctx, current)
}
