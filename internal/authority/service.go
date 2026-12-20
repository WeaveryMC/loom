package authority

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
)

var (
	ErrInvalidRequest    = errors.New("invalid Region authority request")
	ErrMigrationRequired = errors.New("Region handoff is not in the required phase")
	ErrLeaseDraining     = errors.New("previous Region lease is still draining")
	ErrEpochExhausted    = errors.New("Region epoch is exhausted")
)

type Service struct {
	store      *Store
	now        func() time.Time
	placements PlacementSource
}

func NewService(store *Store) (*Service, error) {
	if store == nil {
		return nil, errors.New("Region authority store is required")
	}
	return &Service{store: store, now: time.Now}, nil
}

func (service *Service) Acquire(ctx context.Context, nodeID string, id region.ID, duration time.Duration) (Lease, error) {
	if !ValidNodeID(nodeID) || !validDuration(duration) {
		return Lease{}, ErrInvalidRequest
	}
	if err := service.requirePlacement(ctx, nodeID, id); err != nil {
		return Lease{}, err
	}
	state, err := service.store.update(ctx, id, func(current record) (record, error) {
		now := service.now().UTC()
		if current.State == region.Migrating {
			return record{}, ErrMigrationRequired
		}
		if now.Before(current.ExpiresAt) {
			if current.State != region.Leader {
				return record{}, leaseDraining(current.ExpiresAt)
			}
			if current.Owner != nodeID {
				return record{}, region.ErrNotOwner
			}
			// An Acquire retry never changes the lifetime of an existing grant.
			return current, nil
		}
		if current.Epoch == maxEpoch {
			return record{}, ErrEpochExhausted
		}
		return record{FormatVersion: formatVersion, Region: id,
			Lease: Lease{Epoch: current.Epoch + 1, Owner: nodeID, State: region.Leader, ExpiresAt: now.Add(duration)}}, nil
	})
	return state.Lease, err
}

// ForceHandoff lets a node designated by the current placement immediately fence
// the previous owner (or finish an already-activated handoff). Placement
// enforcement must be active; without it the call fails closed.
func (service *Service) ForceHandoff(ctx context.Context, nodeID string, id region.ID, duration time.Duration) (Lease, error) {
	if !ValidNodeID(nodeID) || !validDuration(duration) {
		return Lease{}, ErrInvalidRequest
	}
	if service.placements == nil {
		return Lease{}, ErrRegionNotAssigned
	}
	if err := service.requirePlacement(ctx, nodeID, id); err != nil {
		return Lease{}, err
	}
	state, err := service.store.update(ctx, id, func(current record) (record, error) {
		now := service.now().UTC()
		if current.State == region.Leader && current.Owner == nodeID && now.Before(current.ExpiresAt) {
			if current.Handoff != nil {
				current.Handoff = nil
			}
			return current, nil
		}
		if current.Epoch == maxEpoch {
			return record{}, ErrEpochExhausted
		}
		return record{FormatVersion: formatVersion, Region: id,
			Lease: Lease{Epoch: current.Epoch + 1, Owner: nodeID, State: region.Leader, ExpiresAt: now.Add(duration)}}, nil
	})
	return state.Lease, err
}

func (service *Service) Renew(ctx context.Context, nodeID string, id region.ID, epoch uint64, duration time.Duration) (Lease, error) {
	if !validActorEpoch(nodeID, epoch) || !validDuration(duration) {
		return Lease{}, ErrInvalidRequest
	}
	state, err := service.store.renew(ctx, id, func(current record) (record, error) {
		if err := current.requireLeader(nodeID, epoch); err != nil {
			return record{}, err
		}
		now := service.now().UTC()
		if !now.Before(current.ExpiresAt) {
			return record{}, region.ErrLeaseExpired
		}
		if expiry := now.Add(duration); expiry.After(current.ExpiresAt) {
			current.ExpiresAt = expiry
		}
		return current, nil
	})
	return state.Lease, err
}

// AuthorizeWrite checks a lease without granting permission to a later write.
func (service *Service) AuthorizeWrite(ctx context.Context, nodeID string, id region.ID, epoch uint64) (Lease, error) {
	if !validActorEpoch(nodeID, epoch) {
		return Lease{}, ErrInvalidRequest
	}
	state, err := service.store.snapshot(ctx, id)
	if err != nil {
		return Lease{}, err
	}
	if err := service.requireWritable(state, nodeID, epoch); err != nil {
		return Lease{}, err
	}
	return state.Lease, nil
}

// LeaderLease returns the caller's live leader lease for id, including the
// active placement when placement enforcement is configured. It is a read-only
// authorization check for protocols (such as player-session takeover) that must
// be fenced by the same Region ownership without moving the Region lease. It
// releases the Region order boundary before returning; callers that must bind a
// follow-up write to the same lease use WithLeaderLease instead.
func (service *Service) LeaderLease(ctx context.Context, nodeID string, id region.ID) (Lease, error) {
	var lease Lease
	err := service.WithLeaderLease(ctx, nodeID, id, func(verified Lease) error {
		lease = verified
		return nil
	})
	if err != nil {
		return Lease{}, err
	}
	return lease, nil
}

// WithLeaderLease verifies the caller's placement and live leader lease for id
// and invokes use while the Region order boundary is held. Ownership
// transitions (ForceHandoff, Acquire, Release, Prepare, Activate, Abort,
// Complete) require the exclusive order boundary, so none can interleave
// between the verification and use. Renewals hold only the writer lock and may
// extend the expiry; they never shorten or move the lease. Implementations must
// treat the verified lease (including its epoch and expiry) as a precondition
// rather than discarding it. use must not reenter Service methods that acquire
// the Region order or writer lock (and must not retain the lease beyond use).
func (service *Service) WithLeaderLease(ctx context.Context, nodeID string, id region.ID, use func(Lease) error) error {
	if !ValidNodeID(nodeID) || id.Validate() != nil || use == nil {
		return ErrInvalidRequest
	}
	if err := service.requirePlacement(ctx, nodeID, id); err != nil {
		return err
	}
	return service.store.withOrder(ctx, id, func(snapshot func() record) error {
		state := snapshot()
		if state.State != region.Leader || state.Owner != nodeID {
			return region.ErrNotOwner
		}
		if !service.now().UTC().Before(state.ExpiresAt) {
			return region.ErrLeaseExpired
		}
		return use(state.Lease)
	})
}

// WithWritableLease holds the Region order boundary until local storage returns.
// The storage operation must call authorize after acquiring its transaction,
// before admitting the write; it must not retain authorize or reenter Service.
func (service *Service) WithWritableLease(ctx context.Context, nodeID string, id region.ID, epoch uint64, use func(authorize func() error) error) error {
	if !validActorEpoch(nodeID, epoch) || use == nil {
		return ErrInvalidRequest
	}
	return service.store.withOrder(ctx, id, func(snapshot func() record) error {
		authorize := func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			return service.requireWritable(snapshot(), nodeID, epoch)
		}
		if err := authorize(); err != nil {
			return err
		}
		return use(authorize)
	})
}

func (service *Service) requireWritable(current record, nodeID string, epoch uint64) error {
	if err := current.requireLeader(nodeID, epoch); err != nil {
		return err
	}
	if !service.now().UTC().Before(current.ExpiresAt) {
		return region.ErrLeaseExpired
	}
	return nil
}

func (service *Service) Release(ctx context.Context, nodeID string, id region.ID, epoch uint64) (Lease, error) {
	if !validActorEpoch(nodeID, epoch) {
		return Lease{}, ErrInvalidRequest
	}
	state, err := service.store.update(ctx, id, func(current record) (record, error) {
		if err := current.requireLeader(nodeID, epoch); err != nil {
			return record{}, err
		}
		// Stopping renewals cannot revoke a grant the worker already cached.
		current.State = region.Follower
		current.Handoff = nil
		return current, nil
	})
	return state.Lease, err
}

func (service *Service) Prepare(ctx context.Context, nodeID string, id region.ID, epoch uint64, target string, duration time.Duration) (Plan, error) {
	if !validActorEpoch(nodeID, epoch) || !ValidNodeID(target) || target == nodeID || !validDuration(duration) {
		return Plan{}, ErrInvalidRequest
	}
	state, err := service.store.update(ctx, id, func(current record) (record, error) {
		if transfer := current.Handoff; current.State == region.Migrating && transfer != nil &&
			current.Epoch-1 == epoch && transfer.Source == nodeID && transfer.Target == target && transfer.Duration == duration {
			return current, nil
		}
		if err := current.requireLeader(nodeID, epoch); err != nil {
			return record{}, err
		}
		if !service.now().Before(current.ExpiresAt) {
			return record{}, region.ErrLeaseExpired
		}
		if current.Epoch == maxEpoch {
			return record{}, ErrEpochExhausted
		}
		current.Epoch++
		current.State = region.Migrating
		current.Handoff = &handoff{Source: nodeID, Target: target, Phase: prepared, DrainUntil: current.ExpiresAt, Duration: duration}
		return current, nil
	})
	if err != nil {
		return Plan{}, err
	}
	return state.plan(), nil
}

func (service *Service) Join(ctx context.Context, nodeID string, plan Plan) (Plan, error) {
	state, err := service.updateHandoff(ctx, nodeID, plan, func(current record, transfer handoff) (record, error) {
		if nodeID != transfer.Target {
			return record{}, region.ErrNotOwner
		}
		if transfer.Phase == activated {
			return record{}, ErrMigrationRequired
		}
		transfer.Phase = joined
		current.Handoff = &transfer
		return current, nil
	})
	if err != nil {
		return Plan{}, err
	}
	return state.plan(), nil
}

func (service *Service) Activate(ctx context.Context, nodeID string, plan Plan) (Plan, error) {
	state, err := service.updateHandoff(ctx, nodeID, plan, func(current record, transfer handoff) (record, error) {
		if nodeID != transfer.Target {
			return record{}, region.ErrNotOwner
		}
		now := service.now().UTC()
		if transfer.Phase == activated {
			if !now.Before(current.ExpiresAt) {
				return record{}, region.ErrLeaseExpired
			}
			return current, nil
		}
		if transfer.Phase != joined {
			return record{}, ErrMigrationRequired
		}
		if now.Before(transfer.DrainUntil) {
			return record{}, leaseDraining(transfer.DrainUntil)
		}
		current.Lease = Lease{Epoch: current.Epoch, Owner: nodeID, State: region.Leader, ExpiresAt: now.Add(transfer.Duration)}
		transfer.Phase = activated
		current.Handoff = &transfer
		return current, nil
	})
	if err != nil {
		return Plan{}, err
	}
	return state.plan(), nil
}

func (service *Service) Complete(ctx context.Context, nodeID string, plan Plan) (Lease, error) {
	state, err := service.updateHandoff(ctx, nodeID, plan, func(current record, transfer handoff) (record, error) {
		if nodeID != transfer.Source {
			return record{}, region.ErrNotOwner
		}
		if transfer.Phase != activated {
			return record{}, ErrMigrationRequired
		}
		current.Handoff = nil
		return current, nil
	})
	return state.Lease, err
}

func (service *Service) Abort(ctx context.Context, nodeID string, plan Plan) (Lease, error) {
	state, err := service.updateHandoff(ctx, nodeID, plan, func(current record, transfer handoff) (record, error) {
		if nodeID != transfer.Source && nodeID != transfer.Target {
			return record{}, region.ErrNotOwner
		}
		if transfer.Phase == activated {
			return record{}, ErrMigrationRequired
		}
		// Keep the reserved epoch and old expiry. A retry of this plan must never
		// act on a later handoff, and an abort must not extend a cached grant.
		current.State = region.Leader
		current.Handoff = nil
		return current, nil
	})
	return state.Lease, err
}

func (service *Service) updateHandoff(ctx context.Context, nodeID string, plan Plan, change func(record, handoff) (record, error)) (record, error) {
	if !validActorEpoch(nodeID, plan.Epoch) || !ValidNodeID(plan.Source) || !ValidNodeID(plan.Target) || plan.Source == plan.Target {
		return record{}, ErrInvalidRequest
	}
	return service.store.update(ctx, plan.Region, func(current record) (record, error) {
		if current.Epoch != plan.Epoch {
			return record{}, region.ErrStaleEpoch
		}
		transfer := current.Handoff
		if transfer == nil || transfer.Source != plan.Source || transfer.Target != plan.Target {
			return record{}, ErrMigrationRequired
		}
		return change(current, *transfer)
	})
}

func (state record) requireLeader(nodeID string, epoch uint64) error {
	if state.Epoch != epoch {
		return region.ErrStaleEpoch
	}
	if state.State != region.Leader || state.Owner != nodeID {
		return region.ErrNotOwner
	}
	return nil
}

func leaseDraining(until time.Time) error {
	return fmt.Errorf("%w until %s", ErrLeaseDraining, until.Format(time.RFC3339Nano))
}

func validActorEpoch(nodeID string, epoch uint64) bool {
	return ValidNodeID(nodeID) && epoch != 0 && epoch <= maxEpoch
}

func validDuration(duration time.Duration) bool {
	return duration >= MinLease && duration <= MaxLease
}
