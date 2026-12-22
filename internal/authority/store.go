package authority

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WeaveryMC/loom/internal/committrace"
	"github.com/WeaveryMC/loom/internal/persist"
	"github.com/WeaveryMC/loom/internal/region"
)

// regionAuthority separates the ownership order boundary from lease renewal.
// Every published record, including its handoff, is immutable.
type regionAuthority struct {
	order    sync.RWMutex
	writer   sync.Mutex
	snapshot atomic.Pointer[record]
	dirty    bool // Protected by writer: a published renewal still needs persistence.
}

// Store holds the exclusive process lock for a single primary's local directory.
type Store struct {
	root string
	mu   sync.RWMutex
	lock *os.File

	regions sync.Map // map[region.ID]*regionAuthority; read-optimized for authorization.
	write   func(string, record) error
}

func NewStore(root string) (*Store, error) {
	if root == "" {
		return nil, errors.New("Region authority store root is required")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create Region authority store: %w", err)
	}
	lock, err := lockStore(filepath.Join(root, ".authority.lock"))
	if err != nil {
		return nil, err
	}
	return &Store{root: root, lock: lock, write: writeAuthorityRecord}, nil
}

func (store *Store) Close() error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.lock == nil {
		return nil
	}
	err := store.lock.Close()
	store.lock = nil
	return err
}

// regionForUse keeps Close excluded until the returned release is called.
func (store *Store) regionForUse(id region.ID) (*regionAuthority, func(), error) {
	if err := id.Validate(); err != nil {
		return nil, nil, err
	}
	store.mu.RLock()
	if store.lock == nil {
		store.mu.RUnlock()
		return nil, nil, errors.New("Region authority store is closed")
	}
	cached, ok := store.regions.Load(id)
	if !ok {
		cached, _ = store.regions.LoadOrStore(id, new(regionAuthority))
	}
	return cached.(*regionAuthority), store.mu.RUnlock, nil
}

// snapshot returns the current in-memory authority. Only a cold Region reads
// JSON; warm authorization never touches the filesystem.
func (store *Store) snapshot(ctx context.Context, id region.ID) (record, error) {
	authority, release, err := store.regionForUse(id)
	if err != nil {
		return record{}, err
	}
	defer release()
	if err := ctx.Err(); err != nil {
		return record{}, err
	}
	if current := authority.snapshot.Load(); current != nil {
		return *current, nil
	}
	authority.writer.Lock()
	defer authority.writer.Unlock()
	return store.snapshotLocked(id, authority)
}

// withOrder holds the Region read-order boundary through the storage operation.
// The snapshot callback is allocation-free and performs only an atomic load, so
// it is safe to invoke from inside a bbolt transaction.
func (store *Store) withOrder(ctx context.Context, id region.ID, use func(snapshot func() record) error) error {
	authority, release, err := store.regionForUse(id)
	if err != nil {
		return err
	}
	defer release()
	trace := committrace.From(ctx)
	orderStarted := time.Now()
	authority.order.RLock()
	trace.RecordSince("authority_order_rlock_wait", orderStarted)
	defer authority.order.RUnlock()
	if err := ctx.Err(); err != nil {
		return err
	}

	// Hydrate before entering storage. In particular, no authority file I/O may
	// occur after the caller opens its database transaction.
	if authority.snapshot.Load() == nil {
		authority.writer.Lock()
		_, err = store.snapshotLocked(id, authority)
		authority.writer.Unlock()
		if err != nil {
			return err
		}
	}
	return use(func() record { return *authority.snapshot.Load() })
}

// update serializes an ownership transition after all admitted writes. New
// transition state becomes visible only after it is durable.
func (store *Store) update(ctx context.Context, id region.ID, update func(record) (record, error)) (record, error) {
	authority, release, err := store.regionForUse(id)
	if err != nil {
		return record{}, err
	}
	defer release()
	authority.order.Lock()
	defer authority.order.Unlock()
	authority.writer.Lock()
	defer authority.writer.Unlock()
	return store.updateLocked(ctx, id, authority, update, false)
}

// renew needs only the writer lock. It neither waits for nor blocks the Region
// order boundary used to admit durable writes and ownership transitions.
func (store *Store) renew(ctx context.Context, id region.ID, update func(record) (record, error)) (record, error) {
	authority, release, err := store.regionForUse(id)
	if err != nil {
		return record{}, err
	}
	defer release()
	authority.writer.Lock()
	defer authority.writer.Unlock()
	return store.updateLocked(ctx, id, authority, update, true)
}

func (store *Store) updateLocked(ctx context.Context, id region.ID, authority *regionAuthority, update func(record) (record, error), renewal bool) (record, error) {
	if err := ctx.Err(); err != nil {
		return record{}, err
	}
	current, err := store.snapshotLocked(id, authority)
	if err != nil {
		return record{}, err
	}
	next, err := update(cloneRecord(current))
	if err != nil {
		return record{}, err
	}
	if next.Region != id || next.Epoch < current.Epoch {
		return record{}, errors.New("Region authority update changed the Region or lowered its epoch")
	}
	next.Checksum, err = next.digest()
	if err != nil {
		return record{}, err
	}
	changed := next.Checksum != current.Checksum
	if !changed && !authority.dirty {
		return current, nil
	}
	if changed {
		if err := next.validate(); err != nil {
			return record{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return record{}, err
	}

	if renewal && changed {
		// Publishing first prevents a failed or late renewal write from making the
		// live lease shorter. The writer lock prevents a transition from slipping
		// between this publication and its persistence attempt.
		authority.snapshot.Store(immutableRecord(next))
		authority.dirty = true
	}
	if err := store.write(store.path(id), next); err != nil {
		if renewal {
			// The published extension remains authoritative and dirty. A later
			// renewal or transition retries the complete current record.
			return next, err
		}
		return record{}, err
	}
	if !renewal && changed {
		authority.snapshot.Store(immutableRecord(next))
	}
	authority.dirty = false
	return next, nil
}

// snapshotLocked clones records before exposing them to an update callback.
// The writer lock serializes cold hydration and dirty bookkeeping.
func (store *Store) snapshotLocked(id region.ID, authority *regionAuthority) (record, error) {
	if current := authority.snapshot.Load(); current != nil {
		return cloneRecord(*current), nil
	}
	current, err := store.load(id)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return record{}, err
	}
	authority.snapshot.Store(immutableRecord(current))
	return cloneRecord(current), nil
}

func cloneRecord(state record) record {
	if state.Handoff != nil {
		transfer := *state.Handoff
		state.Handoff = &transfer
	}
	return state
}

func immutableRecord(state record) *record {
	state = cloneRecord(state)
	return &state
}

func (store *Store) load(id region.ID) (record, error) {
	var state record
	if err := persist.ReadJSON(store.path(id), &state); err != nil {
		return record{}, err
	}
	if state.Region != id {
		return record{}, errors.New("authority Region mismatch")
	}
	if err := state.validate(); err != nil {
		return record{}, err
	}
	return state, nil
}

func writeAuthorityRecord(path string, state record) error {
	// WriteJSON performs the file fsync, atomic rename, and directory sync.
	return persist.WriteJSON(path, state)
}

func (store *Store) path(id region.ID) string {
	world := fmt.Sprintf("%x", sha256.Sum256([]byte(id.World)))
	return filepath.Join(store.root, world, fmt.Sprintf("%d_%d", id.X, id.Z), "authority.json")
}
