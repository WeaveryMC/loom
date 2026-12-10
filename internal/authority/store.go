package authority

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"

	"github.com/WeaveryMC/loom/internal/persist"
	"github.com/WeaveryMC/loom/internal/region"
)

// Store holds the exclusive process lock for a single primary's local directory.
type Store struct {
	root string
	mu   sync.RWMutex
	lock *os.File
	rows [64]sync.Mutex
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
	return &Store{root: root, lock: lock}, nil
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

// withRegion holds the same order boundary for lease transitions and durable writes.
func (store *Store) withRegion(ctx context.Context, id region.ID, use func(record) (record, error)) (record, error) {
	if err := id.Validate(); err != nil {
		return record{}, err
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.lock == nil {
		return record{}, errors.New("Region authority store is closed")
	}
	row := &store.rows[crc32.ChecksumIEEE([]byte(id.String()))%uint32(len(store.rows))]
	row.Lock()
	defer row.Unlock()
	if err := ctx.Err(); err != nil {
		return record{}, err
	}
	current, err := store.load(id)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return record{}, err
	}
	return use(current)
}

func (store *Store) update(ctx context.Context, id region.ID, update func(record) (record, error)) (record, error) {
	return store.withRegion(ctx, id, func(current record) (record, error) {
		next, err := update(current)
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
		if next.Checksum == current.Checksum {
			return current, nil
		}
		if err := next.validate(); err != nil {
			return record{}, err
		}
		if err := ctx.Err(); err != nil {
			return record{}, err
		}
		if err := persist.WriteJSON(store.path(id), next); err != nil {
			return record{}, err
		}
		return next, nil
	})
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

func (store *Store) path(id region.ID) string {
	world := fmt.Sprintf("%x", sha256.Sum256([]byte(id.World)))
	return filepath.Join(store.root, world, fmt.Sprintf("%d_%d", id.X, id.Z), "authority.json")
}
