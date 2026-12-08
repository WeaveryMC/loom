package region

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/WeaveryMC/loom/internal/persist"
)

type Store interface {
	Load(ctx context.Context, id ID) (Snapshot, error)
	SaveSnapshot(ctx context.Context, snapshot Snapshot) error
	AppendUpdate(ctx context.Context, update Update) error
	UpdatesSince(ctx context.Context, id ID, epoch, sequence uint64) ([]Update, error)
}

type FileStore struct {
	root string
	mu   sync.Mutex
}

func NewFileStore(root string) (*FileStore, error) {
	if root == "" {
		return nil, errors.New("region store root is required")
	}
	return &FileStore{root: root}, nil
}

func worldDirectory(world string) string {
	if !strings.Contains(world, ":") {
		return world
	}
	return strings.ReplaceAll(url.PathEscape(world), ":", "%3A")
}

func (store *FileStore) snapshotPath(id ID) string {
	return filepath.Join(store.root, worldDirectory(id.World), fmt.Sprintf("%d_%d", id.X, id.Z), "snapshot.json")
}

func (store *FileStore) updatesPath(id ID) string {
	return filepath.Join(store.root, worldDirectory(id.World), fmt.Sprintf("%d_%d", id.X, id.Z), "updates.jsonl")
}

func (store *FileStore) Load(ctx context.Context, id ID) (Snapshot, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.loadUnlocked(id)
}

func (store *FileStore) loadUnlocked(id ID) (Snapshot, error) {
	var snapshot Snapshot
	if err := persist.ReadJSON(store.snapshotPath(id), &snapshot); err != nil {
		return Snapshot{}, err
	}
	if snapshot.Region != id {
		return Snapshot{}, errors.New("snapshot region mismatch")
	}
	if err := snapshot.validate(); err != nil {
		return Snapshot{}, err
	}
	return snapshot, nil
}

func (store *FileStore) SaveSnapshot(_ context.Context, snapshot Snapshot) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.saveUnlocked(snapshot)
}

func (store *FileStore) saveUnlocked(snapshot Snapshot) error {
	if err := snapshot.seal(); err != nil {
		return err
	}
	if err := snapshot.validate(); err != nil {
		return err
	}
	return persist.WriteJSON(store.snapshotPath(snapshot.Region), snapshot)
}

func (store *FileStore) AppendUpdate(ctx context.Context, update Update) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if err := update.validate(); err != nil {
		return err
	}
	snapshot, err := store.loadUnlocked(update.Region)
	if err != nil {
		return err
	}
	if snapshot.Epoch != update.Epoch {
		return errors.New("update epoch does not match current snapshot")
	}
	if update.Sequence != snapshot.Sequence+1 {
		return fmt.Errorf("update sequence gap: got %d, want %d", update.Sequence, snapshot.Sequence+1)
	}
	file, err := os.OpenFile(store.updatesPath(update.Region), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(file).Encode(update); err != nil {
		_ = file.Close()
		return fmt.Errorf("append update: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync update: %w", err)
	}
	if err := file.Close(); err != nil {
		return err
	}
	if snapshot.Chunks == nil {
		snapshot.Chunks = make(map[string][]byte)
	}
	snapshot.Chunks[update.Key] = append([]byte(nil), update.Data...)
	snapshot.Sequence = update.Sequence
	return store.saveUnlocked(snapshot)
}

func (store *FileStore) UpdatesSince(_ context.Context, id ID, epoch, sequence uint64) ([]Update, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	snapshot, err := store.loadUnlocked(id)
	if err != nil {
		return nil, err
	}
	if snapshot.Epoch != epoch {
		return nil, errors.New("requested epoch does not match current snapshot")
	}
	if sequence > snapshot.Sequence {
		return nil, fmt.Errorf("requested sequence %d is after current sequence %d", sequence, snapshot.Sequence)
	}
	if sequence == snapshot.Sequence {
		return []Update{}, nil
	}
	file, err := os.Open(store.updatesPath(id))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	updates := make([]Update, 0)
	for decoder.More() {
		var update Update
		if err := decoder.Decode(&update); err != nil {
			return nil, fmt.Errorf("decode update: %w", err)
		}
		if err := update.validate(); err != nil {
			return nil, err
		}
		if update.Sequence <= sequence {
			continue
		}
		if update.Region != id || update.Epoch != epoch {
			return nil, errors.New("update region or epoch mismatch")
		}
		updates = append(updates, update)
	}
	if len(updates) == 0 || updates[0].Sequence != sequence+1 {
		return nil, fmt.Errorf("update log has a gap after sequence %d", sequence)
	}
	for index := 1; index < len(updates); index++ {
		if updates[index].Sequence != updates[index-1].Sequence+1 {
			return nil, errors.New("update log is not contiguous")
		}
	}
	return updates, nil
}
