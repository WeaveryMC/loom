package checkpoint

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
)

type Store struct {
	root  string
	mu    sync.RWMutex
	lock  *os.File
	limit int64
}

func NewStore(root string) (*Store, error) {
	if root == "" {
		return nil, errors.New("checkpoint store root is required")
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, fmt.Errorf("create checkpoint store: %w", err)
	}
	lock, err := persist.LockDirectory(filepath.Join(root, ".checkpoint.lock"))
	if err != nil {
		return nil, err
	}
	return &Store{root: root, lock: lock, limit: MaxPayloadBytes}, nil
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

func (store *Store) Write(ctx context.Context, metadata Metadata, payload []byte) (Metadata, error) {
	if len(payload) == 0 {
		return Metadata{}, ErrInvalid
	}
	if len(payload) > MaxPayloadBytes {
		return Metadata{}, ErrPayloadTooLarge
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.lock == nil {
		return Metadata{}, errors.New("checkpoint store is closed")
	}
	if int64(len(payload)) > store.limit {
		return Metadata{}, ErrPayloadTooLarge
	}
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	if metadata.ID == "" {
		id, err := NewID()
		if err != nil {
			return Metadata{}, fmt.Errorf("create checkpoint ID: %w", err)
		}
		metadata.ID = id
	}
	if !checkpointIDPattern.MatchString(metadata.ID) {
		return Metadata{}, ErrInvalid
	}
	metadataPath := store.metadataPath(metadata.ID)
	if _, err := os.Stat(metadataPath); err == nil {
		return Metadata{}, ErrAlreadyExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return Metadata{}, err
	}
	payloadPath := store.payloadPath(metadata.ID)
	if _, err := os.Stat(payloadPath); err == nil {
		return Metadata{}, ErrAlreadyExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return Metadata{}, err
	}
	if metadata.Size != 0 && metadata.Size != int64(len(payload)) {
		return Metadata{}, ErrInvalid
	}
	metadata.Size = int64(len(payload))
	digest := sha256.Sum256(payload)
	checksum := hex.EncodeToString(digest[:])
	if metadata.Checksum != "" && metadata.Checksum != checksum {
		return Metadata{}, ErrChecksum
	}
	metadata.Checksum = checksum
	if metadata.CreatedAt.IsZero() {
		metadata.CreatedAt = time.Now().UTC()
	} else {
		metadata.CreatedAt = metadata.CreatedAt.UTC()
	}
	if err := metadata.Validate(); err != nil {
		return Metadata{}, err
	}
	if err := writePayload(payloadPath, payload); err != nil {
		return Metadata{}, err
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(payloadPath)
		}
	}()
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	if err := persist.WriteJSON(metadataPath, metadata); err != nil {
		return Metadata{}, err
	}
	committed = true
	return metadata, nil
}

func (store *Store) Read(ctx context.Context, query Query) (Metadata, []byte, error) {
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.lock == nil {
		return Metadata{}, nil, errors.New("checkpoint store is closed")
	}
	return store.read(ctx, query)
}

// read verifies both metadata and payload. The caller must hold a store read or write lock.
func (store *Store) read(ctx context.Context, query Query) (Metadata, []byte, error) {
	metadata, err := store.readMetadata(ctx, query)
	if err != nil {
		return Metadata{}, nil, err
	}
	payload, err := os.ReadFile(store.payloadPath(query.ID))
	if err != nil {
		return Metadata{}, nil, err
	}
	digest := sha256.Sum256(payload)
	if metadata.Checksum != hex.EncodeToString(digest[:]) {
		return Metadata{}, nil, ErrChecksum
	}
	if int64(len(payload)) != metadata.Size {
		return Metadata{}, nil, ErrInvalid
	}
	return metadata, payload, nil
}

// readMetadata validates the query before using its ID in a filesystem path.
// The caller must hold a store read or write lock.
func (store *Store) readMetadata(ctx context.Context, query Query) (Metadata, error) {
	if err := query.validate(); err != nil {
		return Metadata{}, err
	}
	if err := ctx.Err(); err != nil {
		return Metadata{}, err
	}
	var metadata Metadata
	if err := persist.ReadJSON(store.metadataPath(query.ID), &metadata); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Metadata{}, ErrNotFound
		}
		return Metadata{}, err
	}
	if err := metadata.Validate(); err != nil {
		return Metadata{}, err
	}
	if !query.matches(metadata) {
		return Metadata{}, ErrNotFound
	}
	return metadata, nil
}

func (store *Store) metadataPath(id string) string {
	return filepath.Join(store.root, id, "metadata.json")
}

func (store *Store) payloadPath(id string) string {
	return filepath.Join(store.root, id, "payload.nbt")
}

func writePayload(path string, payload []byte) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create checkpoint directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create checkpoint payload: %w", err)
	}
	temporary := file.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(temporary)
		}
	}()
	written, err := file.Write(payload)
	if err != nil || written != len(payload) {
		_ = file.Close()
		if err == nil {
			err = errors.New("short checkpoint payload write")
		}
		return fmt.Errorf("write checkpoint payload: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync checkpoint payload: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close checkpoint payload: %w", err)
	}
	if directoryHandle, err := os.Open(directory); err == nil {
		_ = directoryHandle.Sync()
		_ = directoryHandle.Close()
	}
	committed = true
	return nil
}
