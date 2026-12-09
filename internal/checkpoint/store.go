package checkpoint

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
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
	payloadPath := store.payloadPath(metadata.ID)
	receiptPath := store.receiptPath(metadata.ID)
	for _, path := range []string{metadataPath, payloadPath, receiptPath} {
		exists, err := pathExists(path)
		if err != nil {
			return Metadata{}, err
		}
		if exists {
			return Metadata{}, ErrAlreadyExists
		}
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
	published, err := publishPayload(payloadPath, payload)
	if err != nil {
		return Metadata{}, err
	}
	committed := false
	defer func() {
		if !committed && published {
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
	payload, err := store.readPayload(ctx, metadata)
	if err != nil {
		return Metadata{}, nil, err
	}
	return metadata, payload, nil
}

// verifyPayload checks that the committed payload still matches its immutable metadata.
func (store *Store) verifyPayload(ctx context.Context, metadata Metadata) error {
	_, err := store.readPayload(ctx, metadata)
	return err
}

// readPayload reads and verifies the payload for validated metadata.
// The caller must hold a store read or write lock.
func (store *Store) readPayload(ctx context.Context, metadata Metadata) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	payload, err := os.ReadFile(store.payloadPath(metadata.ID))
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(payload)
	if metadata.Checksum != hex.EncodeToString(digest[:]) {
		return nil, ErrChecksum
	}
	if int64(len(payload)) != metadata.Size {
		return nil, ErrInvalid
	}
	return payload, nil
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
	_, err := publishPayload(path, payload)
	return err
}

// publishPayload reports whether this call created the canonical payload. Callers
// must not clean up a pre-existing file after a no-clobber collision.
func publishPayload(path string, payload []byte) (bool, error) {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return false, fmt.Errorf("create checkpoint directory: %w", err)
	}
	file, err := os.CreateTemp(directory, ".payload-*")
	if err != nil {
		return false, fmt.Errorf("create checkpoint payload: %w", err)
	}
	temporary := file.Name()
	defer func() { _ = os.Remove(temporary) }()
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return false, fmt.Errorf("set checkpoint payload permissions: %w", err)
	}
	if err := writeAll(file, payload); err != nil {
		_ = file.Close()
		return false, fmt.Errorf("write checkpoint payload: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return false, fmt.Errorf("sync checkpoint payload: %w", err)
	}
	if err := file.Close(); err != nil {
		return false, fmt.Errorf("close checkpoint payload: %w", err)
	}
	// Linking is an atomic no-clobber publication: the canonical payload name
	// either appears complete or not at all, and never replaces an existing file.
	if err := os.Link(temporary, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, ErrAlreadyExists
		}
		return false, fmt.Errorf("publish checkpoint payload: %w", err)
	}
	if err := syncDirectory(directory); err != nil {
		_ = os.Remove(path)
		return false, fmt.Errorf("sync checkpoint directory: %w", err)
	}
	return true, nil
}

func writeAll(file *os.File, payload []byte) error {
	for len(payload) > 0 {
		written, err := file.Write(payload)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		payload = payload[written:]
	}
	return nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func pathExists(path string) (bool, error) {
	_, err := os.Stat(path)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, os.ErrNotExist):
		return false, nil
	default:
		return false, err
	}
}
