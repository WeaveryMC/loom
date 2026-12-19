package coordinator

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type Store interface {
	Load(ctx context.Context) (Metadata, error)
	Save(ctx context.Context, metadata Metadata) error
}

type FileStore struct {
	path string
}

func NewFileStore(path string) (*FileStore, error) {
	if path == "" {
		return nil, errors.New("metadata path is required")
	}
	return &FileStore{path: path}, nil
}

func (store *FileStore) Load(_ context.Context) (Metadata, error) {
	return readMetadata(store.path)
}

func (store *FileStore) Save(_ context.Context, metadata Metadata) error {
	if err := metadata.seal(); err != nil {
		return err
	}
	if err := metadata.validate(); err != nil {
		return err
	}
	return writeMetadata(store.path, metadata)
}

// LoadMetadata validates and reads a coordinator metadata file for external
// consumers such as the Region authority placement source.
func LoadMetadata(path string) (Metadata, error) {
	return readMetadata(path)
}

func readMetadata(path string) (Metadata, error) {
	file, err := os.Open(path)
	if err != nil {
		return Metadata{}, err
	}
	defer file.Close()
	decoder := json.NewDecoder(file)
	decoder.DisallowUnknownFields()
	var metadata Metadata
	if err := decoder.Decode(&metadata); err != nil {
		return Metadata{}, fmt.Errorf("decode metadata: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return Metadata{}, errors.New("multiple JSON values are not allowed")
	}
	if err := metadata.validate(); err != nil {
		return Metadata{}, fmt.Errorf("validate metadata: %w", err)
	}
	return metadata, nil
}

func writeMetadata(path string, metadata Metadata) error {
	return writeAtomicJSON(path, metadata)
}

func writeAtomicJSON(path string, value any) error {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return fmt.Errorf("create metadata directory: %w", err)
	}
	file, err := os.CreateTemp(directory, ".metadata-*")
	if err != nil {
		return fmt.Errorf("create metadata temporary file: %w", err)
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return fmt.Errorf("set metadata permissions: %w", err)
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(value); err != nil {
		_ = file.Close()
		return fmt.Errorf("encode metadata: %w", err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return fmt.Errorf("sync metadata: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close metadata: %w", err)
	}
	if err := os.Rename(temporary, path); err != nil {
		return fmt.Errorf("replace metadata: %w", err)
	}
	if directoryHandle, err := os.Open(directory); err == nil {
		_ = directoryHandle.Sync()
		_ = directoryHandle.Close()
	}
	return nil
}
