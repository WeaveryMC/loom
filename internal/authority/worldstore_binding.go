package authority

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/WeaveryMC/loom/internal/persist"
)

const worldStoreBindingName = ".world-store-binding.json"

type worldStoreBinding struct {
	Version int      `json:"version"`
	Pair    [16]byte `json:"pair"`
	Journal [16]byte `json:"journal"`
}

// PrepareWorldStoreDirectory requires separate, non-nested data and lease
// directories before the journal is opened. Both directories must be local.
func (store *Store) PrepareWorldStoreDirectory(directory string) error {
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return err
	}
	leaseDir, err := filepath.EvalSymlinks(store.root)
	if err != nil {
		return err
	}
	journalDir, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return err
	}
	leaseDir, err = filepath.Abs(leaseDir)
	if err != nil {
		return err
	}
	journalDir, err = filepath.Abs(journalDir)
	if err != nil {
		return err
	}
	leaseInfo, err := os.Stat(leaseDir)
	if err != nil {
		return err
	}
	journalInfo, err := os.Stat(journalDir)
	if err != nil {
		return err
	}
	sep := string(filepath.Separator)
	if os.SameFile(leaseInfo, journalInfo) || strings.HasPrefix(leaseDir, journalDir+sep) ||
		strings.HasPrefix(journalDir, leaseDir+sep) {
		return errors.New("WorldStore and Region authority require separate, non-nested directories")
	}
	return nil
}

// WorldStoreBound reports whether startup must reopen, rather than initialize,
// the paired journal. The authority directory's process lock is already held.
func (store *Store) WorldStoreBound() (bool, error) {
	binding, err := readWorldStoreBinding(filepath.Join(store.root, worldStoreBindingName))
	return binding != nil, err
}

// BindWorldStore checks the durable pair before opening either RPC listener.
// The caller holds the journal lock as well as this Store's process lock.
func (store *Store) BindWorldStore(directory string, journal [16]byte) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.lock == nil {
		return errors.New("Region authority store is closed")
	}
	authorityPath := filepath.Join(store.root, worldStoreBindingName)
	leaseBinding, err := readWorldStoreBinding(authorityPath)
	if err != nil {
		return err
	}
	if directory == "" {
		if leaseBinding != nil {
			return errors.New("this Region authority requires its paired --world-store")
		}
		return nil
	}
	if journal == ([16]byte{}) {
		return errors.New("WorldStore instance ID is required")
	}
	dataPath := filepath.Join(directory, worldStoreBindingName)
	dataBinding, err := readWorldStoreBinding(dataPath)
	if err != nil {
		return err
	}
	if leaseBinding == nil {
		if dataBinding != nil {
			return errors.New("WorldStore is paired to a different Region authority")
		}
		leaseBinding = &worldStoreBinding{Version: 1, Journal: journal}
		if _, err := rand.Read(leaseBinding.Pair[:]); err != nil {
			return err
		}
		if err := persistWorldStoreBinding(authorityPath, *leaseBinding); err != nil {
			return err
		}
	}
	if leaseBinding.Journal != journal || dataBinding != nil && *dataBinding != *leaseBinding {
		return errors.New("WorldStore does not match the Region authority's persisted binding")
	}
	if dataBinding == nil {
		// A crash between the two publications is retryable only with the
		// exact journal instance already recorded on the authority side.
		return persistWorldStoreBinding(dataPath, *leaseBinding)
	}
	return nil
}

func readWorldStoreBinding(path string) (*worldStoreBinding, error) {
	var binding worldStoreBinding
	if err := persist.ReadJSON(path, &binding); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("read WorldStore binding: %w", err)
	}
	if binding.Version != 1 || binding.Journal == ([16]byte{}) || binding.Pair == ([16]byte{}) {
		return nil, errors.New("invalid WorldStore binding")
	}
	return &binding, nil
}

func persistWorldStoreBinding(path string, binding worldStoreBinding) error {
	if err := persist.WriteJSON(path, binding); err != nil {
		return fmt.Errorf("persist WorldStore binding: %w", err)
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	if err := errors.Join(directory.Sync(), directory.Close()); err != nil {
		return fmt.Errorf("sync WorldStore binding directory: %w", err)
	}
	return nil
}
