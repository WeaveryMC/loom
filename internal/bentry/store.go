package bentry

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	bolt "go.etcd.io/bbolt"
)

var (
	bucketMeta     = []byte("meta")
	bucketNonces   = []byte("nonces")
	bucketLastSeen = []byte("last_seen")
	metaRevision   = []byte("revision")
)

// Store is the durable control-plane store: persistent strictly increasing
// revisions, single-use nonce records and bridge/node last-seen fences. A
// second open of the same path fails closed (single active signer).
type Store struct {
	mu       sync.Mutex
	db       *bolt.DB
	lockFile *os.File
	path     string
	closed   bool
}

// OpenStore opens or creates the durable B control store. It refuses symlink
// paths, takes an exclusive non-blocking lock file and creates 0600 files.
func OpenStore(path string) (*Store, error) {
	if path == "" {
		return nil, fmt.Errorf("%w: empty store path", ErrStoreUnavailable)
	}
	clean := filepath.Clean(path)
	if info, err := os.Lstat(clean); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: store must be a regular non-symlink file", ErrStoreUnavailable)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("%w: store stat: %v", ErrStoreUnavailable, err)
	}
	parent := filepath.Dir(clean)
	if info, err := os.Stat(parent); err != nil || !info.IsDir() {
		return nil, fmt.Errorf("%w: store parent directory unavailable", ErrStoreUnavailable)
	}
	lockFile, err := os.OpenFile(clean+".lock", os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("%w: lock file: %v", ErrStoreUnavailable, err)
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("%w: another control signer holds the store lock", ErrStoreUnavailable)
	}
	db, err := bolt.Open(clean, 0o600, &bolt.Options{Timeout: 50 * time.Millisecond})
	if err != nil {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		return nil, fmt.Errorf("%w: open store: %v", ErrStoreUnavailable, err)
	}
	if err := os.Chmod(clean, 0o600); err != nil {
		_ = db.Close()
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		return nil, fmt.Errorf("%w: store permissions: %v", ErrStoreUnavailable, err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		for _, name := range [][]byte{bucketMeta, bucketNonces, bucketLastSeen} {
			if _, err := tx.CreateBucketIfNotExists(name); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		_ = lockFile.Close()
		return nil, fmt.Errorf("%w: initialize store: %v", ErrStoreUnavailable, err)
	}
	return &Store{db: db, lockFile: lockFile, path: clean}, nil
}

func (s *Store) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var firstErr error
	if s.db != nil {
		if err := s.db.Close(); err != nil {
			firstErr = err
		}
		s.db = nil
	}
	if s.lockFile != nil {
		_ = syscall.Flock(int(s.lockFile.Fd()), syscall.LOCK_UN)
		_ = s.lockFile.Close()
		s.lockFile = nil
	}
	return firstErr
}

func (s *Store) checkLocked() error {
	if s == nil || s.closed || s.db == nil {
		return fmt.Errorf("%w: store closed", ErrStoreUnavailable)
	}
	return nil
}

// NextRevision allocates and persists a strictly increasing uint64 revision.
func (s *Store) NextRevision() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkLocked(); err != nil {
		return 0, err
	}
	var next uint64
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketMeta)
		if b == nil {
			return errors.New("meta bucket missing")
		}
		var current uint64
		if raw := b.Get(metaRevision); raw != nil {
			if len(raw) != 8 {
				return errors.New("corrupt revision record")
			}
			current = binary.BigEndian.Uint64(raw)
		}
		if current == math.MaxUint64 {
			return errors.New("revision exhausted")
		}
		next = current + 1
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], next)
		return b.Put(metaRevision, buf[:])
	})
	if err != nil {
		return 0, fmt.Errorf("%w: allocate revision: %v", ErrStoreUnavailable, err)
	}
	return next, nil
}

// CurrentRevision reads the persisted revision without allocating a new one.
func (s *Store) CurrentRevision() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkLocked(); err != nil {
		return 0, err
	}
	var out uint64
	err := s.db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketMeta)
		if b == nil {
			return errors.New("meta bucket missing")
		}
		raw := b.Get(metaRevision)
		if raw == nil {
			return nil
		}
		if len(raw) != 8 {
			return errors.New("corrupt revision record")
		}
		out = binary.BigEndian.Uint64(raw)
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("%w: read revision: %v", ErrStoreUnavailable, err)
	}
	return out, nil
}

// ConsumeNonce atomically records a nonce once. It returns (true,nil) only if
// the nonce was absent/expired; a live duplicate returns (false,nil). Callers
// must pass a retention expiry at least the replay/TTL window.
func (s *Store) ConsumeNonce(namespace, id string, expiresAtMs, nowMs int64) (bool, error) {
	if namespace == "" || id == "" || containsNUL(namespace) || containsNUL(id) {
		return false, fmt.Errorf("%w: nonce namespace/id", ErrInvalid)
	}
	if expiresAtMs <= nowMs {
		return false, fmt.Errorf("%w: nonce retention must be in the future", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkLocked(); err != nil {
		return false, err
	}
	key := append(append([]byte(namespace), 0), []byte(id)...)
	consumed := false
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketNonces)
		if b == nil {
			return errors.New("nonce bucket missing")
		}
		if raw := b.Get(key); raw != nil {
			if len(raw) != 8 {
				return errors.New("corrupt nonce record")
			}
			if int64(binary.BigEndian.Uint64(raw)) > nowMs {
				return nil // live duplicate: no write, consumed stays false
			}
		}
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(expiresAtMs))
		if err := b.Put(key, buf[:]); err != nil {
			return err
		}
		consumed = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("%w: consume nonce: %v", ErrStoreUnavailable, err)
	}
	return consumed, nil
}

func containsNUL(value string) bool {
	for i := 0; i < len(value); i++ {
		if value[i] == 0 {
			return true
		}
	}
	return false
}

// AcceptLastSeen enforces revision > last seen for a bridge/node consumer and
// persists the accepted fence. An equal/lower/regressed revision is rejected.
func (s *Store) AcceptLastSeen(consumer, controlEpoch string, revision uint64) (bool, error) {
	if !validID(consumer) || !validHex128(controlEpoch) || revision == 0 {
		return false, fmt.Errorf("%w: last-seen arguments", ErrInvalid)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkLocked(); err != nil {
		return false, err
	}
	accepted := false
	err := s.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(bucketLastSeen)
		if b == nil {
			return errors.New("last_seen bucket missing")
		}
		key := []byte(consumer)
		if raw := b.Get(key); raw != nil {
			if len(raw) < 8 {
				return errors.New("corrupt last_seen record")
			}
			if binary.BigEndian.Uint64(raw[:8]) >= revision {
				return nil
			}
		}
		value := make([]byte, 8+len(controlEpoch))
		binary.BigEndian.PutUint64(value[:8], revision)
		copy(value[8:], controlEpoch)
		if err := b.Put(key, value); err != nil {
			return err
		}
		accepted = true
		return nil
	})
	if err != nil {
		return false, fmt.Errorf("%w: update last seen: %v", ErrStoreUnavailable, err)
	}
	return accepted, nil
}

func (s *Store) Path() string {
	if s == nil {
		return ""
	}
	return s.path
}
