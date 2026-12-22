package unitstore

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
)

const (
	manifestFile  = "manifest.json"
	walDir        = "wal"
	walFile       = "00000000000000000000.wal"
	checkpointDir = "checkpoints"
	lockFile      = "lock"

	reqCommit     = "commit"
	reqCheckpoint = "checkpoint"
	reqClose      = "close"
)

type request struct {
	kind     string
	records  []Record
	payload  []byte
	size     int
	response chan response
}

type response struct {
	commit     CommitResult
	checkpoint CheckpointInfo
	err        error
}

type Store struct {
	dir      string
	identity Identity
	opts     Options
	hooks    *Hooks

	lock              *os.File
	wal               *os.File
	manifestPath      string
	walPath           string
	checkpointPathDir string

	reqCh    chan *request
	doneCh   chan struct{}
	closed   bool
	mu       sync.RWMutex
	stateMu  sync.RWMutex
	manifest Manifest
	failed   bool
	recovery Recovery

	fsyncCount   atomic.Uint64
	groupCount   atomic.Uint64
	maxGroupSize atomic.Uint64
	closeOnce    sync.Once
	closeErr     error
	closeDone    chan struct{}
}

func Open(dir string, identity Identity, options ...Options) (*Store, error) {
	if dir == "" {
		return nil, ErrInvalid
	}
	if err := identity.Validate(); err != nil {
		return nil, err
	}
	opts := Options{}
	if len(options) > 0 {
		opts = options[0]
	}
	if opts.MaxGroup <= 0 {
		opts.MaxGroup = MaxGroupDefault
	}
	if opts.MaxGroup > 1024 {
		opts.MaxGroup = 1024
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	for _, sub := range []string{walDir, checkpointDir} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			return nil, err
		}
	}
	lock, err := persist.LockDirectory(filepath.Join(dir, lockFile))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrLocked, err)
	}
	cleanupLock := func() {
		if lock != nil {
			_ = lock.Close()
		}
	}
	s := &Store{dir: dir, identity: identity, opts: opts, hooks: opts.Hooks, lock: lock,
		manifestPath: filepath.Join(dir, manifestFile), walPath: filepath.Join(dir, walDir, walFile),
		checkpointPathDir: filepath.Join(dir, checkpointDir), reqCh: make(chan *request, 1024), doneCh: make(chan struct{}), closeDone: make(chan struct{})}
	// Manifest: existing identity must match; a different epoch never auto-rolls back.
	if _, statErr := os.Stat(s.manifestPath); statErr == nil {
		if err := persist.ReadJSON(s.manifestPath, &s.manifest); err != nil {
			cleanupLock()
			return nil, fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
		}
		if s.manifest.FormatVersion != FormatVersion {
			cleanupLock()
			return nil, fmt.Errorf("%w: manifest format", ErrCorrupt)
		}
		if s.manifest.UnitID != identity.UnitID || s.manifest.World != identity.World {
			cleanupLock()
			return nil, ErrIdentityMismatch
		}
		if s.manifest.OwnershipEpoch != identity.OwnershipEpoch {
			cleanupLock()
			return nil, ErrEpochMismatch
		}
	} else if os.IsNotExist(statErr) {
		// A missing manifest with existing WAL/checkpoint data is corruption, not a
		// fresh store. Never initialize a new committed_seq=0 manifest and then
		// truncate committed WAL as if it were an uncommitted tail.
		if existing, dataErr := existingUnitData(dir); dataErr != nil {
			cleanupLock()
			return nil, dataErr
		} else if existing {
			cleanupLock()
			return nil, fmt.Errorf("%w: manifest missing but WAL/checkpoint data exists", ErrCorrupt)
		}
		s.manifest = Manifest{FormatVersion: FormatVersion, UnitID: identity.UnitID, World: identity.World, OwnershipEpoch: identity.OwnershipEpoch}
		if err := persist.WriteJSON(s.manifestPath, s.manifest); err != nil {
			cleanupLock()
			return nil, err
		}
	} else {
		cleanupLock()
		return nil, statErr
	}
	_, walStatErr := os.Stat(s.walPath)
	walExisted := walStatErr == nil
	wal, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		cleanupLock()
		return nil, err
	}
	s.wal = wal
	if !walExisted {
		if err := syncDir(filepath.Join(dir, walDir)); err != nil {
			_ = wal.Close()
			cleanupLock()
			return nil, err
		}
	}
	recovery, err := s.recover()
	if err != nil {
		_ = s.wal.Close()
		cleanupLock()
		return nil, err
	}
	s.recovery = recovery.Recovery
	s.manifest = recovery.manifestForStore()
	if _, err := s.wal.Seek(0, io.SeekEnd); err != nil {
		_ = s.wal.Close()
		cleanupLock()
		return nil, err
	}
	go s.writerLoop()
	return s, nil
}

func (s *Store) Identity() Identity { return s.identity }

// Dir returns the per-unit store directory for replication snapshots (W4).
func (s *Store) Dir() string          { return s.dir }
func (s *Store) FsyncCount() uint64   { return s.fsyncCount.Load() }
func (s *Store) GroupCount() uint64   { return s.groupCount.Load() }
func (s *Store) MaxGroupSize() uint64 { return s.maxGroupSize.Load() }

func (s *Store) Manifest() Manifest {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	return s.manifest
}

func (s *Store) Recovery() Recovery {
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()
	r := s.recovery
	r.CheckpointPayload = append([]byte(nil), r.CheckpointPayload...)
	r.Records = make([]Record, len(s.recovery.Records))
	for i, rec := range s.recovery.Records {
		rec.Payload = append([]byte(nil), rec.Payload...)
		r.Records[i] = rec
	}
	return r
}

func (s *Store) isFailed() bool { s.stateMu.RLock(); defer s.stateMu.RUnlock(); return s.failed }
func (s *Store) markFailed()    { s.stateMu.Lock(); s.failed = true; s.stateMu.Unlock() }

func (s *Store) enqueue(req *request) (response, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return response{}, ErrClosed
	}
	s.reqCh <- req
	s.mu.RUnlock()
	resp := <-req.response
	return resp, nil
}

func (s *Store) Commit(records []Record) (CommitResult, error) {
	if len(records) == 0 || len(records) > MaxBatchRecords {
		return CommitResult{}, ErrInvalid
	}
	norm := make([]Record, len(records))
	for i, r := range records {
		n, err := normalizeRecord(r)
		if err != nil {
			return CommitResult{}, err
		}
		n.Seq = uint64(i + 1)
		norm[i] = n
	}
	raw, _, err := EncodeBatch(s.identity, norm)
	if err != nil {
		// total batch size / per-record validation; reject before queueing
		return CommitResult{}, ErrInvalid
	}
	req := &request{kind: reqCommit, records: norm, size: len(raw), response: make(chan response, 1)}
	resp, err := s.enqueue(req)
	if err != nil {
		return CommitResult{}, err
	}
	return resp.commit, resp.err
}

func (s *Store) Checkpoint(payload []byte) (CheckpointInfo, error) {
	if len(payload) > MaxBatchBytes {
		return CheckpointInfo{}, ErrInvalid
	}
	req := &request{kind: reqCheckpoint, payload: append([]byte(nil), payload...), response: make(chan response, 1)}
	resp, err := s.enqueue(req)
	if err != nil {
		return CheckpointInfo{}, err
	}
	return resp.checkpoint, resp.err
}

func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		<-s.closeDone
		s.mu.RLock()
		err := s.closeErr
		s.mu.RUnlock()
		return err
	}
	s.closed = true
	s.mu.Unlock()
	s.closeOnce.Do(func() {
		s.reqCh <- &request{kind: reqClose, response: make(chan response, 1)}
		<-s.doneCh
		var err error
		if s.lock != nil {
			err = s.lock.Close()
			s.lock = nil
		}
		s.mu.Lock()
		s.closeErr = err
		s.mu.Unlock()
		close(s.closeDone)
	})
	s.mu.RLock()
	err := s.closeErr
	s.mu.RUnlock()
	return err
}

func (s *Store) writerLoop() {
	defer close(s.doneCh)
	var carry *request
	for {
		var first *request
		if carry != nil {
			first = carry
			carry = nil
		} else {
			first = <-s.reqCh
		}
		if first.kind != reqCommit {
			s.handleControl(first)
			if first.kind == reqClose {
				return
			}
			continue
		}
		if s.hooks != nil && s.hooks.GroupWindow > 0 {
			time.Sleep(s.hooks.GroupWindow)
		}
		group := []*request{first}
		groupBytes := first.size
		var control *request
	drain:
		for len(group) < s.opts.MaxGroup {
			select {
			case next := <-s.reqCh:
				if next.kind == reqCommit {
					if groupBytes+next.size > MaxGroupBytes {
						carry = next
						break drain
					}
					group = append(group, next)
					groupBytes += next.size
				} else {
					control = next
					break drain
				}
			default:
				break drain
			}
		}
		s.handleCommitGroup(group)
		if control != nil {
			s.handleControl(control)
			if control.kind == reqClose {
				return
			}
		}
	}
}

func (s *Store) handleControl(req *request) {
	switch req.kind {
	case reqClose:
		if s.wal != nil {
			_ = s.wal.Sync()
			_ = s.wal.Close()
			s.wal = nil
		}
		req.response <- response{}
	case reqCheckpoint:
		req.response <- s.handleCheckpoint(req)
	default:
		req.response <- response{err: ErrInvalid}
	}
}

func (s *Store) ackGroup(group []*request, err error, results []CommitResult) {
	for i, req := range group {
		if err != nil {
			req.response <- response{err: err}
		} else {
			req.response <- response{commit: results[i]}
		}
	}
}

func (s *Store) handleCommitGroup(group []*request) {
	if s.isFailed() {
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	if s.hooks != nil && s.hooks.FailWrite != nil {
		s.markFailed()
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	startOffset, err := s.wal.Seek(0, io.SeekCurrent)
	if err != nil {
		s.markFailed()
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	nextSeq := s.manifest.CommittedSeq
	results := make([]CommitResult, len(group))
	lastChecksum := ""
	written := make([][]byte, 0, len(group))
	for i, req := range group {
		first := nextSeq + 1
		recs := make([]Record, len(req.records))
		for j, r := range req.records {
			r.Seq = first + uint64(j)
			recs[j] = r
		}
		raw, checksum, err := EncodeBatch(s.identity, recs)
		if err != nil {
			s.markFailed()
			s.ackGroup(group, ErrFailed, nil)
			return
		}
		if _, err := s.wal.Write(raw); err != nil {
			_ = s.wal.Truncate(startOffset)
			_, _ = s.wal.Seek(startOffset, io.SeekStart)
			s.markFailed()
			s.ackGroup(group, ErrFailed, nil)
			return
		}
		written = append(written, raw)
		results[i] = CommitResult{FirstSeq: first, CommitSeq: first + uint64(len(recs)) - 1, Count: len(recs), Checksum: checksum}
		nextSeq = results[i].CommitSeq
		lastChecksum = checksum
	}
	if len(written) == 0 {
		s.markFailed()
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	if s.hooks != nil && s.hooks.FailFsync != nil {
		s.markFailed()
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	if err := s.wal.Sync(); err != nil {
		s.markFailed()
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	s.fsyncCount.Add(1)
	if s.hooks != nil && s.hooks.AfterWALFsync != nil {
		if err := s.hooks.AfterWALFsync(); err != nil {
			s.markFailed()
			s.ackGroup(group, ErrFailed, nil)
			return
		}
	}
	nextManifest := s.manifest
	nextManifest.CommittedSeq = nextSeq
	nextManifest.CommittedChecksum = lastChecksum
	if s.hooks != nil && s.hooks.FailManifest != nil {
		s.markFailed()
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	if err := persist.WriteJSON(s.manifestPath, nextManifest); err != nil {
		s.markFailed()
		s.ackGroup(group, ErrFailed, nil)
		return
	}
	s.stateMu.Lock()
	s.manifest = nextManifest
	s.stateMu.Unlock()
	s.groupCount.Add(1)
	for {
		cur := s.maxGroupSize.Load()
		if uint64(len(group)) <= cur || s.maxGroupSize.CompareAndSwap(cur, uint64(len(group))) {
			break
		}
	}
	if s.hooks != nil && s.hooks.OnGroup != nil {
		s.hooks.OnGroup(len(group))
	}
	s.ackGroup(group, nil, results)
}

func (s *Store) handleCheckpoint(req *request) response {
	if s.isFailed() {
		return response{err: ErrFailed}
	}
	if s.manifest.CommittedSeq == 0 {
		return response{err: ErrInvalid}
	}
	if len(req.payload) > MaxBatchBytes {
		return response{err: ErrInvalid}
	}
	raw := encodeCheckpoint(s.identity, s.manifest.CommittedSeq, req.payload)
	file := formatCheckpointFile(s.manifest.CommittedSeq)
	path := filepath.Join(s.checkpointPathDir, file)
	if err := writeAtomicFile(path, raw); err != nil {
		s.markFailed()
		return response{err: ErrFailed}
	}
	sum := sha256.Sum256(req.payload)
	checksum := hex.EncodeToString(sum[:])
	next := s.manifest
	next.CheckpointSeq = s.manifest.CommittedSeq
	next.CheckpointChecksum = checksum
	next.CheckpointFile = file
	next.CheckpointSize = int64(len(raw))
	if s.hooks != nil && s.hooks.FailManifest != nil {
		s.markFailed()
		return response{err: ErrFailed}
	}
	if err := persist.WriteJSON(s.manifestPath, next); err != nil {
		s.markFailed()
		return response{err: ErrFailed}
	}
	s.stateMu.Lock()
	s.manifest = next
	s.stateMu.Unlock()
	return response{checkpoint: CheckpointInfo{Seq: next.CheckpointSeq, Checksum: checksum, File: file, Size: int64(len(raw))}}
}

func writeAtomicFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".checkpoint-*")
	if err != nil {
		return err
	}
	temp := f.Name()
	defer os.Remove(temp)
	if err := f.Chmod(0o600); err != nil {
		_ = f.Close()
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(temp, path); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func existingUnitData(dir string) (bool, error) {
	walEntries, err := os.ReadDir(filepath.Join(dir, walDir))
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	for _, e := range walEntries {
		if e.IsDir() {
			continue
		}
		info, ierr := e.Info()
		if ierr != nil {
			return false, ierr
		}
		if info.Size() > 0 {
			return true, nil
		}
	}
	cpEntries, err := os.ReadDir(filepath.Join(dir, checkpointDir))
	if err != nil && !os.IsNotExist(err) {
		return false, err
	}
	if len(cpEntries) > 0 {
		return true, nil
	}
	return false, nil
}

// RecoveryResult is the durable committed view plus uncommitted tail truncation
// information. It is kept separate from Recovery's exported fields for store
// manifest replacement.
type recoveryInternal struct {
	Recovery
	manifest Manifest
}

func (r recoveryInternal) manifestForStore() Manifest { return r.manifest }
