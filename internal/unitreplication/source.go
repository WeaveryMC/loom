package unitreplication

import (
	"crypto/sha256"
	"encoding/hex"
	"sync"

	"github.com/WeaveryMC/loom/internal/unitstore"
)

// Source is the owner-side replication driver for one W3 unit store. It must
// be attached before commits are made (or callers resync from a snapshot):
// only batches committed through Source are tracked for delta replication.
type Source struct {
	mu       sync.Mutex
	store    *unitstore.Store
	identity Identity
	baseSeq  uint64
	batches  []Batch
	seq      uint64
	checksum string
	failed   bool
}

func NewSource(store *unitstore.Store, identity Identity) (*Source, error) {
	if store == nil || identity.validate() != nil {
		return nil, ErrInvalid
	}
	m := store.Manifest()
	if m.UnitID != identity.UnitID || m.World != identity.World {
		return nil, ErrIdentityMismatch
	}
	if m.OwnershipEpoch != identity.OwnershipEpoch {
		return nil, ErrEpochMismatch
	}
	return &Source{store: store, identity: identity, baseSeq: m.CommittedSeq, seq: m.CommittedSeq, checksum: m.CommittedChecksum}, nil
}

func (s *Source) Identity() Identity { s.mu.Lock(); defer s.mu.Unlock(); return s.identity }
func (s *Source) Seq() uint64        { s.mu.Lock(); defer s.mu.Unlock(); return s.seq }
func (s *Source) Checksum() string   { s.mu.Lock(); defer s.mu.Unlock(); return s.checksum }
func (s *Source) Dir() string        { return s.store.Dir() }

func (s *Source) Lag(followerSeq uint64) uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if followerSeq >= s.seq {
		return 0
	}
	return s.seq - followerSeq
}

func (s *Source) Commit(records []unitstore.Record) (unitstore.CommitResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return unitstore.CommitResult{}, ErrFailed
	}
	normalized := make([]unitstore.Record, len(records))
	for i, r := range records {
		rec := r
		rec.Payload = append([]byte(nil), r.Payload...)
		sum := sha256.Sum256(rec.Payload)
		rec.PayloadHash = hex.EncodeToString(sum[:])
		normalized[i] = rec
	}
	res, err := s.store.Commit(normalized)
	if err != nil {
		return unitstore.CommitResult{}, err
	}
	batchRecords := make([]unitstore.Record, len(normalized))
	for i, r := range normalized {
		rec := r
		rec.Seq = res.FirstSeq + uint64(i)
		batchRecords[i] = rec
	}
	s.batches = append(s.batches, Batch{FirstSeq: res.FirstSeq, CommitSeq: res.CommitSeq, Records: batchRecords, Checksum: res.Checksum})
	s.seq = res.CommitSeq
	s.checksum = res.Checksum
	return res, nil
}

func (s *Source) Checkpoint(payload []byte) (unitstore.CheckpointInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return unitstore.CheckpointInfo{}, ErrFailed
	}
	return s.store.Checkpoint(payload)
}

// Delta returns contiguous tracked batches strictly after afterSeq. If the
// requested position is older than the attached base sequence or falls inside
// an untracked range, the caller must resync from a snapshot.
func (s *Source) Delta(afterSeq uint64) (Delta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return Delta{}, ErrFailed
	}
	if afterSeq < s.baseSeq {
		return Delta{}, ErrSnapshotRequired
	}
	if afterSeq > s.seq {
		return Delta{}, ErrInvalid
	}
	if afterSeq == s.seq {
		return Delta{Identity: s.identity, FromSeq: afterSeq, ToSeq: s.seq, Checksum: s.checksum}, nil
	}
	out := make([]Batch, 0)
	expected := afterSeq + 1
	for _, b := range s.batches {
		if b.CommitSeq <= afterSeq {
			continue
		}
		if b.FirstSeq != expected {
			return Delta{}, ErrSnapshotRequired
		}
		out = append(out, b)
		expected = b.CommitSeq + 1
	}
	if len(out) == 0 {
		return Delta{}, ErrSnapshotRequired
	}
	return Delta{Identity: s.identity, FromSeq: afterSeq, ToSeq: s.seq, Batches: out, Checksum: out[len(out)-1].Checksum}, nil
}
