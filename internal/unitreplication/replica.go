package unitreplication

import (
	"sync"

	"github.com/WeaveryMC/loom/internal/unitstore"
)

// Replica is a read-only, in-memory projection. It has no directory, WAL,
// checkpoint, recovery, lease or write authority. It is not a durable follower
// and must never be used as an authoritative read source.
type Replica struct {
	mu       sync.Mutex
	identity Identity
	records  []unitstore.Record
	seq      uint64
	checksum string
}

func NewReplica(identity Identity) (*Replica, error) {
	if identity.validate() != nil {
		return nil, ErrInvalid
	}
	return &Replica{identity: identity}, nil
}

func (r *Replica) Identity() Identity    { r.mu.Lock(); defer r.mu.Unlock(); return r.identity }
func (r *Replica) Seq() uint64           { r.mu.Lock(); defer r.mu.Unlock(); return r.seq }
func (r *Replica) Checksum() string      { r.mu.Lock(); defer r.mu.Unlock(); return r.checksum }
func (r *Replica) Authoritative() bool   { return false }
func (r *Replica) Durable() bool         { return false }
func (r *Replica) Recover() error        { return ErrNotDurable }
func (r *Replica) AuthorizeWrite() error { return ErrNotAuthoritative }

func (r *Replica) Lag(leaderSeq uint64) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if leaderSeq <= r.seq {
		return 0
	}
	return leaderSeq - r.seq
}

func (r *Replica) ApplyDelta(d Delta) (Ack, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := validateDeltaIdentity(d.Identity, r.identity); err != nil {
		return ackNeedResync(r.identity, r.seq, r.checksum, "identity"), err
	}
	if d.FromSeq != r.seq {
		return ackNeedResync(r.identity, r.seq, r.checksum, "gap"), ErrGap
	}
	expected := r.seq + 1
	checksum := r.checksum
	nextRecords := append([]unitstore.Record(nil), r.records...)
	for _, b := range d.Batches {
		if len(b.Records) == 0 || b.FirstSeq != expected || b.CommitSeq != b.FirstSeq+uint64(len(b.Records))-1 {
			return ackNeedResync(r.identity, r.seq, r.checksum, "gap"), ErrGap
		}
		if err := verifyBatchRecords(b); err != nil {
			return ackNeedResync(r.identity, r.seq, r.checksum, "batch"), ErrInvalid
		}
		_, got, err := unitstore.EncodeBatch(r.identity.storeIdentity(), b.Records)
		if err != nil {
			return ackNeedResync(r.identity, r.seq, r.checksum, "encode"), ErrInvalid
		}
		if got != b.Checksum {
			return ackNeedResync(r.identity, r.seq, r.checksum, "checksum"), ErrChecksum
		}
		for _, rec := range b.Records {
			cp := rec
			cp.Payload = append([]byte(nil), rec.Payload...)
			nextRecords = append(nextRecords, cp)
		}
		expected = b.CommitSeq + 1
		checksum = b.Checksum
	}
	if len(d.Batches) == 0 {
		if d.ToSeq != 0 && d.ToSeq != r.seq {
			return ackNeedResync(r.identity, r.seq, r.checksum, "gap"), ErrGap
		}
		if d.Checksum != "" && d.Checksum != r.checksum {
			return ackNeedResync(r.identity, r.seq, r.checksum, "checksum"), ErrChecksum
		}
		r.identity.AuthorityVersion = d.Identity.AuthorityVersion
		return Ack{Identity: r.identity, Seq: r.seq, Checksum: r.checksum, Applied: true}, nil
	}
	if d.ToSeq != 0 && d.ToSeq != expected-1 {
		return ackNeedResync(r.identity, r.seq, r.checksum, "to-seq"), ErrGap
	}
	if d.Checksum != "" && d.Checksum != checksum {
		return ackNeedResync(r.identity, r.seq, r.checksum, "checksum"), ErrChecksum
	}
	r.records = nextRecords
	r.seq = expected - 1
	r.checksum = checksum
	r.identity.AuthorityVersion = d.Identity.AuthorityVersion
	return Ack{Identity: r.identity, Seq: r.seq, Checksum: r.checksum, Applied: true}, nil
}

// Read returns copies of in-memory records with Seq > fromSeq. It is a
// read-only projection; no event or lease/fence authority is implied.
func (r *Replica) Read(fromSeq uint64) ([]unitstore.Record, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if fromSeq > r.seq {
		return nil, ErrInvalid
	}
	out := make([]unitstore.Record, 0)
	for _, rec := range r.records {
		if rec.Seq <= fromSeq {
			continue
		}
		cp := rec
		cp.Payload = append([]byte(nil), rec.Payload...)
		out = append(out, cp)
	}
	return out, nil
}
