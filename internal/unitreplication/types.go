// Package unitreplication implements W4 replication over the W3 per-unit
// local store: owner Source deltas, durable Follower catch-up/resync, and a
// read-only in-memory Replica. It never issues leases/fences or becomes an
// authority; W1 remains authoritative for ownership/epoch, W2 for route/readiness.
package unitreplication

import (
	"errors"

	"github.com/WeaveryMC/loom/internal/unitstore"
)

var (
	ErrInvalid          = errors.New("invalid replication request")
	ErrIdentityMismatch = errors.New("replication unit/world identity mismatch")
	ErrEpochMismatch    = errors.New("replication ownership epoch mismatch")
	ErrFence            = errors.New("replication authority_version is stale/fenced")
	ErrGap              = errors.New("replication sequence gap/out-of-order batch")
	ErrNeedResync       = errors.New("replication follower needs snapshot resync")
	ErrSnapshotRequired = errors.New("replication source requires snapshot resync")
	ErrChecksum         = errors.New("replication checksum mismatch")
	ErrNotAuthoritative = errors.New("read-only replica is not authoritative")
	ErrNotDurable       = errors.New("read-only replica is not durable and cannot recover")
	ErrFailed           = errors.New("replication stream failed closed; resync required")
)

type Identity struct {
	UnitID           string `json:"unit_id"`
	World            string `json:"world"`
	OwnershipEpoch   uint64 `json:"ownership_epoch"`
	AuthorityVersion uint64 `json:"authority_version"`
}

func (id Identity) validate() error {
	if id.UnitID == "" || id.World == "" || id.OwnershipEpoch == 0 || id.AuthorityVersion == 0 {
		return ErrInvalid
	}
	return nil
}

func (id Identity) storeIdentity() unitstore.Identity {
	return unitstore.Identity{UnitID: id.UnitID, World: id.World, OwnershipEpoch: id.OwnershipEpoch}
}

// Batch mirrors one committed W3 WAL batch (same records/seq/checksum).
type Batch struct {
	FirstSeq  uint64             `json:"first_seq"`
	CommitSeq uint64             `json:"commit_seq"`
	Records   []unitstore.Record `json:"records"`
	Checksum  string             `json:"checksum"`
}

// Delta is the replication unit of work: contiguous W3 batches after FromSeq.
type Delta struct {
	Identity Identity `json:"identity"`
	FromSeq  uint64   `json:"from_seq"`
	ToSeq    uint64   `json:"to_seq"`
	Batches  []Batch  `json:"batches"`
	Checksum string   `json:"checksum"`
}

// Ack is the follower/replica acknowledgement. NeedResync means no partial
// application is acked; caller must resync from a snapshot.
type Ack struct {
	Identity   Identity `json:"identity"`
	Seq        uint64   `json:"seq"`
	Checksum   string   `json:"checksum"`
	Applied    bool     `json:"applied"`
	NeedResync bool     `json:"need_resync"`
	Reason     string   `json:"reason,omitempty"`
	Lag        uint64   `json:"lag"`
}

func validateDeltaIdentity(d Identity, f Identity) error {
	if d.UnitID != f.UnitID || d.World != f.World {
		return ErrIdentityMismatch
	}
	if d.OwnershipEpoch != f.OwnershipEpoch {
		return ErrEpochMismatch
	}
	if d.AuthorityVersion < f.AuthorityVersion {
		return ErrFence
	}
	return nil
}

func ackNeedResync(id Identity, seq uint64, checksum string, reason string) Ack {
	return Ack{Identity: id, Seq: seq, Checksum: checksum, Applied: false, NeedResync: true, Reason: reason}
}
