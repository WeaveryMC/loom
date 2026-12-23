package unitauthority

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/persist"
	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

const (
	dbFile              = "unit-authority.db"
	defaultLeaseTTL     = 30 * time.Second
	defaultSafetyMargin = 5 * time.Second
)

var (
	unitsBucket        = []byte("units")
	leasesBucket       = []byte("leases")
	transfersBucket    = []byte("transfers")
	ledgerBucket       = []byte("handoff_ledger")
	entitiesBucket     = []byte("entity_fences")
	regionFencesBucket = []byte("region_fences")
	eventsBucket       = []byte("events")
	metaBucket         = []byte("meta")
	idemBucket         = []byte("idempotency")
)

type Options struct {
	LeaseTTL     time.Duration
	SafetyMargin time.Duration
	// WorldID optionally selects the lab fixture world; empty keeps FixtureWorld.
	WorldID string
}

type Store struct {
	mu                sync.Mutex
	root              string
	db                *bolt.DB
	session           *session.Store
	signer            *TokenSigner
	now               func() time.Time
	leaseTTL          time.Duration
	safetyMargin      time.Duration
	worldID           string
	ready             bool
	lock              *os.File
	faultAfterSession bool
}

func Open(root string, seed []byte, opts Options) (*Store, error) {
	if root == "" {
		return nil, ErrInvalid
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	lock, err := persist.LockDirectory(filepath.Join(root, ".authority.lock"))
	if err != nil {
		return nil, err
	}
	db, err := bolt.Open(filepath.Join(root, dbFile), 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		_ = lock.Close()
		return nil, err
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		for _, b := range [][]byte{unitsBucket, leasesBucket, transfersBucket, ledgerBucket, entitiesBucket, regionFencesBucket, eventsBucket, metaBucket, idemBucket} {
			if _, err := tx.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = db.Close()
		_ = lock.Close()
		return nil, err
	}
	sess, err := session.OpenAtDB(db)
	if err != nil {
		_ = db.Close()
		_ = lock.Close()
		return nil, err
	}
	signer, err := loadOrCreateTokenSigner(root, "b1-w05-authority", seed)
	if err != nil {
		_ = db.Close()
		_ = lock.Close()
		return nil, err
	}
	ttl := opts.LeaseTTL
	if ttl <= 0 {
		ttl = defaultLeaseTTL
	}
	margin := opts.SafetyMargin
	if margin < 0 {
		margin = 0
	}
	if margin == 0 && opts.LeaseTTL == 0 {
		margin = defaultSafetyMargin
	}
	worldID := opts.WorldID
	if worldID == "" {
		worldID = FixtureWorld
	}
	return &Store{root: root, db: db, session: sess, signer: signer, now: time.Now, leaseTTL: ttl, safetyMargin: margin, lock: lock, worldID: worldID}, nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	s.ready = false
	err := s.db.Close()
	s.db = nil
	if s.lock != nil {
		_ = s.lock.Close()
		s.lock = nil
	}
	return err
}

func (s *Store) SetClock(now func() time.Time) { s.mu.Lock(); defer s.mu.Unlock(); s.now = now }
func (s *Store) SetSafetyMargin(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.safetyMargin = d
}
func (s *Store) SetFaultAfterSession(v bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faultAfterSession = v
}
func (s *Store) SessionStore() *session.Store { return s.session }
func (s *Store) Signer() *TokenSigner         { return s.signer }

func (s *Store) nowTime() time.Time { return s.now() }
func (s *Store) requireReady() error {
	if !s.ready {
		return ErrNotReady
	}
	return nil
}

// Recover validates the durable state and only then marks the authority ready.
// No lease, activation or write is served before this returns success.
func (s *Store) Recover() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return ErrNotReady
	}
	err := s.db.View(func(tx *bolt.Tx) error {
		for _, b := range []struct {
			name  []byte
			check func([]byte) error
		}{
			{unitsBucket, func(v []byte) error { var u Unit; return json.Unmarshal(v, &u) }},
			{leasesBucket, func(v []byte) error { var l Lease; return json.Unmarshal(v, &l) }},
			{transfersBucket, func(v []byte) error { var t Transfer; return json.Unmarshal(v, &t) }},
			{ledgerBucket, func(v []byte) error { var l LedgerRecord; return json.Unmarshal(v, &l) }},
			{entitiesBucket, func(v []byte) error { var e EntityFence; return json.Unmarshal(v, &e) }},
			{regionFencesBucket, func(v []byte) error { var f RegionFence; return json.Unmarshal(v, &f) }},
			{eventsBucket, func(v []byte) error { var e AuthorityEvent; return json.Unmarshal(v, &e) }},
		} {
			bkt := tx.Bucket(b.name)
			if bkt == nil {
				return fmt.Errorf("missing bucket %s", string(b.name))
			}
			if err := bkt.ForEach(func(_, v []byte) error { return b.check(v) }); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		s.ready = false
		return err
	}
	s.ready = true
	return nil
}

func (s *Store) Ready() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.ready }

func putJSON(b *bolt.Bucket, key []byte, v any) error {
	encoded, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return b.Put(key, encoded)
}

func getJSON(b *bolt.Bucket, key []byte, v any) (bool, error) {
	raw := b.Get(key)
	if raw == nil {
		return false, nil
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return false, err
	}
	return true, nil
}

func nextEventSequence(tx *bolt.Tx) (uint64, error) {
	b := tx.Bucket(metaBucket)
	var seq uint64
	if v := b.Get([]byte("event_seq")); len(v) == 8 {
		seq = binary.BigEndian.Uint64(v)
	}
	seq++
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], seq)
	if err := b.Put([]byte("event_seq"), buf[:]); err != nil {
		return 0, err
	}
	return seq, nil
}

func appendEvent(tx *bolt.Tx, ev AuthorityEvent) error {
	seq, err := nextEventSequence(tx)
	if err != nil {
		return err
	}
	ev.Sequence = seq
	ev.AtMs = time.Now().UnixMilli()
	var key [8]byte
	binary.BigEndian.PutUint64(key[:], seq)
	return putJSON(tx.Bucket(eventsBucket), key[:], ev)
}

func getUnit(tx *bolt.Tx, id string) (Unit, error) {
	var u Unit
	ok, err := getJSON(tx.Bucket(unitsBucket), []byte(id), &u)
	if err != nil {
		return Unit{}, err
	}
	if !ok {
		return Unit{}, ErrNotFound
	}
	return u, nil
}
func putUnit(tx *bolt.Tx, u Unit) error {
	if err := putJSON(tx.Bucket(unitsBucket), []byte(u.UnitID), u); err != nil {
		return err
	}
	return appendEvent(tx, AuthorityEvent{Kind: "ownership", UnitID: u.UnitID, Owner: u.Owner, State: u.State, OwnershipEpoch: u.OwnershipEpoch, AuthorityVersion: u.AuthorityVersion})
}
func getLease(tx *bolt.Tx, id string) (Lease, error) {
	var l Lease
	ok, err := getJSON(tx.Bucket(leasesBucket), []byte(id), &l)
	if err != nil {
		return Lease{}, err
	}
	if !ok {
		return Lease{}, ErrNotFound
	}
	return l, nil
}
func putLease(tx *bolt.Tx, l Lease) error {
	if err := putJSON(tx.Bucket(leasesBucket), []byte(l.LeaseID), l); err != nil {
		return err
	}
	state := "ACTIVE"
	if l.Revoked {
		state = "REVOKED"
	}
	return appendEvent(tx, AuthorityEvent{Kind: "lease", UnitID: l.UnitID, LeaseID: l.LeaseID, Owner: l.Owner, State: state, OwnershipEpoch: l.Epoch, AuthorityVersion: l.AuthorityVersion})
}
func getTransfer(tx *bolt.Tx, id string) (Transfer, error) {
	var t Transfer
	ok, err := getJSON(tx.Bucket(transfersBucket), []byte(id), &t)
	if err != nil {
		return Transfer{}, err
	}
	if !ok {
		return Transfer{}, ErrNotFound
	}
	return t, nil
}
func putTransfer(tx *bolt.Tx, t Transfer) error {
	if err := putJSON(tx.Bucket(transfersBucket), []byte(t.TransferID), t); err != nil {
		return err
	}
	return appendEvent(tx, AuthorityEvent{Kind: "transfer", UnitID: t.UnitID, TransferID: t.TransferID, Owner: t.Target, State: t.Phase, OwnershipEpoch: t.TargetEpoch, AuthorityVersion: t.AuthorityVersion})
}
func ledgerKey(kind, uuid, opID string) []byte { return []byte(kind + "|" + uuid + "|" + opID) }
func getLedger(tx *bolt.Tx, key []byte) (LedgerRecord, error) {
	var l LedgerRecord
	ok, err := getJSON(tx.Bucket(ledgerBucket), key, &l)
	if err != nil {
		return LedgerRecord{}, err
	}
	if !ok {
		return LedgerRecord{}, ErrNotFound
	}
	return l, nil
}
func putLedger(tx *bolt.Tx, l LedgerRecord) error {
	return putJSON(tx.Bucket(ledgerBucket), ledgerKey(l.Kind, l.UUID, l.OpID), l)
}
func entityKey(unitID, entityID string) []byte { return []byte(unitID + "|" + entityID) }
func regionFenceKey(world string, r Region) []byte {
	return []byte(fmt.Sprintf("%s|%d,%d", world, r.X, r.Z))
}
func getRegionFence(tx *bolt.Tx, world string, r Region) (RegionFence, error) {
	var f RegionFence
	ok, err := getJSON(tx.Bucket(regionFencesBucket), regionFenceKey(world, r), &f)
	if err != nil {
		return RegionFence{}, err
	}
	if !ok {
		return RegionFence{}, ErrNotFound
	}
	return f, nil
}
func putRegionFence(tx *bolt.Tx, f RegionFence) error {
	return putJSON(tx.Bucket(regionFencesBucket), regionFenceKey(f.World, f.Region), f)
}
func getEntity(tx *bolt.Tx, unitID, entityID string) (EntityFence, error) {
	var e EntityFence
	ok, err := getJSON(tx.Bucket(entitiesBucket), entityKey(unitID, entityID), &e)
	if err != nil {
		return EntityFence{}, err
	}
	if !ok {
		return EntityFence{}, ErrNotFound
	}
	return e, nil
}
func putEntity(tx *bolt.Tx, e EntityFence) error {
	return putJSON(tx.Bucket(entitiesBucket), entityKey(e.UnitID, e.EntityID), e)
}

func jsonUnmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }

func reqHash(req any) (string, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

type idemRecord struct {
	Hash   string          `json:"hash"`
	Result json.RawMessage `json:"result"`
}

func idemKey(caller, method, opID string) []byte { return []byte(caller + "|" + method + "|" + opID) }

// withIdem executes fn once and persists its result under (caller, method,
// op_id) in the same transaction. Same hash replays the stored result; a
// different request hash is rejected. The result is serialized after fn writes
// into out (a pointer to the result struct).
func withIdem(tx *bolt.Tx, caller, method, opID string, req any, out any, fn func() error) (bool, error) {
	if caller == "" || method == "" || opID == "" {
		return false, ErrInvalid
	}
	hash, err := reqHash(req)
	if err != nil {
		return false, err
	}
	b := tx.Bucket(idemBucket)
	key := idemKey(caller, method, opID)
	var rec idemRecord
	if ok, err := getJSON(b, key, &rec); err != nil {
		return false, err
	} else if ok {
		if rec.Hash != hash {
			return false, ErrIdempotencyConflict
		}
		if err := json.Unmarshal(rec.Result, out); err != nil {
			return false, err
		}
		return true, nil
	}
	if err := fn(); err != nil {
		return false, err
	}
	result, err := json.Marshal(out)
	if err != nil {
		return false, err
	}
	if err := putJSON(b, key, idemRecord{Hash: hash, Result: result}); err != nil {
		return false, err
	}
	return false, nil
}

func newLeaseID(unitID string, epoch uint64) (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
func newTransferID() (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "xfer-" + hex.EncodeToString(b[:]), nil
}
