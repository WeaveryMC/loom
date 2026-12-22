package unitreplication

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/WeaveryMC/loom/internal/unitstore"
)

// Follower is a durable W3 unit store replica for one unit/epoch. It only
// applies W3 batches or a verified snapshot; it never becomes authority or
// issues leases/fences.
type Follower struct {
	mu       sync.Mutex
	dir      string
	identity Identity
	store    *unitstore.Store
	seq      uint64
	checksum string
	failed   bool
}

func OpenFollower(dir string, identity Identity) (*Follower, error) {
	if dir == "" || identity.validate() != nil {
		return nil, ErrInvalid
	}
	st, err := unitstore.Open(dir, identity.storeIdentity())
	if err != nil {
		return nil, err
	}
	m := st.Manifest()
	return &Follower{dir: dir, identity: identity, store: st, seq: m.CommittedSeq, checksum: m.CommittedChecksum}, nil
}

func (f *Follower) Identity() Identity { f.mu.Lock(); defer f.mu.Unlock(); return f.identity }
func (f *Follower) Seq() uint64        { f.mu.Lock(); defer f.mu.Unlock(); return f.seq }
func (f *Follower) Checksum() string   { f.mu.Lock(); defer f.mu.Unlock(); return f.checksum }
func (f *Follower) Dir() string        { return f.dir }
func (f *Follower) Failed() bool       { f.mu.Lock(); defer f.mu.Unlock(); return f.failed }

func (f *Follower) Lag(leaderSeq uint64) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if leaderSeq <= f.seq {
		return 0
	}
	return leaderSeq - f.seq
}

func (f *Follower) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.store == nil {
		return nil
	}
	err := f.store.Close()
	f.store = nil
	return err
}

func (f *Follower) ApplyDelta(d Delta) (Ack, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.store == nil {
		return ackNeedResync(f.identity, f.seq, f.checksum, "closed"), ErrFailed
	}
	if f.failed {
		return ackNeedResync(f.identity, f.seq, f.checksum, "failed"), ErrFailed
	}
	if err := validateDeltaIdentity(d.Identity, f.identity); err != nil {
		reason := "identity"
		if err == ErrEpochMismatch {
			reason = "epoch"
		} else if err == ErrFence {
			reason = "authority-version"
		}
		return ackNeedResync(f.identity, f.seq, f.checksum, reason), err
	}
	if d.FromSeq != f.seq {
		return ackNeedResync(f.identity, f.seq, f.checksum, "gap"), ErrGap
	}
	expected := f.seq + 1
	prefixApplied := 0
	for _, b := range d.Batches {
		if len(b.Records) == 0 || b.FirstSeq != expected || b.CommitSeq != b.FirstSeq+uint64(len(b.Records))-1 {
			if prefixApplied > 0 {
				f.failed = true
			}
			return ackNeedResync(f.identity, f.seq, f.checksum, "gap"), ErrGap
		}
		if err := verifyBatchRecords(b); err != nil {
			if prefixApplied > 0 {
				f.failed = true
			}
			return ackNeedResync(f.identity, f.seq, f.checksum, "batch"), ErrInvalid
		}
		res, err := f.store.Commit(b.Records)
		if err != nil {
			f.failed = true
			return ackNeedResync(f.identity, f.seq, f.checksum, "commit"), ErrFailed
		}
		// The W3 commit may have advanced the durable store before a later
		// validation/checksum failure. Record that actual committed prefix so an
		// Ack never understates or claims complete catch-up; NeedResync is the
		// only recovery path once failed.
		f.seq = res.CommitSeq
		f.checksum = res.Checksum
		if res.FirstSeq != b.FirstSeq || res.CommitSeq != b.CommitSeq || res.Checksum != b.Checksum {
			f.failed = true
			return ackNeedResync(f.identity, f.seq, f.checksum, "checksum"), ErrChecksum
		}
		expected = res.CommitSeq + 1
		prefixApplied++
	}
	if len(d.Batches) == 0 {
		if d.ToSeq != 0 && d.ToSeq != f.seq {
			return ackNeedResync(f.identity, f.seq, f.checksum, "gap"), ErrGap
		}
		if d.Checksum != "" && d.Checksum != f.checksum {
			return ackNeedResync(f.identity, f.seq, f.checksum, "checksum"), ErrChecksum
		}
		f.identity.AuthorityVersion = d.Identity.AuthorityVersion
		return Ack{Identity: f.identity, Seq: f.seq, Checksum: f.checksum, Applied: true}, nil
	}
	if d.ToSeq != 0 && d.ToSeq != expected-1 {
		if prefixApplied > 0 {
			f.failed = true
		}
		return ackNeedResync(f.identity, f.seq, f.checksum, "to-seq"), ErrGap
	}
	if d.Checksum != "" && d.Checksum != f.checksum {
		if prefixApplied > 0 {
			f.failed = true
		}
		return ackNeedResync(f.identity, f.seq, f.checksum, "checksum"), ErrChecksum
	}
	f.identity.AuthorityVersion = d.Identity.AuthorityVersion
	return Ack{Identity: f.identity, Seq: f.seq, Checksum: f.checksum, Applied: true}, nil
}

func verifyBatchRecords(b Batch) error {
	for i, r := range b.Records {
		if r.Seq != b.FirstSeq+uint64(i) || r.OpID == "" || r.Type == "" {
			return ErrInvalid
		}
	}
	return nil
}

// ResyncFrom replaces the durable follower store with a snapshot copy of the
// source W3 store (manifest + WAL + checkpoints). The source must be quiescent;
// the source lock is held while copying so Source.Commit/Checkpoint cannot race.
func (f *Follower) ResyncFrom(src *Source) (Ack, error) {
	if src == nil {
		return Ack{}, ErrInvalid
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := rejectStorePathOverlap(src.Dir(), f.dir); err != nil {
		return Ack{}, err
	}
	src.mu.Lock()
	srcIdentity := src.identity
	srcSeq := src.seq
	srcChecksum := src.checksum
	srcFailed := src.failed
	srcDir := src.store.Dir()
	defer src.mu.Unlock()
	if srcFailed {
		return ackNeedResync(f.identity, f.seq, f.checksum, "source-failed"), ErrFailed
	}
	if err := validateDeltaIdentity(srcIdentity, f.identity); err != nil {
		return ackNeedResync(f.identity, f.seq, f.checksum, "identity"), err
	}
	pre := src.store.Manifest()
	if pre.UnitID != srcIdentity.UnitID || pre.World != srcIdentity.World || pre.OwnershipEpoch != srcIdentity.OwnershipEpoch || pre.CommittedSeq != srcSeq || pre.CommittedChecksum != srcChecksum {
		f.failed = true
		return ackNeedResync(f.identity, f.seq, f.checksum, "source-moved"), ErrFailed
	}
	if f.store != nil {
		_ = f.store.Close()
		f.store = nil
	}
	if err := copyStoreSnapshot(srcDir, f.dir); err != nil {
		f.failed = true
		return ackNeedResync(f.identity, f.seq, f.checksum, "copy"), ErrFailed
	}
	// Source must not advance during the snapshot copy: a mixed snapshot is
	// never accepted. (Source.Commit/Checkpoint are excluded by src.mu; this
	// catches direct/other writers and any unexpected source movement.)
	post := src.store.Manifest()
	if post.CommittedSeq != srcSeq || post.CommittedChecksum != srcChecksum || post.UnitID != srcIdentity.UnitID || post.World != srcIdentity.World || post.OwnershipEpoch != srcIdentity.OwnershipEpoch {
		f.failed = true
		return ackNeedResync(f.identity, f.seq, f.checksum, "source-moved"), ErrFailed
	}
	st, err := unitstore.Open(f.dir, f.identity.storeIdentity())
	if err != nil {
		f.failed = true
		return ackNeedResync(f.identity, f.seq, f.checksum, "open"), ErrFailed
	}
	m := st.Manifest()
	if m.UnitID != f.identity.UnitID || m.World != f.identity.World || m.OwnershipEpoch != f.identity.OwnershipEpoch || m.CommittedSeq != srcSeq || m.CommittedChecksum != srcChecksum {
		_ = st.Close()
		f.failed = true
		return ackNeedResync(f.identity, f.seq, f.checksum, "snapshot-verify"), ErrChecksum
	}
	f.store = st
	f.seq = m.CommittedSeq
	f.checksum = m.CommittedChecksum
	f.identity.AuthorityVersion = srcIdentity.AuthorityVersion
	f.failed = false
	return Ack{Identity: f.identity, Seq: f.seq, Checksum: f.checksum, Applied: true}, nil
}

// rejectStorePathOverlap rejects equal paths and either nesting direction
// (dst inside src OR src inside dst). It checks both cleaned/absolute paths
// and symlink-resolved paths; source and destination are validated before any
// file/directory is removed. Directories cannot be hard-linked on supported
// platforms; symlink aliasing is resolved here. Raw-path overlap is checked
// as well (conservative) even if a symlink would redirect RemoveAll.
func rejectStorePathOverlap(srcDir, dstDir string) error {
	if srcDir == "" || dstDir == "" {
		return ErrInvalid
	}
	srcAbs, err := filepath.Abs(srcDir)
	if err != nil {
		return ErrInvalid
	}
	dstAbs, err := filepath.Abs(dstDir)
	if err != nil {
		return ErrInvalid
	}
	srcClean := filepath.Clean(srcAbs)
	dstClean := filepath.Clean(dstAbs)
	if storePathsOverlap(srcClean, dstClean) {
		return ErrInvalid
	}
	srcResolved := srcClean
	if p, err := filepath.EvalSymlinks(srcClean); err == nil {
		srcResolved = filepath.Clean(p)
	}
	dstResolved := dstClean
	if p, err := filepath.EvalSymlinks(dstClean); err == nil {
		dstResolved = filepath.Clean(p)
	}
	if storePathsOverlap(srcResolved, dstResolved) || storePathsOverlap(srcClean, dstResolved) || storePathsOverlap(srcResolved, dstClean) {
		return ErrInvalid
	}
	return nil
}

func storePathsOverlap(a, b string) bool {
	if a == b {
		return true
	}
	sep := string(filepath.Separator)
	return strings.HasPrefix(a, b+sep) || strings.HasPrefix(b, a+sep)
}

func copyStoreSnapshot(srcDir, dstDir string) error {
	if srcDir == "" || dstDir == "" {
		return ErrInvalid
	}
	if err := rejectStorePathOverlap(srcDir, dstDir); err != nil {
		return err
	}
	srcClean := filepath.Clean(srcDir)
	dstClean := filepath.Clean(dstDir)
	parent := filepath.Dir(dstClean)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	tmp, err := os.MkdirTemp(parent, ".unitresync-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	if err := copyFile(filepath.Join(srcClean, "manifest.json"), filepath.Join(tmp, "manifest.json")); err != nil {
		return err
	}
	for _, sub := range []string{"wal", "checkpoints"} {
		if err := copyTree(filepath.Join(srcClean, sub), filepath.Join(tmp, sub)); err != nil {
			return err
		}
	}
	if err := os.RemoveAll(dstClean); err != nil {
		return err
	}
	return os.Rename(tmp, dstClean)
}

func copyTree(src, dst string) error {
	if err := os.MkdirAll(dst, 0o700); err != nil {
		return err
	}
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		if e.Name() == "lock" {
			continue
		}
		if err := copyFile(filepath.Join(src, e.Name()), filepath.Join(dst, e.Name())); err != nil {
			return err
		}
	}
	return nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	info, err := in.Stat()
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm()&0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
