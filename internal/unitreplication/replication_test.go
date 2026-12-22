package unitreplication

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/unitauthority"
	"github.com/WeaveryMC/loom/internal/unitstore"
)

func testID(epoch, version uint64) Identity {
	return Identity{UnitID: "U1", World: "world", OwnershipEpoch: epoch, AuthorityVersion: version}
}

func rec(payload string) unitstore.Record {
	return unitstore.Record{Region: unitstore.Region{X: 100, Z: 100}, Cell: "c1", OpID: "op-" + payload, Type: "chunk", Payload: []byte(payload)}
}

func newSource(t *testing.T, dir string, id Identity) (*Source, *unitstore.Store) {
	t.Helper()
	st, err := unitstore.Open(dir, id.storeIdentity())
	if err != nil {
		t.Fatal(err)
	}
	src, err := NewSource(st, id)
	if err != nil {
		t.Fatal(err)
	}
	return src, st
}

func TestSourceFollowerDeltaCatchupAndRecovery(t *testing.T) {
	dir := t.TempDir()
	id := testID(1, 1)
	src, srcStore := newSource(t, dir+"/src", id)
	if _, err := src.Commit([]unitstore.Record{rec("a")}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("b"), rec("c")}); err != nil {
		t.Fatal(err)
	}
	d, err := src.Delta(0)
	if err != nil {
		t.Fatal(err)
	}
	if d.FromSeq != 0 || d.ToSeq != 3 || len(d.Batches) != 2 || d.Batches[0].FirstSeq != 1 || d.Batches[1].CommitSeq != 3 {
		t.Fatalf("delta: %+v", d)
	}
	if src.Lag(0) != 3 {
		t.Fatalf("source lag=%d", src.Lag(0))
	}
	f, err := OpenFollower(dir+"/follower", id)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := f.ApplyDelta(d)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if !ack.Applied || ack.NeedResync || ack.Seq != 3 || ack.Checksum != src.Checksum() {
		t.Fatalf("ack: %+v", ack)
	}
	if src.Lag(ack.Seq) != 0 || f.Lag(src.Seq()) != 0 {
		t.Fatal("lag not zero after catch-up")
	}
	empty, err := src.Delta(f.Seq())
	if err != nil || len(empty.Batches) != 0 {
		t.Fatalf("empty delta: %+v %v", empty, err)
	}
	if ack2, err := f.ApplyDelta(empty); err != nil || !ack2.Applied || ack2.Seq != 3 {
		t.Fatalf("empty apply: %+v %v", ack2, err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("d")}); err != nil {
		t.Fatal(err)
	}
	d2, err := src.Delta(f.Seq())
	if err != nil {
		t.Fatal(err)
	}
	if ack3, err := f.ApplyDelta(d2); err != nil || ack3.Seq != 4 || ack3.Checksum != src.Checksum() {
		t.Fatalf("tail apply: %+v %v", ack3, err)
	}
	_ = f.Close()
	f2, err := OpenFollower(dir+"/follower", id)
	if err != nil {
		t.Fatal(err)
	}
	if f2.Seq() != 4 || f2.Checksum() != src.Checksum() {
		t.Fatalf("reopened follower seq=%d checksum=%s", f2.Seq(), f2.Checksum())
	}
	_ = f2.Close()
	raw, err := unitstore.Open(dir+"/follower", id.storeIdentity())
	if err != nil {
		t.Fatal(err)
	}
	recovery := raw.Recovery()
	if recovery.CommittedSeq != 4 || len(recovery.Records) != 4 {
		t.Fatalf("raw follower recovery: %+v", recovery)
	}
	_ = raw.Close()
	_ = srcStore.Close()
}

func TestFollowerGapResyncCheckpointAndRecovery(t *testing.T) {
	dir := t.TempDir()
	id := testID(1, 1)
	src, srcStore := newSource(t, dir+"/src", id)
	if _, err := src.Commit([]unitstore.Record{rec("a")}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("b"), rec("c")}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("d"), rec("e")}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Checkpoint([]byte("snapshot-at-5")); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("f"), rec("g")}); err != nil {
		t.Fatal(err)
	}
	full, err := src.Delta(0)
	if err != nil {
		t.Fatal(err)
	}
	f, err := OpenFollower(dir+"/follower", id)
	if err != nil {
		t.Fatal(err)
	}
	// Apply only the first batch, then skip batch two: this is a gap and must not partially advance.
	prefix := Delta{Identity: full.Identity, FromSeq: 0, ToSeq: full.Batches[0].CommitSeq, Batches: full.Batches[:1], Checksum: full.Batches[0].Checksum}
	if ack, err := f.ApplyDelta(prefix); err != nil || ack.Seq != 1 {
		t.Fatalf("prefix apply: %+v %v", ack, err)
	}
	gap := Delta{Identity: full.Identity, FromSeq: 1, ToSeq: full.ToSeq, Batches: full.Batches[2:], Checksum: full.Checksum}
	ack, err := f.ApplyDelta(gap)
	if !errors.Is(err, ErrGap) || !ack.NeedResync || f.Seq() != 1 {
		t.Fatalf("gap apply: ack=%+v err=%v seq=%d", ack, err, f.Seq())
	}
	// Snapshot resync copies W3 checkpoint+WAL; recovery validates both.
	ack, err = f.ResyncFrom(src)
	if err != nil || !ack.Applied || ack.Seq != 7 || ack.Checksum != src.Checksum() {
		t.Fatalf("resync: ack=%+v err=%v", ack, err)
	}
	_ = f.Close()
	raw, err := unitstore.Open(dir+"/follower", id.storeIdentity())
	if err != nil {
		t.Fatal(err)
	}
	recovery := raw.Recovery()
	if recovery.CheckpointSeq != 5 || string(recovery.CheckpointPayload) != "snapshot-at-5" || recovery.CommittedSeq != 7 || len(recovery.Records) != 2 || recovery.Records[0].Seq != 6 {
		t.Fatalf("resync recovery: %+v", recovery)
	}
	_ = raw.Close()
	f, err = OpenFollower(dir+"/follower", id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("h")}); err != nil {
		t.Fatal(err)
	}
	d, err := src.Delta(f.Seq())
	if err != nil {
		t.Fatal(err)
	}
	if ack, err := f.ApplyDelta(d); err != nil || ack.Seq != 8 || ack.Checksum != src.Checksum() {
		t.Fatalf("post-resync delta: %+v %v", ack, err)
	}
	_ = f.Close()
	_ = srcStore.Close()
}

func TestFollowerStaleEpochAuthorityAndSnapshotRequired(t *testing.T) {
	dir := t.TempDir()
	id := testID(1, 1)
	src, srcStore := newSource(t, dir+"/src", id)
	if _, err := src.Commit([]unitstore.Record{rec("a")}); err != nil {
		t.Fatal(err)
	}
	d, err := src.Delta(0)
	if err != nil {
		t.Fatal(err)
	}
	f, err := OpenFollower(dir+"/follower", id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ApplyDelta(d); err != nil {
		t.Fatal(err)
	}
	staleEpoch := d
	staleEpoch.Identity.OwnershipEpoch = 2
	if ack, err := f.ApplyDelta(staleEpoch); !errors.Is(err, ErrEpochMismatch) || !ack.NeedResync || f.Seq() != 1 {
		t.Fatalf("stale epoch: %+v %v", ack, err)
	}
	staleVersion := d
	staleVersion.Identity.AuthorityVersion = 0
	if ack, err := f.ApplyDelta(staleVersion); !errors.Is(err, ErrFence) || !ack.NeedResync || f.Seq() != 1 {
		t.Fatalf("stale authority: %+v %v", ack, err)
	}
	wrongUnit := d
	wrongUnit.Identity.UnitID = "U2"
	if ack, err := f.ApplyDelta(wrongUnit); !errors.Is(err, ErrIdentityMismatch) || !ack.NeedResync {
		t.Fatalf("wrong unit: %+v %v", ack, err)
	}
	_ = f.Close()
	// A Source attached to a store that already has committed data has no
	// tracked history; it must require snapshot for old positions.
	src2, err := NewSource(srcStore, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := src2.Delta(0); !errors.Is(err, ErrSnapshotRequired) {
		t.Fatalf("base snapshot-required: %v", err)
	}
	srcStoreClosedCheck := src2
	_ = srcStoreClosedCheck
	_ = srcStore.Close()
}

func TestReplicaReadOnlyNoDiskNoAuthority(t *testing.T) {
	dir := t.TempDir()
	id := testID(1, 1)
	src, srcStore := newSource(t, dir+"/src", id)
	if _, err := src.Commit([]unitstore.Record{rec("a"), rec("b")}); err != nil {
		t.Fatal(err)
	}
	d, err := src.Delta(0)
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewReplica(id)
	if err != nil {
		t.Fatal(err)
	}
	if r.Authoritative() || r.Durable() {
		t.Fatal("replica claimed authority/durability")
	}
	if !errors.Is(r.Recover(), ErrNotDurable) {
		t.Fatal("replica Recover must be unsupported")
	}
	if !errors.Is(r.AuthorizeWrite(), ErrNotAuthoritative) {
		t.Fatal("replica AuthorizeWrite must be non-authoritative")
	}
	ack, err := r.ApplyDelta(d)
	if err != nil || !ack.Applied || ack.Seq != 2 || ack.Checksum != src.Checksum() {
		t.Fatalf("replica apply: %+v %v", ack, err)
	}
	recs, err := r.Read(0)
	if err != nil || len(recs) != 2 {
		t.Fatalf("replica read: %v %v", recs, err)
	}
	recs[0].Payload[0] = 'X'
	recs2, _ := r.Read(0)
	if string(recs2[0].Payload) != "a" {
		t.Fatal("replica Read exposed mutable internal payload")
	}
	// Replica has no directory/disk artifacts.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Name() != "src" {
			t.Fatalf("unexpected replica artifact %q", e.Name())
		}
	}
	// Gap and stale epoch/authority are rejected; a corrupt checksum is rejected.
	if _, err := r.ApplyDelta(d); !errors.Is(err, ErrGap) {
		t.Fatalf("duplicate delta err=%v", err)
	}
	stale := d
	stale.Identity.OwnershipEpoch = 2
	if _, err := r.ApplyDelta(stale); !errors.Is(err, ErrEpochMismatch) {
		t.Fatalf("replica stale epoch err=%v", err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("c")}); err != nil {
		t.Fatal(err)
	}
	d2, err := src.Delta(r.Seq())
	if err != nil {
		t.Fatal(err)
	}
	bad := d2
	bad.Batches = append([]Batch(nil), d2.Batches...)
	bad.Batches[0].Checksum = "deadbeef"
	if _, err := r.ApplyDelta(bad); !errors.Is(err, ErrChecksum) {
		t.Fatalf("replica checksum err=%v", err)
	}
	if r.Seq() != 2 {
		t.Fatalf("replica advanced on rejected delta: %d", r.Seq())
	}
	_ = srcStore.Close()
}

func TestW1BOwnsU2AndFollowsU1(t *testing.T) {
	root := t.TempDir()
	auth, err := unitauthority.Open(root, []byte("w4-integration-seed"), unitauthority.Options{LeaseTTL: 30 * time.Second, SafetyMargin: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer auth.Close()
	if err := auth.Recover(); err != nil {
		t.Fatal(err)
	}
	p1, p2 := unitauthority.FixedPlans(time.Now())
	if _, err := auth.CreateUnit("authority", "create-u1", p1); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.CreateUnit("authority", "create-u2", p2); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.BootstrapUnit("authority", "boot-u1", "U1", "node-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.BootstrapUnit("authority", "boot-u2", "U2", "node-b"); err != nil {
		t.Fatal(err)
	}
	u1, err := auth.GetUnit("U1")
	if err != nil {
		t.Fatal(err)
	}
	u2, err := auth.GetUnit("U2")
	if err != nil {
		t.Fatal(err)
	}
	if u2.Owner != "node-b" {
		t.Fatalf("U2 owner=%q want node-b", u2.Owner)
	}
	srcDir, _ := unitstore.UnitDir(root, "w4-U1-source")
	followDir, _ := unitstore.UnitDir(root, "w4-B-U1-follower")
	u2Dir, _ := unitstore.UnitDir(root, "w4-B-U2-owner")
	srcID := Identity{UnitID: "U1", World: u1.World, OwnershipEpoch: u1.OwnershipEpoch, AuthorityVersion: u1.AuthorityVersion}
	followID := srcID
	src, srcStore := newSource(t, srcDir, srcID)
	follower, err := OpenFollower(followDir, followID)
	if err != nil {
		t.Fatal(err)
	}
	u2Store, err := unitstore.Open(u2Dir, unitstore.Identity{UnitID: "U2", World: u2.World, OwnershipEpoch: u2.OwnershipEpoch})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := u2Store.Commit([]unitstore.Record{rec("u2-owner")}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("u1-a"), rec("u1-b")}); err != nil {
		t.Fatal(err)
	}
	d, err := src.Delta(0)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := follower.ApplyDelta(d)
	if err != nil || !ack.Applied || ack.Seq != 2 {
		t.Fatalf("B follow U1: %+v %v", ack, err)
	}
	if follower.Identity().AuthorityVersion != u1.AuthorityVersion {
		t.Fatalf("follower authority_version=%d W1=%d", follower.Identity().AuthorityVersion, u1.AuthorityVersion)
	}
	// B's U2 owner store is independent of B's U1 follower.
	if m := u2Store.Manifest(); m.CommittedSeq != 1 {
		t.Fatalf("U2 owner store affected: %+v", m)
	}
	nowU2, err := auth.GetUnit("U2")
	if err != nil || nowU2.Owner != "node-b" {
		t.Fatalf("W1 U2 ownership changed: %+v %v", nowU2, err)
	}
	// Stale U1 epoch is fenced; U2 remains untouched.
	stale := d
	stale.Identity.OwnershipEpoch = u1.OwnershipEpoch + 1
	if _, err := follower.ApplyDelta(stale); !errors.Is(err, ErrEpochMismatch) {
		t.Fatalf("stale epoch err=%v", err)
	}
	if follower.Seq() != 2 {
		t.Fatalf("follower advanced on stale epoch: %d", follower.Seq())
	}
	_ = u2Store.Close()
	_ = follower.Close()
	_ = srcStore.Close()
}

func TestFollowerPartialApplyAcksCommittedPrefixAndRequiresResync(t *testing.T) {
	dir := t.TempDir()
	id := testID(1, 1)
	src, srcStore := newSource(t, dir+"/src", id)
	if _, err := src.Commit([]unitstore.Record{rec("a")}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Commit([]unitstore.Record{rec("b"), rec("c")}); err != nil {
		t.Fatal(err)
	}
	full, err := src.Delta(0)
	if err != nil {
		t.Fatal(err)
	}
	f, err := OpenFollower(dir+"/follower", id)
	if err != nil {
		t.Fatal(err)
	}
	badBatches := append([]Batch(nil), full.Batches...)
	badBatches[1].FirstSeq = 99 // first batch commits; second is invalid after the prefix
	bad := Delta{Identity: full.Identity, FromSeq: 0, ToSeq: full.ToSeq, Batches: badBatches, Checksum: full.Checksum}
	ack, err := f.ApplyDelta(bad)
	if !errors.Is(err, ErrGap) || !ack.NeedResync || ack.Applied {
		t.Fatalf("partial apply: ack=%+v err=%v", ack, err)
	}
	if f.Seq() != 1 || f.Checksum() != full.Batches[0].Checksum || !f.Failed() {
		t.Fatalf("partial prefix state seq=%d checksum=%s failed=%v", f.Seq(), f.Checksum(), f.Failed())
	}
	if _, err := f.ApplyDelta(full); !errors.Is(err, ErrFailed) {
		t.Fatalf("failed follower accepted further delta: %v", err)
	}
	ack, err = f.ResyncFrom(src)
	if err != nil || !ack.Applied || ack.Seq != 3 || ack.Checksum != src.Checksum() || f.Failed() {
		t.Fatalf("resync after partial: ack=%+v err=%v", ack, err)
	}
	_ = f.Close()
	_ = srcStore.Close()
}

func TestResyncRejectsPathOverlapAndNormalSiblingWorks(t *testing.T) {
	// Case 1: follower dir is a parent of the source dir (reported deletion bug).
	base := t.TempDir()
	id := testID(1, 1)
	srcDir := filepath.Join(base, "unit", "src")
	followParent := filepath.Join(base, "unit")
	src, srcStore := newSource(t, srcDir, id)
	if _, err := src.Commit([]unitstore.Record{rec("a")}); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(filepath.Join(srcDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	f, err := OpenFollower(followParent, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ResyncFrom(src); !errors.Is(err, ErrInvalid) {
		t.Fatalf("source-inside-follower resync err=%v want ErrInvalid", err)
	}
	after, err := os.ReadFile(filepath.Join(srcDir, "manifest.json"))
	if err != nil {
		t.Fatalf("source manifest deleted: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("source manifest changed on rejected resync")
	}
	if f.Seq() != 0 {
		t.Fatalf("follower advanced on rejected resync: %d", f.Seq())
	}
	_ = f.Close()
	// Source still works after rejected resync.
	if _, err := src.Commit([]unitstore.Record{rec("b")}); err != nil {
		t.Fatalf("source unusable after rejected resync: %v", err)
	}
	_ = srcStore.Close()

	// Case 2: destination inside source must also reject before any deletion.
	base2 := t.TempDir()
	srcDir2 := filepath.Join(base2, "src")
	src2, srcStore2 := newSource(t, srcDir2, id)
	if _, err := src2.Commit([]unitstore.Record{rec("a")}); err != nil {
		t.Fatal(err)
	}
	before2, _ := os.ReadFile(filepath.Join(srcDir2, "manifest.json"))
	f2, err := OpenFollower(filepath.Join(srcDir2, "child-follower"), id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f2.ResyncFrom(src2); !errors.Is(err, ErrInvalid) {
		t.Fatalf("follower-inside-source resync err=%v", err)
	}
	after2, err := os.ReadFile(filepath.Join(srcDir2, "manifest.json"))
	if err != nil {
		t.Fatalf("source manifest deleted in nested dest case: %v", err)
	}
	if !bytes.Equal(before2, after2) {
		t.Fatal("source manifest changed in nested dest case")
	}
	_ = f2.Close()
	_ = srcStore2.Close()

	// Case 3: equal paths rejected directly before deletion.
	eqDir := t.TempDir()
	if err := copyStoreSnapshot(eqDir, eqDir); !errors.Is(err, ErrInvalid) {
		t.Fatalf("equal path copy err=%v", err)
	}

	// Case 4: normal sibling directories still resync successfully and preserve source.
	base3 := t.TempDir()
	src3, srcStore3 := newSource(t, filepath.Join(base3, "src"), id)
	if _, err := src3.Commit([]unitstore.Record{rec("x")}); err != nil {
		t.Fatal(err)
	}
	f3, err := OpenFollower(filepath.Join(base3, "follower"), id)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := f3.ResyncFrom(src3)
	if err != nil || !ack.Applied || ack.Seq != 1 {
		t.Fatalf("sibling resync: %+v %v", ack, err)
	}
	if _, err := os.Stat(filepath.Join(base3, "src", "manifest.json")); err != nil {
		t.Fatalf("source removed by sibling resync: %v", err)
	}
	_ = f3.Close()
	_ = srcStore3.Close()
}
