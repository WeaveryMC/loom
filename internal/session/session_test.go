package session_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

const (
	testPlayer = "123e4567-e89b-42d3-a456-426614174000"
	nodeA      = "node-a"
	nodeB      = "node-b"
	nodeC      = "node-c"
)

func openTestStore(t *testing.T, root string) *session.Store {
	t.Helper()
	store, err := session.Open(root)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func checksumOf(snapshot []byte) string {
	sum := sha256.Sum256(snapshot)
	return hex.EncodeToString(sum[:])
}

func acquireForTest(t *testing.T, store *session.Store, nodeID, player string) session.Record {
	t.Helper()
	record, err := store.Acquire(context.Background(), nodeID, player)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	return record
}

func beginForTest(t *testing.T, store *session.Store, player, transferID string) session.Record {
	t.Helper()
	record, err := store.Begin(context.Background(), nodeA, player, 1, nodeB, transferID)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	return record
}

func sealedForTest(t *testing.T, store *session.Store, player, transferID string, snapshot []byte) (session.Record, string) {
	t.Helper()
	acquireForTest(t, store, nodeA, player)
	beginForTest(t, store, player, transferID)
	checksum := checksumOf(snapshot)
	record, err := store.Seal(context.Background(), nodeA, player, transferID, 1, snapshot, checksum)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	return record, checksum
}

func requireErrorIs(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want errors.Is(_, %v)", err, want)
	}
}

func TestLifecycleIdempotencyAndRestart(t *testing.T) {
	root := t.TempDir()
	store := openTestStore(t, root)
	ctx := context.Background()
	transferID := strings.Repeat("1", 32)
	restart := func() {
		t.Helper()
		if err := store.Close(); err != nil {
			t.Fatalf("Close before restart: %v", err)
		}
		store = openTestStore(t, root)
	}

	active := acquireForTest(t, store, nodeA, testPlayer)
	if active.FormatVersion != 1 || active.PlayerUUID != testPlayer || active.SessionEpoch != 1 || active.OwnerNodeID != nodeA || active.State != session.ACTIVE {
		t.Fatalf("unexpected initial record: %+v", active)
	}
	restart()
	queried, err := store.Query(ctx, nodeC, testPlayer)
	if err != nil || queried != active {
		t.Fatalf("Query after restart = %+v, %v; want %+v", queried, err, active)
	}
	sealing := beginForTest(t, store, testPlayer, transferID)
	if sealing.State != session.Sealing || sealing.SessionEpoch != 1 || sealing.TransferSourceEpoch != 1 ||
		sealing.OwnerNodeID != nodeA || sealing.SourceNodeID != nodeA || sealing.TargetNodeID != nodeB {
		t.Fatalf("unexpected SEALING record: %+v", sealing)
	}
	restarted, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeB, transferID)
	if err != nil || restarted != sealing {
		t.Fatalf("idempotent Begin = %+v, %v", restarted, err)
	}
	restart()

	payload := []byte("player-nbt-stats-and-advancements")
	wantSnapshot := bytes.Clone(payload)
	checksum := checksumOf(wantSnapshot)
	sealed, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, payload, checksum)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	payload[0] ^= 0xff
	if sealed.State != session.Sealed || sealed.SessionEpoch != 2 || sealed.OwnerNodeID != "" ||
		sealed.SnapshotChecksum != checksum || sealed.SnapshotSize != int64(len(wantSnapshot)) {
		t.Fatalf("unexpected SEALED record: %+v", sealed)
	}
	restart()
	sealedRetry, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, wantSnapshot, checksum)
	if err != nil || sealedRetry != sealed {
		t.Fatalf("idempotent Seal after restart = %+v, %v", sealedRetry, err)
	}
	_, snapshot, restore, err := store.PrepareJoin(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || !restore || !bytes.Equal(snapshot, wantSnapshot) {
		t.Fatalf("PrepareJoin(SEALED) snapshot=%x restore=%v err=%v", snapshot, restore, err)
	}
	snapshot[0] ^= 0xff

	ready, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || ready.State != session.TargetReady || ready.OwnerNodeID != "" || ready.SessionEpoch != 2 {
		t.Fatalf("TargetReady = %+v, %v", ready, err)
	}
	restart()
	readyRetry, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || readyRetry != ready {
		t.Fatalf("idempotent TargetReady = %+v, %v", readyRetry, err)
	}
	for attempt := 0; attempt < 2; attempt++ {
		joined, snapshot, restore, err := store.PrepareJoin(ctx, nodeB, testPlayer, transferID, 2, checksum)
		if err != nil || joined != ready || !restore || !bytes.Equal(snapshot, wantSnapshot) {
			t.Fatalf("PrepareJoin retry %d = %+v, restore=%v, err=%v", attempt, joined, restore, err)
		}
	}

	committed, err := store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum)
	if err != nil || committed.State != session.Committed || committed.OwnerNodeID != nodeB || committed.SessionEpoch != 2 {
		t.Fatalf("Commit = %+v, %v", committed, err)
	}
	restart()
	committedRetry, err := store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum)
	if err != nil || committedRetry != committed {
		t.Fatalf("idempotent Commit = %+v, %v", committedRetry, err)
	}
	joined, snapshot, restore, err := store.PrepareJoin(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || joined != committed || !restore || !bytes.Equal(snapshot, wantSnapshot) {
		t.Fatalf("PrepareJoin(COMMITTED) = %+v, restore=%v, err=%v", joined, restore, err)
	}

	completed, err := store.JoinComplete(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || completed.State != session.Active || completed.OwnerNodeID != nodeB || completed.SessionEpoch != 2 {
		t.Fatalf("JoinComplete = %+v, %v", completed, err)
	}
	if completed.SourceNodeID != nodeA || completed.TargetNodeID != nodeB || completed.TransferID != transferID ||
		completed.SnapshotChecksum != checksum || completed.SnapshotSize != int64(len(wantSnapshot)) {
		t.Fatalf("JoinComplete discarded tombstone metadata: %+v", completed)
	}
	restart()
	joined, snapshot, restore, err = store.PrepareJoin(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || joined != completed || restore || snapshot != nil {
		t.Fatalf("PrepareJoin(ACTIVE) = %+v, snapshot=%x, restore=%v, err=%v", joined, snapshot, restore, err)
	}

	for name, call := range map[string]func() (session.Record, error){
		"Begin": func() (session.Record, error) { return store.Begin(ctx, nodeA, testPlayer, 1, nodeB, transferID) },
		"Seal": func() (session.Record, error) {
			return store.Seal(ctx, nodeA, testPlayer, transferID, 1, wantSnapshot, checksum)
		},
		"TargetReady": func() (session.Record, error) {
			return store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, checksum)
		},
		"Commit": func() (session.Record, error) { return store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum) },
		"JoinComplete": func() (session.Record, error) {
			return store.JoinComplete(ctx, nodeB, testPlayer, transferID, 2, checksum)
		},
	} {
		record, err := call()
		if err != nil || record != completed {
			t.Errorf("%s retry after ACTIVE = %+v, %v", name, record, err)
		}
	}
	if acquired := acquireForTest(t, store, nodeB, testPlayer); acquired != completed {
		t.Fatalf("target Acquire = %+v, want %+v", acquired, completed)
	}
	_, err = store.Acquire(ctx, nodeA, testPlayer)
	requireErrorIs(t, err, session.ErrConflict)
	_, err = store.Begin(ctx, nodeA, testPlayer, 1, nodeC, strings.Repeat("2", 32))
	requireErrorIs(t, err, session.ErrConflict)
	_, err = store.Begin(ctx, nodeB, testPlayer, 1, nodeC, strings.Repeat("2", 32))
	requireErrorIs(t, err, session.ErrConflict)
	current, err := store.Query(ctx, nodeA, testPlayer)
	if err != nil || current != completed || current.OwnerNodeID != nodeB {
		t.Fatalf("old source resurrected ownership: %+v, %v", current, err)
	}
}

func TestTransferSentRecoveryAndLegacyRecord(t *testing.T) {
	root := t.TempDir()
	store := openTestStore(t, root)
	ctx := context.Background()
	transferID := strings.Repeat("4", 32)
	payload := []byte("immutable post-send recovery snapshot")
	_, checksum := sealedForTest(t, store, testPlayer, transferID, payload)
	if _, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, checksum); err != nil {
		t.Fatalf("TargetReady: %v", err)
	}
	if _, err := store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close before legacy rewrite: %v", err)
	}

	// Simulate a record written before transfer_sent existed: JSON absence means false.
	db, err := bolt.Open(filepath.Join(root, "sessions.db"), 0o600, nil)
	if err != nil {
		t.Fatalf("open legacy record: %v", err)
	}
	err = db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("records"))
		encoded := bytes.Clone(bucket.Get([]byte(testPlayer)))
		var legacy map[string]any
		if err := json.Unmarshal(encoded, &legacy); err != nil {
			return err
		}
		delete(legacy, "transfer_sent")
		encoded, err = json.Marshal(legacy)
		if err != nil {
			return err
		}
		return bucket.Put([]byte(testPlayer), encoded)
	})
	if closeErr := db.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatalf("rewrite legacy record: %v", err)
	}
	store = openTestStore(t, root)
	committed, err := store.Query(ctx, nodeB, testPlayer)
	if err != nil || committed.TransferSent {
		t.Fatalf("legacy COMMITTED record = %+v, %v; transferSent must default false", committed, err)
	}
	if _, snapshot, restore, err := store.PrepareJoinWithIntent(ctx, nodeB, testPlayer, transferID, 2, checksum, false); !errors.Is(err, session.ErrPermission) || snapshot != nil || restore {
		t.Fatalf("pre-send LOGIN leaked a restore: snapshot=%x restore=%v err=%v", snapshot, restore, err)
	}
	if _, snapshot, restore, err := store.PrepareJoin(ctx, nodeB, testPlayer, transferID, 2, checksum); err != nil || !restore || !bytes.Equal(snapshot, payload) {
		t.Fatalf("legacy TRANSFER intent was not preserved: snapshot=%x restore=%v err=%v", snapshot, restore, err)
	}

	if _, err := store.MarkTransferSent(ctx, nodeB, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrPermission) {
		t.Fatalf("target marked source send: %v", err)
	}
	sent, err := store.MarkTransferSent(ctx, nodeA, testPlayer, transferID, 2, checksum)
	if err != nil || !sent.TransferSent || sent.State != session.Committed || sent.OwnerNodeID != nodeB {
		t.Fatalf("MarkTransferSent = %+v, %v", sent, err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close after send marker: %v", err)
	}
	store = openTestStore(t, root)

	for name, call := range map[string]func() error{
		"wrong UUID": func() error {
			_, _, _, err := store.PrepareJoinWithIntent(ctx, nodeB, "123e4567-e89b-42d3-a456-426614174001", transferID, 2, checksum, false)
			return err
		},
		"wrong epoch": func() error {
			_, _, _, err := store.PrepareJoinWithIntent(ctx, nodeB, testPlayer, transferID, 3, checksum, false)
			return err
		},
		"wrong transfer": func() error {
			_, _, _, err := store.PrepareJoinWithIntent(ctx, nodeB, testPlayer, strings.Repeat("5", 32), 2, checksum, false)
			return err
		},
		"wrong checksum": func() error {
			_, _, _, err := store.PrepareJoinWithIntent(ctx, nodeB, testPlayer, transferID, 2, strings.Repeat("0", 64), false)
			return err
		},
		"wrong node": func() error {
			_, _, _, err := store.PrepareJoinWithIntent(ctx, nodeA, testPlayer, transferID, 2, checksum, false)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			if err := call(); !errors.Is(err, session.ErrConflict) && !errors.Is(err, session.ErrPermission) && !errors.Is(err, session.ErrNotFound) {
				t.Fatalf("mismatched recovery credentials succeeded or returned wrong error: %v", err)
			}
		})
	}
	for attempt := 0; attempt < 2; attempt++ {
		record, snapshot, restore, err := store.PrepareJoinWithIntent(ctx, nodeB, testPlayer, transferID, 2, checksum, false)
		if err != nil || !record.TransferSent || !restore || !bytes.Equal(snapshot, payload) {
			t.Fatalf("post-send LOGIN recovery %d = %+v, restore=%v, snapshot=%x, err=%v", attempt, record, restore, snapshot, err)
		}
		snapshot[0] ^= 0xff
	}
	repeated, err := store.MarkTransferSent(ctx, nodeA, testPlayer, transferID, 2, checksum)
	if err != nil || !repeated.TransferSent {
		t.Fatalf("idempotent send marker after restart = %+v, %v", repeated, err)
	}
	completed, err := store.JoinComplete(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || completed.State != session.Active || !completed.TransferSent || completed.OwnerNodeID != nodeB {
		t.Fatalf("JoinComplete lost recovery tombstone: %+v, %v", completed, err)
	}
	active, snapshot, restore, err := store.PrepareJoinWithIntent(ctx, nodeB, testPlayer, transferID, 2, checksum, false)
	if err != nil || active != completed || restore || snapshot != nil {
		t.Fatalf("ACTIVE ordinary reconnect changed semantics: %+v snapshot=%x restore=%v err=%v", active, snapshot, restore, err)
	}
	if _, err := store.Acquire(ctx, nodeA, testPlayer); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("old source reacquired player after recovery: %v", err)
	}
}

func TestAuthorizationAndConflicts(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	transferID := strings.Repeat("a", 32)
	payload := []byte("immutable player snapshot")
	sealed, checksum := sealedForTest(t, store, testPlayer, transferID, payload)

	if _, err := store.Seal(ctx, nodeB, testPlayer, transferID, 1, payload, checksum); !errors.Is(err, session.ErrPermission) {
		t.Fatalf("Seal by target error = %v", err)
	}
	if _, err := store.TargetReady(ctx, nodeA, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrPermission) {
		t.Fatalf("TargetReady by source error = %v", err)
	}
	if _, snapshot, restore, err := store.PrepareJoin(ctx, nodeA, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrPermission) || snapshot != nil || restore {
		t.Fatalf("PrepareJoin by source leaked data: snapshot=%x restore=%v err=%v", snapshot, restore, err)
	}
	if _, err := store.Commit(ctx, nodeB, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrPermission) {
		t.Fatalf("Commit by target error = %v", err)
	}
	if _, err := store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("Commit before TargetReady error = %v", err)
	}
	if _, err := store.MarkTransferSent(ctx, nodeA, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("SEALED send marker enabled recovery: %v", err)
	}
	for name, call := range map[string]func() error{
		"wrong transfer": func() error {
			_, err := store.TargetReady(ctx, nodeB, testPlayer, strings.Repeat("b", 32), 2, checksum)
			return err
		},
		"wrong epoch": func() error { _, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 1, checksum); return err },
		"wrong checksum": func() error {
			_, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, strings.Repeat("0", 64))
			return err
		},
	} {
		requireErrorIs(t, call(), session.ErrConflict)
		_ = name
	}
	changedPayload := []byte("conflicting player snapshot")
	if _, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, changedPayload, checksumOf(changedPayload)); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("conflicting Seal error = %v", err)
	}
	if _, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeC, transferID); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("duplicate transfer changed target: %v", err)
	}
	if _, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeB, strings.Repeat("b", 32)); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("new transfer replaced pending transfer: %v", err)
	}

	if _, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, checksum); err != nil {
		t.Fatalf("TargetReady: %v", err)
	}
	if _, err := store.JoinComplete(ctx, nodeB, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("JoinComplete before Commit error = %v", err)
	}
	if _, err := store.Commit(ctx, nodeA, testPlayer, transferID, 3, checksum); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("Commit with wrong epoch error = %v", err)
	}
	if _, err := store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if _, err := store.JoinComplete(ctx, nodeA, testPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrPermission) {
		t.Fatalf("JoinComplete by source error = %v", err)
	}
	if _, err := store.JoinComplete(ctx, nodeB, testPlayer, transferID, 2, strings.Repeat("0", 64)); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("JoinComplete with wrong checksum error = %v", err)
	}
	current, err := store.Query(ctx, nodeC, testPlayer)
	if err != nil || current.State != session.Committed || current.OwnerNodeID != nodeB || current.SessionEpoch != sealed.SessionEpoch {
		t.Fatalf("failed calls changed record: %+v, %v", current, err)
	}
}

func TestRequestValidation(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	transferID := strings.Repeat("a", 32)
	longNode := strings.Repeat("n", 65)
	upperUUID := strings.ToUpper(testPlayer)
	tests := map[string]func() error{
		"empty node":        func() error { _, err := store.Acquire(ctx, "", testPlayer); return err },
		"invalid node":      func() error { _, err := store.Acquire(ctx, "bad/node", testPlayer); return err },
		"long node":         func() error { _, err := store.Acquire(ctx, longNode, testPlayer); return err },
		"uppercase UUID":    func() error { _, err := store.Acquire(ctx, nodeA, upperUUID); return err },
		"noncanonical UUID": func() error { _, err := store.Acquire(ctx, nodeA, strings.ReplaceAll(testPlayer, "-", "")); return err },
		"same target":       func() error { _, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeA, transferID); return err },
		"invalid target":    func() error { _, err := store.Begin(ctx, nodeA, testPlayer, 1, "bad/target", transferID); return err },
		"zero epoch":        func() error { _, err := store.Begin(ctx, nodeA, testPlayer, 0, nodeB, transferID); return err },
		"overflow epoch": func() error {
			_, err := store.Begin(ctx, nodeA, testPlayer, uint64(math.MaxInt64)+1, nodeB, transferID)
			return err
		},
		"short transfer": func() error { _, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeB, "abc"); return err },
		"upper transfer": func() error {
			_, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeB, strings.Repeat("A", 32))
			return err
		},
		"upper checksum": func() error {
			_, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 1, strings.Repeat("A", 64))
			return err
		},
		"empty snapshot": func() error {
			_, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, nil, checksumOf(nil))
			return err
		},
		"snapshot checksum": func() error {
			_, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, []byte("payload"), strings.Repeat("0", 64))
			return err
		},
	}
	for name, call := range tests {
		t.Run(name, func(t *testing.T) { requireErrorIs(t, call(), session.ErrInvalidRequest) })
	}
	if record := acquireForTest(t, store, "Node_1.-ok", testPlayer); record.OwnerNodeID != "Node_1.-ok" {
		t.Fatalf("valid punctuation node rejected: %+v", record)
	}
	if _, err := session.Open(""); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("Open empty root error = %v", err)
	}
}

func TestConcurrentBeginHasOneWinner(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	acquireForTest(t, store, nodeA, testPlayer)
	const callers = 16
	start := make(chan struct{})
	type outcome struct {
		record session.Record
		err    error
	}
	results := make(chan outcome, callers)
	var wait sync.WaitGroup
	for index := range callers {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			record, err := store.Begin(context.Background(), nodeA, testPlayer, 1, nodeB, fmt.Sprintf("%032x", index+1))
			results <- outcome{record: record, err: err}
		}()
	}
	close(start)
	wait.Wait()
	close(results)
	var winner session.Record
	successes := 0
	for result := range results {
		if result.err == nil {
			successes++
			winner = result.record
		} else if !errors.Is(result.err, session.ErrConflict) {
			t.Errorf("losing Begin error = %v, want ErrConflict", result.err)
		}
	}
	if successes != 1 {
		t.Fatalf("successful Begin calls = %d, want 1", successes)
	}
	current, err := store.Query(context.Background(), nodeA, testPlayer)
	if err != nil || current != winner {
		t.Fatalf("winner was not persisted: current=%+v winner=%+v err=%v", current, winner, err)
	}
}

func TestSnapshotSizeBoundary(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	transferID := strings.Repeat("3", 32)
	acquireForTest(t, store, nodeA, testPlayer)
	beginForTest(t, store, testPlayer, transferID)
	tooLarge := bytes.Repeat([]byte{0x5a}, session.MaxSnapshotBytes+1)
	if _, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, tooLarge, checksumOf(tooLarge)); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("oversized Seal error = %v", err)
	}
	current, err := store.Query(ctx, nodeA, testPlayer)
	if err != nil || current.State != session.Sealing || current.SessionEpoch != 1 || current.SnapshotChecksum != "" {
		t.Fatalf("oversized Seal changed record: %+v, %v", current, err)
	}
	largest := tooLarge[:session.MaxSnapshotBytes]
	checksum := checksumOf(largest)
	sealed, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, largest, checksum)
	if err != nil || sealed.SnapshotSize != session.MaxSnapshotBytes || sealed.State != session.Sealed {
		t.Fatalf("16MiB Seal = %+v, %v", sealed, err)
	}
	_, snapshot, restore, err := store.PrepareJoin(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || !restore || len(snapshot) != session.MaxSnapshotBytes {
		t.Fatalf("16MiB PrepareJoin len=%d restore=%v err=%v", len(snapshot), restore, err)
	}
}

func TestContextCancellationAndClose(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.Acquire(cancelled, nodeA, testPlayer); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled Acquire error = %v", err)
	}
	if _, err := store.Query(context.Background(), nodeA, testPlayer); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("cancelled Acquire persisted a record: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	transferID := strings.Repeat("4", 32)
	checksum := checksumOf([]byte("payload"))
	calls := map[string]func() error{
		"Acquire": func() error { _, err := store.Acquire(context.Background(), nodeA, testPlayer); return err },
		"Query":   func() error { _, err := store.Query(context.Background(), nodeA, testPlayer); return err },
		"Begin": func() error {
			_, err := store.Begin(context.Background(), nodeA, testPlayer, 1, nodeB, transferID)
			return err
		},
		"Seal": func() error {
			_, err := store.Seal(context.Background(), nodeA, testPlayer, transferID, 1, []byte("payload"), checksum)
			return err
		},
		"TargetReady": func() error {
			_, err := store.TargetReady(context.Background(), nodeB, testPlayer, transferID, 2, checksum)
			return err
		},
		"Commit": func() error {
			_, err := store.Commit(context.Background(), nodeA, testPlayer, transferID, 2, checksum)
			return err
		},
		"MarkTransferSent": func() error {
			_, err := store.MarkTransferSent(context.Background(), nodeA, testPlayer, transferID, 2, checksum)
			return err
		},
		"PrepareJoin": func() error {
			_, _, _, err := store.PrepareJoin(context.Background(), nodeB, testPlayer, transferID, 2, checksum)
			return err
		},
		"JoinComplete": func() error {
			_, err := store.JoinComplete(context.Background(), nodeB, testPlayer, transferID, 2, checksum)
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) { requireErrorIs(t, call(), session.ErrClosed) })
	}
}

func TestEveryLoadValidatesPersistedRecord(t *testing.T) {
	root := t.TempDir()
	store := openTestStore(t, root)
	record := acquireForTest(t, store, nodeA, testPlayer)
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	record.State = "CORRUPT"
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(filepath.Join(root, "sessions.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(func(tx *bolt.Tx) error { return tx.Bucket([]byte("records")).Put([]byte(testPlayer), encoded) })
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	store = openTestStore(t, root)
	if _, err := store.Query(context.Background(), nodeA, testPlayer); err == nil {
		t.Fatal("Query accepted a semantically invalid persisted record")
	}
	if _, err := os.Stat(filepath.Join(root, "sessions.db")); err != nil {
		t.Fatalf("independent sessions.db missing: %v", err)
	}
}

func TestPlayerDataReplicationVersionsAndPersists(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory)
	ctx := context.Background()
	first := []byte("player-data-v1")
	second := []byte("player-data-v2")
	if _, _, err := store.GetPlayerData(ctx, nodeA, testPlayer); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("missing player data error = %v, want ErrNotFound", err)
	}
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, first, "not-a-checksum"); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("bad checksum error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.PutPlayerData(ctx, "bad node", testPlayer, first, checksumOf(first)); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("bad node error = %v, want ErrInvalidRequest", err)
	}
	record, err := store.PutPlayerData(ctx, nodeA, testPlayer, first, checksumOf(first))
	if err != nil {
		t.Fatalf("PutPlayerData first: %v", err)
	}
	if record.Version != 1 || record.SourceNodeID != nodeA || record.SnapshotSize != int64(len(first)) {
		t.Fatalf("unexpected first record: %+v", record)
	}
	record, err = store.PutPlayerData(ctx, nodeB, testPlayer, second, checksumOf(second))
	if err != nil {
		t.Fatalf("PutPlayerData second: %v", err)
	}
	if record.Version != 2 || record.SourceNodeID != nodeB {
		t.Fatalf("unexpected second record: %+v", record)
	}
	gotRecord, snapshot, err := store.GetPlayerData(ctx, nodeC, testPlayer)
	if err != nil {
		t.Fatalf("GetPlayerData: %v", err)
	}
	if gotRecord.Version != 2 || !bytes.Equal(snapshot, second) {
		t.Fatalf("unexpected replicated data: record=%+v snapshot=%q", gotRecord, snapshot)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := session.Open(directory)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	afterRestart, afterSnapshot, err := reopened.GetPlayerData(ctx, nodeA, testPlayer)
	if err != nil {
		t.Fatalf("GetPlayerData after restart: %v", err)
	}
	if afterRestart.Version != 2 || !bytes.Equal(afterSnapshot, second) {
		t.Fatalf("unexpected data after restart: record=%+v snapshot=%q", afterRestart, afterSnapshot)
	}
}
