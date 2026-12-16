package session_test

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

const otherTestPlayer = "123e4567-e89b-42d3-a456-426614174001"

// beforeCommitContext cancels Store.withTx's third Err check, after the
// transaction callback has changed values but immediately before tx.Commit.
type beforeCommitContext struct {
	context.Context
	mu     sync.Mutex
	checks int
	done   chan struct{}
	err    error
}

func newBeforeCommitContext() *beforeCommitContext {
	return &beforeCommitContext{Context: context.Background(), done: make(chan struct{})}
}

func (ctx *beforeCommitContext) Done() <-chan struct{} { return ctx.done }

func (ctx *beforeCommitContext) Err() error {
	ctx.mu.Lock()
	defer ctx.mu.Unlock()
	if ctx.err != nil {
		return ctx.err
	}
	ctx.checks++
	if ctx.checks == 3 {
		ctx.err = context.Canceled
		close(ctx.done)
	}
	return ctx.err
}

func committedForFailureTest(t *testing.T, root, transferID string, payload []byte) (*session.Store, string, session.Record) {
	t.Helper()
	store := openTestStore(t, root)
	_, checksum := sealedForTest(t, store, testPlayer, transferID, payload)
	ctx := context.Background()
	if _, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, checksum); err != nil {
		t.Fatalf("TargetReady: %v", err)
	}
	committed, err := store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum)
	if err != nil {
		t.Fatalf("Commit: %v", err)
	}
	return store, checksum, committed
}

func reopenForFailureTest(t *testing.T, root string, store **session.Store) {
	t.Helper()
	if err := (*store).Close(); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}
	*store = openTestStore(t, root)
}

func queryForFailureTest(t *testing.T, store *session.Store) session.Record {
	t.Helper()
	record, err := store.Query(context.Background(), nodeC, testPlayer)
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	return record
}

func requireRestoreForFailureTest(t *testing.T, store *session.Store, transferID, checksum string, payload []byte, want session.Record, transferred bool) {
	t.Helper()
	record, snapshot, restore, err := store.PrepareJoinWithIntent(context.Background(), nodeB, testPlayer, transferID, 2, checksum, transferred)
	if err != nil || record != want || !restore || !bytes.Equal(snapshot, payload) {
		t.Fatalf("PrepareJoin(transferred=%v) = %+v, snapshot=%x, restore=%v, err=%v; want record=%+v, original snapshot, restore=true", transferred, record, snapshot, restore, err, want)
	}
}

func TestMarkTransferSentFailureBeforeCommitAndLostResponse(t *testing.T) {
	root := t.TempDir()
	transferID := strings.Repeat("6", 32)
	payload := []byte("snapshot survives transfer-send marker failures")
	store, checksum, committed := committedForFailureTest(t, root, transferID, payload)
	mark := func(ctx context.Context) (session.Record, error) {
		return store.MarkTransferSent(ctx, nodeA, testPlayer, transferID, 2, checksum)
	}

	if _, err := mark(newBeforeCommitContext()); !errors.Is(err, context.Canceled) {
		t.Fatalf("MarkTransferSent failure before commit error = %v, want context.Canceled", err)
	}
	if current := queryForFailureTest(t, store); current != committed {
		t.Fatalf("failed MarkTransferSent changed record: current=%+v want=%+v", current, committed)
	}
	requireRestoreForFailureTest(t, store, transferID, checksum, payload, committed, true)
	reopenForFailureTest(t, root, &store)
	if current := queryForFailureTest(t, store); current != committed {
		t.Fatalf("failed MarkTransferSent was not rolled back durably: current=%+v want=%+v", current, committed)
	}

	// Commit successfully but deliberately discard the response, as if it were lost.
	if _, err := mark(context.Background()); err != nil {
		t.Fatalf("MarkTransferSent committed call: %v", err)
	}
	sent := queryForFailureTest(t, store)
	wantSent := committed
	wantSent.TransferSent = true
	if sent != wantSent || sent.State != session.Committed || sent.OwnerNodeID != nodeB {
		t.Fatalf("committed MarkTransferSent record = %+v, want %+v", sent, wantSent)
	}
	reopenForFailureTest(t, root, &store)
	retry, err := mark(context.Background())
	if err != nil || retry != sent {
		t.Fatalf("exact MarkTransferSent retry after lost response = %+v, %v; want %+v", retry, err, sent)
	}
	requireRestoreForFailureTest(t, store, transferID, checksum, payload, sent, false)

	for name, test := range map[string]struct {
		call func() (session.Record, error)
		want error
	}{
		"wrong player": {
			call: func() (session.Record, error) {
				return store.MarkTransferSent(context.Background(), nodeA, otherTestPlayer, transferID, 2, checksum)
			},
			want: session.ErrNotFound,
		},
		"wrong actor": {
			call: func() (session.Record, error) {
				return store.MarkTransferSent(context.Background(), nodeB, testPlayer, transferID, 2, checksum)
			},
			want: session.ErrPermission,
		},
		"wrong transfer": {
			call: func() (session.Record, error) {
				return store.MarkTransferSent(context.Background(), nodeA, testPlayer, strings.Repeat("7", 32), 2, checksum)
			},
			want: session.ErrConflict,
		},
		"wrong epoch": {
			call: func() (session.Record, error) {
				return store.MarkTransferSent(context.Background(), nodeA, testPlayer, transferID, 3, checksum)
			},
			want: session.ErrConflict,
		},
		"wrong checksum": {
			call: func() (session.Record, error) {
				return store.MarkTransferSent(context.Background(), nodeA, testPlayer, transferID, 2, strings.Repeat("0", 64))
			},
			want: session.ErrConflict,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := test.call(); !errors.Is(err, test.want) {
				t.Fatalf("non-exact retry error = %v, want %v", err, test.want)
			}
			if current := queryForFailureTest(t, store); current != sent {
				t.Fatalf("non-exact retry changed record: current=%+v want=%+v", current, sent)
			}
			requireRestoreForFailureTest(t, store, transferID, checksum, payload, sent, false)
		})
	}
}

func TestJoinCompleteFailureBeforeCommitAndLostResponse(t *testing.T) {
	root := t.TempDir()
	transferID := strings.Repeat("8", 32)
	payload := []byte("snapshot survives join-complete failure only")
	store, checksum, _ := committedForFailureTest(t, root, transferID, payload)
	sent, err := store.MarkTransferSent(context.Background(), nodeA, testPlayer, transferID, 2, checksum)
	if err != nil {
		t.Fatalf("MarkTransferSent: %v", err)
	}
	join := func(ctx context.Context) (session.Record, error) {
		return store.JoinComplete(ctx, nodeB, testPlayer, transferID, 2, checksum)
	}

	if _, err := join(newBeforeCommitContext()); !errors.Is(err, context.Canceled) {
		t.Fatalf("JoinComplete failure before commit error = %v, want context.Canceled", err)
	}
	if current := queryForFailureTest(t, store); current != sent || current.State != session.Committed {
		t.Fatalf("failed JoinComplete changed record: current=%+v want=%+v", current, sent)
	}
	requireRestoreForFailureTest(t, store, transferID, checksum, payload, sent, true)
	reopenForFailureTest(t, root, &store)
	if current := queryForFailureTest(t, store); current != sent {
		t.Fatalf("failed JoinComplete was not rolled back durably: current=%+v want=%+v", current, sent)
	}
	requireRestoreForFailureTest(t, store, transferID, checksum, payload, sent, false)
	t.Run("wrong player", func(t *testing.T) {
		if _, err := store.JoinComplete(context.Background(), nodeB, otherTestPlayer, transferID, 2, checksum); !errors.Is(err, session.ErrNotFound) {
			t.Fatalf("JoinComplete with wrong player error = %v, want %v", err, session.ErrNotFound)
		}
		if current := queryForFailureTest(t, store); current != sent {
			t.Fatalf("wrong-player JoinComplete changed record: current=%+v want=%+v", current, sent)
		}
		requireRestoreForFailureTest(t, store, transferID, checksum, payload, sent, false)
	})

	// Commit ACTIVE and snapshot deletion but deliberately discard the response.
	if _, err := join(context.Background()); err != nil {
		t.Fatalf("JoinComplete committed call: %v", err)
	}
	active := queryForFailureTest(t, store)
	wantActive := sent
	wantActive.State = session.Active
	if active != wantActive || active.OwnerNodeID != nodeB {
		t.Fatalf("committed JoinComplete record = %+v, want %+v", active, wantActive)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Close before snapshot audit: %v", err)
	}
	db, err := bolt.Open(filepath.Join(root, "sessions.db"), 0o600, nil)
	if err != nil {
		t.Fatalf("open snapshot audit: %v", err)
	}
	err = db.View(func(tx *bolt.Tx) error {
		if snapshot := tx.Bucket([]byte("snapshots")).Get([]byte(testPlayer)); snapshot != nil {
			return errors.New("snapshot bytes remain after successful JoinComplete")
		}
		return nil
	})
	if closeErr := db.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatalf("snapshot audit: %v", err)
	}
	store = openTestStore(t, root)

	retry, err := join(context.Background())
	if err != nil || retry != active {
		t.Fatalf("exact JoinComplete retry after lost response = %+v, %v; want %+v", retry, err, active)
	}
	for name, test := range map[string]struct {
		call func() (session.Record, error)
		want error
	}{
		"wrong actor": {
			call: func() (session.Record, error) {
				return store.JoinComplete(context.Background(), nodeA, testPlayer, transferID, 2, checksum)
			},
			want: session.ErrPermission,
		},
		"wrong transfer": {
			call: func() (session.Record, error) {
				return store.JoinComplete(context.Background(), nodeB, testPlayer, strings.Repeat("9", 32), 2, checksum)
			},
			want: session.ErrConflict,
		},
		"wrong epoch": {
			call: func() (session.Record, error) {
				return store.JoinComplete(context.Background(), nodeB, testPlayer, transferID, 3, checksum)
			},
			want: session.ErrConflict,
		},
		"wrong checksum": {
			call: func() (session.Record, error) {
				return store.JoinComplete(context.Background(), nodeB, testPlayer, transferID, 2, strings.Repeat("0", 64))
			},
			want: session.ErrConflict,
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := test.call(); !errors.Is(err, test.want) {
				t.Fatalf("non-exact retry error = %v, want %v", err, test.want)
			}
			if current := queryForFailureTest(t, store); current != active {
				t.Fatalf("non-exact retry changed record: current=%+v want=%+v", current, active)
			}
		})
	}

	for _, transferred := range []bool{false, true} {
		for attempt := 0; attempt < 2; attempt++ {
			record, snapshot, restore, err := store.PrepareJoinWithIntent(context.Background(), nodeB, testPlayer, transferID, 2, checksum, transferred)
			if err != nil || record != active || restore || snapshot != nil {
				t.Fatalf("post-ACTIVE PrepareJoin(transferred=%v, attempt=%d) = %+v, snapshot=%x, restore=%v, err=%v", transferred, attempt, record, snapshot, restore, err)
			}
		}
	}
}
