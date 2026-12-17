package session_test

import (
	"context"
	"strings"
	"testing"

	"github.com/WeaveryMC/loom/internal/session"
)

func TestRestartRecoveryCommittedSnapshotAndActiveNoReplay(t *testing.T) {
	root := t.TempDir()
	transferID := strings.Repeat("a", 32)
	payload := []byte("snapshot retained across coordinator restart")
	store, checksum, _ := committedForFailureTest(t, root, transferID, payload)
	sent, err := store.MarkTransferSent(context.Background(), nodeA, testPlayer, transferID, 2, checksum)
	if err != nil {
		t.Fatalf("MarkTransferSent: %v", err)
	}

	reopenForFailureTest(t, root, &store)
	if current := queryForFailureTest(t, store); current != sent || current.State != session.Committed {
		t.Fatalf("COMMITTED record after reopen = %+v, want %+v", current, sent)
	}
	// Ordinary post-send LOGIN must receive the exact retained snapshot.
	requireRestoreForFailureTest(t, store, transferID, checksum, payload, sent, false)
	active, err := store.JoinComplete(context.Background(), nodeB, testPlayer, transferID, 2, checksum)
	if err != nil {
		t.Fatalf("JoinComplete: %v", err)
	}

	reopenForFailureTest(t, root, &store)
	for attempt := 0; attempt < 2; attempt++ {
		record, snapshot, restore, err := store.PrepareJoinWithIntent(context.Background(), nodeB, testPlayer, transferID, 2, checksum, false)
		if err != nil || record != active || record.State != session.Active || restore || snapshot != nil {
			t.Fatalf("ACTIVE LOGIN after reopen (attempt %d) = %+v, snapshot=%x, restore=%v, err=%v", attempt, record, snapshot, restore, err)
		}
	}
}
