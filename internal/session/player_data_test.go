package session_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

const secondPlayer = "223e4567-e89b-42d3-a456-426614174001"

var playerRegion = region.ID{World: "minecraft:overworld", X: 100, Z: 100}

func putPlayerDataForTest(t *testing.T, store *session.Store, playerUUID, nodeID string, epoch, expected uint64, snapshot []byte, playerRegion region.ID) session.PlayerDataRecord {
	t.Helper()
	record, err := store.PutPlayerData(context.Background(), nodeID, playerUUID, epoch, expected, snapshot, checksumOf(snapshot), playerRegion)
	if err != nil {
		t.Fatalf("PutPlayerData: %v", err)
	}
	return record
}

func requirePlayerDataFence(t *testing.T, err error, reason string) *session.PlayerDataFenceError {
	t.Helper()
	var fence *session.PlayerDataFenceError
	if !errors.As(err, &fence) {
		t.Fatalf("error = %v, want a *session.PlayerDataFenceError", err)
	}
	if fence.Reason != reason {
		t.Fatalf("fence reason = %q, want %q", fence.Reason, reason)
	}
	if !errors.Is(err, session.ErrPlayerDataFence) {
		t.Fatalf("fence error does not wrap ErrPlayerDataFence: %v", err)
	}
	return fence
}

func requireVersionConflict(t *testing.T, err error, expected, current uint64) *session.PlayerDataVersionConflictError {
	t.Helper()
	var conflict *session.PlayerDataVersionConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("error = %v, want a *session.PlayerDataVersionConflictError", err)
	}
	if conflict.ExpectedVersion != expected || conflict.CurrentVersion != current {
		t.Fatalf("conflict = %+v, want expected=%d current=%d", conflict, expected, current)
	}
	if !errors.Is(err, session.ErrPlayerDataVersionConflict) {
		t.Fatalf("conflict error does not wrap ErrPlayerDataVersionConflict: %v", err)
	}
	return conflict
}

func TestPlayerDataFencedLifecycle(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory)
	ctx := context.Background()
	active := acquireForTest(t, store, nodeA, testPlayer)
	if active.SessionEpoch != 1 || active.OwnerNodeID != nodeA {
		t.Fatalf("unexpected active session: %+v", active)
	}
	first := []byte("player-data-v1")
	second := []byte("player-data-v2")
	if _, _, err := store.GetPlayerData(ctx, nodeA, testPlayer, 1); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("missing player data error = %v, want ErrNotFound", err)
	}
	_, _, err := store.GetPlayerData(ctx, nodeA, testPlayer, 2)
	requirePlayerDataFence(t, err, "session_epoch_mismatch")
	_, _, err = store.GetPlayerData(ctx, nodeB, testPlayer, 1)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.PutPlayerData(ctx, nodeB, testPlayer, 1, 0, first, checksumOf(first), playerRegion)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.PutPlayerData(ctx, nodeA, testPlayer, 2, 0, first, checksumOf(first), playerRegion)
	requirePlayerDataFence(t, err, "session_epoch_mismatch")
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, 1, 0, first, "not-a-checksum", playerRegion); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("bad checksum error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, 1, 0, first, checksumOf(first), region.ID{World: "bad world!", X: 1}); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("bad region error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, 0, 0, first, checksumOf(first), playerRegion); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("missing epoch error = %v, want ErrInvalidRequest", err)
	}
	firstRecord := putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, first, playerRegion)
	if firstRecord.FormatVersion != 2 || firstRecord.Version != 1 || firstRecord.SourceNodeID != nodeA ||
		firstRecord.OwnerNodeID != nodeA || firstRecord.SessionEpoch != 1 || firstRecord.PreviousVersion != 0 ||
		firstRecord.PreviousChecksum != "" || firstRecord.RegionWorld != playerRegion.World ||
		firstRecord.RegionX != playerRegion.X || firstRecord.RegionZ != playerRegion.Z {
		t.Fatalf("unexpected first record: %+v", firstRecord)
	}
	gotRecord, gotSnapshot, err := store.GetPlayerData(ctx, nodeA, testPlayer, 1)
	if err != nil || gotRecord != firstRecord || !bytes.Equal(gotSnapshot, first) {
		t.Fatalf("GetPlayerData = %+v, %q, %v", gotRecord, gotSnapshot, err)
	}
	_, err = store.PutPlayerData(ctx, nodeA, testPlayer, 1, 0, second, checksumOf(second), playerRegion)
	conflict := requireVersionConflict(t, err, 0, 1)
	if conflict.OwnerNodeID != nodeA || conflict.SessionEpoch != 1 || conflict.State != session.ACTIVE {
		t.Fatalf("unexpected conflict details: %+v", conflict)
	}
	secondRecord := putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 1, second, playerRegion)
	if secondRecord.Version != 2 || secondRecord.PreviousVersion != 1 ||
		secondRecord.PreviousChecksum != checksumOf(first) || secondRecord.SourceNodeID != nodeA {
		t.Fatalf("unexpected second record: %+v", secondRecord)
	}
	previousRecord, previousSnapshot, err := store.GetPreviousPlayerData(ctx, nodeA, testPlayer, 1)
	if err != nil || previousRecord.Version != 1 || !bytes.Equal(previousSnapshot, first) || previousRecord.SnapshotChecksum != checksumOf(first) {
		t.Fatalf("GetPreviousPlayerData = %+v, %q, %v", previousRecord, previousSnapshot, err)
	}
	_, _, err = store.GetPreviousPlayerData(ctx, nodeB, testPlayer, 1)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.PutPlayerData(ctx, nodeA, testPlayer, 1, 1, []byte("stale"), checksumOf([]byte("stale")), playerRegion)
	requireVersionConflict(t, err, 1, 2)
	metadata, err := store.QueryPlayerData(ctx, nodeC, testPlayer)
	if err != nil || metadata.Version != 2 || metadata.RegionWorld != playerRegion.World || metadata.RegionX != playerRegion.X || metadata.RegionZ != playerRegion.Z {
		t.Fatalf("QueryPlayerData = %+v, %v", metadata, err)
	}
}

func TestPlayerDataTakeoverFencesTheOldWriter(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	first := []byte("takeover-v1")
	second := []byte("takeover-v2")
	third := []byte("takeover-v3")
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, first, playerRegion)
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 1, second, playerRegion)
	taken, err := store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion)
	if err != nil || taken.State != session.ACTIVE || taken.OwnerNodeID != nodeB || taken.SessionEpoch != 2 ||
		taken.TransferID != "" || taken.SourceNodeID != "" || taken.TargetNodeID != "" {
		t.Fatalf("Takeover = %+v, %v", taken, err)
	}
	_, _, err = store.GetPlayerData(ctx, nodeA, testPlayer, 1)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.PutPlayerData(ctx, nodeA, testPlayer, 1, 2, third, checksumOf(third), playerRegion)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.PutPlayerData(ctx, nodeA, testPlayer, 2, 2, third, checksumOf(third), playerRegion)
	requirePlayerDataFence(t, err, "not_owner")
	_, _, err = store.GetPreviousPlayerData(ctx, nodeA, testPlayer, 1)
	requirePlayerDataFence(t, err, "not_owner")
	takenRecord := putPlayerDataForTest(t, store, testPlayer, nodeB, 2, 2, third, playerRegion)
	if takenRecord.Version != 3 || takenRecord.OwnerNodeID != nodeB || takenRecord.SessionEpoch != 2 ||
		takenRecord.SourceNodeID != nodeB || takenRecord.PreviousVersion != 2 || takenRecord.PreviousChecksum != checksumOf(second) {
		t.Fatalf("unexpected takeover record: %+v", takenRecord)
	}
	previousRecord, previousSnapshot, err := store.GetPreviousPlayerData(ctx, nodeB, testPlayer, 2)
	if err != nil || previousRecord.Version != 2 || !bytes.Equal(previousSnapshot, second) {
		t.Fatalf("GetPreviousPlayerData after takeover = %+v, %q, %v", previousRecord, previousSnapshot, err)
	}
	idempotent, err := store.Takeover(ctx, nodeB, testPlayer, 2, playerRegion)
	if err != nil || idempotent != taken {
		t.Fatalf("idempotent Takeover = %+v, %v; want %+v", idempotent, err, taken)
	}
	returned, err := store.Takeover(ctx, nodeA, testPlayer, 2, playerRegion)
	if err != nil || returned.OwnerNodeID != nodeA || returned.SessionEpoch != 3 || returned.State != session.ACTIVE {
		t.Fatalf("takeover back = %+v, %v", returned, err)
	}
	_, err = store.PutPlayerData(ctx, nodeB, testPlayer, 2, 3, []byte("late"), checksumOf([]byte("late")), playerRegion)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.PutPlayerData(ctx, nodeB, testPlayer, 3, 3, []byte("late"), checksumOf([]byte("late")), playerRegion)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.Takeover(ctx, nodeB, testPlayer, 2, playerRegion)
	if !errors.Is(err, session.ErrConflict) {
		t.Fatalf("stale takeover error = %v, want ErrConflict", err)
	}
	fourth := []byte("takeover-v4")
	restored := putPlayerDataForTest(t, store, testPlayer, nodeA, 3, 3, fourth, playerRegion)
	if restored.Version != 4 || restored.OwnerNodeID != nodeA || restored.SessionEpoch != 3 || restored.PreviousVersion != 3 {
		t.Fatalf("unexpected restored-owner record: %+v", restored)
	}
}

func TestTakeoverRequiresRecordedRegion(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	_, err := store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion)
	requirePlayerDataFence(t, err, "region_missing")
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, []byte("no-region"), region.ID{})
	_, err = store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion)
	requirePlayerDataFence(t, err, "region_missing")
	acquireForTest(t, store, nodeA, secondPlayer)
	putPlayerDataForTest(t, store, secondPlayer, nodeA, 1, 0, []byte("with-region"), playerRegion)
	otherRegion := region.ID{World: "minecraft:overworld", X: 104, Z: 100}
	_, err = store.Takeover(ctx, nodeB, secondPlayer, 1, otherRegion)
	requirePlayerDataFence(t, err, "region_mismatch")
	if _, err := store.Takeover(ctx, nodeB, secondPlayer, 0, playerRegion); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("missing expected epoch error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.Takeover(ctx, nodeB, secondPlayer, 1, region.ID{World: "bad world!", X: 1}); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("invalid region error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.Takeover(ctx, nodeB, "323e4567-e89b-42d3-a456-426614174002", 1, playerRegion); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("unknown player takeover error = %v, want ErrNotFound", err)
	}
	taken, err := store.Takeover(ctx, nodeB, secondPlayer, 1, playerRegion)
	if err != nil || taken.OwnerNodeID != nodeB || taken.SessionEpoch != 2 {
		t.Fatalf("valid takeover = %+v, %v", taken, err)
	}
}

func TestTakeoverRejectsNonPristineActiveSession(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, []byte("sealing"), playerRegion)
	transferID := "0123456789abcdef0123456789abcdef"
	if _, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeB, transferID); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err := store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("takeover of a SEALING session error = %v, want ErrConflict", err)
	}
}

func TestPlayerDataConcurrentPutHasOneWinner(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	base := []byte("concurrent-base")
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, base, playerRegion)
	const writers = 8
	results := make(chan error, writers)
	var wait sync.WaitGroup
	payloads := make([][]byte, writers)
	for index := range writers {
		payloads[index] = []byte("concurrent-" + strconv.Itoa(index))
		wait.Add(1)
		go func(payload []byte) {
			defer wait.Done()
			_, err := store.PutPlayerData(ctx, nodeA, testPlayer, 1, 1, payload, checksumOf(payload), playerRegion)
			results <- err
		}(payloads[index])
	}
	wait.Wait()
	close(results)
	successes, conflicts := 0, 0
	for err := range results {
		if err == nil {
			successes++
			continue
		}
		conflict := requireVersionConflict(t, err, 1, 2)
		if conflict.OwnerNodeID != nodeA || conflict.SessionEpoch != 1 {
			t.Fatalf("unexpected conflict details: %+v", conflict)
		}
		conflicts++
	}
	if successes != 1 || conflicts != writers-1 {
		t.Fatalf("concurrent results: successes=%d conflicts=%d, want 1/%d", successes, conflicts, writers-1)
	}
	record, snapshot, err := store.GetPlayerData(ctx, nodeA, testPlayer, 1)
	if err != nil || record.Version != 2 || record.PreviousVersion != 1 || record.PreviousChecksum != checksumOf(base) {
		t.Fatalf("GetPlayerData = %+v, %v", record, err)
	}
	matched := false
	for _, payload := range payloads {
		if bytes.Equal(snapshot, payload) {
			matched = true
			break
		}
	}
	if !matched {
		t.Fatalf("winner snapshot is not one of the concurrent payloads")
	}
	previousRecord, previousSnapshot, err := store.GetPreviousPlayerData(ctx, nodeA, testPlayer, 1)
	if err != nil || previousRecord.Version != 1 || !bytes.Equal(previousSnapshot, base) {
		t.Fatalf("GetPreviousPlayerData = %+v, %q, %v", previousRecord, previousSnapshot, err)
	}
}

func TestPlayerDataPreviousSurvivesRestart(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory)
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	first := []byte("restart-v1")
	second := []byte("restart-v2")
	third := []byte("restart-v3")
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, first, playerRegion)
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 1, second, playerRegion)
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := session.Open(directory)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	record, snapshot, err := reopened.GetPlayerData(ctx, nodeA, testPlayer, 1)
	if err != nil || record.Version != 2 || !bytes.Equal(snapshot, second) {
		t.Fatalf("GetPlayerData after restart = %+v, %q, %v", record, snapshot, err)
	}
	previousRecord, previousSnapshot, err := reopened.GetPreviousPlayerData(ctx, nodeA, testPlayer, 1)
	if err != nil || previousRecord.Version != 1 || !bytes.Equal(previousSnapshot, first) {
		t.Fatalf("GetPreviousPlayerData after restart = %+v, %q, %v", previousRecord, previousSnapshot, err)
	}
	thirdRecord := putPlayerDataForTest(t, reopened, testPlayer, nodeA, 1, 2, third, playerRegion)
	if thirdRecord.Version != 3 || thirdRecord.PreviousVersion != 2 || thirdRecord.PreviousChecksum != checksumOf(second) {
		t.Fatalf("unexpected post-restart record: %+v", thirdRecord)
	}
}

func TestPlayerDataRejectsPreFencingRecord(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory)
	acquireForTest(t, store, nodeA, testPlayer)
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	snapshot := []byte("legacy-v1")
	legacy := map[string]any{
		"format_version": 1, "player_uuid": testPlayer, "version": 1, "source_node_id": nodeA,
		"snapshot_checksum": checksumOf(snapshot), "snapshot_size": len(snapshot),
	}
	encoded, err := json.Marshal(legacy)
	if err != nil {
		t.Fatal(err)
	}
	database, err := bolt.Open(filepath.Join(directory, "sessions.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = database.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket([]byte("player_data")).Put([]byte(testPlayer), encoded); err != nil {
			return err
		}
		return tx.Bucket([]byte("player_data_snapshots")).Put([]byte(testPlayer), snapshot)
	})
	if closeErr := database.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := session.Open(directory)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if _, err := reopened.QueryPlayerData(context.Background(), nodeA, testPlayer); !errors.Is(err, session.ErrUnsupportedPlayerData) {
		t.Fatalf("legacy record query error = %v, want ErrUnsupportedPlayerData", err)
	}
	if _, _, err := reopened.GetPlayerData(context.Background(), nodeA, testPlayer, 1); !errors.Is(err, session.ErrUnsupportedPlayerData) {
		t.Fatalf("legacy record get error = %v, want ErrUnsupportedPlayerData", err)
	}
}
