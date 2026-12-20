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
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/session"
	bolt "go.etcd.io/bbolt"
)

const secondPlayer = "223e4567-e89b-42d3-a456-426614174001"

var playerRegion = region.ID{World: "minecraft:overworld", X: 100, Z: 100}

func takeoverLease(nodeID string) session.RegionLeasePrecondition {
	return session.RegionLeasePrecondition{Epoch: 1, Owner: nodeID, State: region.Leader,
		ExpiresAt: time.Now().UTC().Add(time.Minute)}
}

func expiredTakeoverLease(nodeID string) session.RegionLeasePrecondition {
	return session.RegionLeasePrecondition{Epoch: 1, Owner: nodeID, State: region.Leader,
		ExpiresAt: time.Now().UTC().Add(-time.Minute)}
}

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
	query, err := store.QueryPlayerData(ctx, nodeC, testPlayer)
	if err != nil || query.Record.Version != 2 || query.Record.RegionWorld != playerRegion.World || query.Record.RegionX != playerRegion.X || query.Record.RegionZ != playerRegion.Z ||
		!query.HasSession || query.Session.OwnerNodeID != nodeA || query.Session.SessionEpoch != 1 || query.Session.State != session.ACTIVE {
		t.Fatalf("QueryPlayerData = %+v, %v", query, err)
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
	taken, err := store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion, takeoverLease(nodeB))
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
	idempotent, err := store.Takeover(ctx, nodeB, testPlayer, 2, playerRegion, takeoverLease(nodeB))
	if err != nil || idempotent != taken {
		t.Fatalf("idempotent Takeover = %+v, %v; want %+v", idempotent, err, taken)
	}
	returned, err := store.Takeover(ctx, nodeA, testPlayer, 2, playerRegion, takeoverLease(nodeA))
	if err != nil || returned.OwnerNodeID != nodeA || returned.SessionEpoch != 3 || returned.State != session.ACTIVE {
		t.Fatalf("takeover back = %+v, %v", returned, err)
	}
	_, err = store.PutPlayerData(ctx, nodeB, testPlayer, 2, 3, []byte("late"), checksumOf([]byte("late")), playerRegion)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.PutPlayerData(ctx, nodeB, testPlayer, 3, 3, []byte("late"), checksumOf([]byte("late")), playerRegion)
	requirePlayerDataFence(t, err, "not_owner")
	_, err = store.Takeover(ctx, nodeB, testPlayer, 2, playerRegion, takeoverLease(nodeB))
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
	_, err := store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion, takeoverLease(nodeB))
	requirePlayerDataFence(t, err, "region_missing")
	noRegion := []byte("no-region")
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, 1, 0, noRegion, checksumOf(noRegion), region.ID{}); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("put without region error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, 1, 0, noRegion, checksumOf(noRegion), region.ID{X: 1}); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("put with coordinates but no world error = %v, want ErrInvalidRequest", err)
	}
	acquireForTest(t, store, nodeA, secondPlayer)
	putPlayerDataForTest(t, store, secondPlayer, nodeA, 1, 0, []byte("with-region"), playerRegion)
	otherRegion := region.ID{World: "minecraft:overworld", X: 104, Z: 100}
	_, err = store.Takeover(ctx, nodeB, secondPlayer, 1, otherRegion, takeoverLease(nodeB))
	requirePlayerDataFence(t, err, "region_mismatch")
	if _, err := store.Takeover(ctx, nodeB, secondPlayer, 0, playerRegion, takeoverLease(nodeB)); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("missing expected epoch error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.Takeover(ctx, nodeB, secondPlayer, 1, region.ID{World: "bad world!", X: 1}, takeoverLease(nodeB)); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("invalid region error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.Takeover(ctx, nodeB, "323e4567-e89b-42d3-a456-426614174002", 1, playerRegion, takeoverLease(nodeB)); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("unknown player takeover error = %v, want ErrNotFound", err)
	}
	if _, err := store.Takeover(ctx, nodeB, secondPlayer, 1, playerRegion, expiredTakeoverLease(nodeB)); !errors.Is(err, session.ErrRegionLease) {
		t.Fatalf("expired lease takeover error = %v, want ErrRegionLease", err)
	}
	if _, err := store.Takeover(ctx, nodeB, secondPlayer, 1, playerRegion, takeoverLease(nodeA)); !errors.Is(err, session.ErrRegionLease) {
		t.Fatalf("foreign lease takeover error = %v, want ErrRegionLease", err)
	}
	taken, err := store.Takeover(ctx, nodeB, secondPlayer, 1, playerRegion, takeoverLease(nodeB))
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
	if _, err := store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion, takeoverLease(nodeB)); !errors.Is(err, session.ErrConflict) {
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

func rewritePlayerSessionDB(t *testing.T, directory string, update func(*bolt.Tx) error) {
	t.Helper()
	database, err := bolt.Open(filepath.Join(directory, "sessions.db"), 0o600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = database.Update(update)
	if closeErr := database.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestTakeoverRejectsRecordWithoutRegion(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory)
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	snapshot := []byte("format2-no-region")
	record := session.PlayerDataRecord{
		FormatVersion: 2, PlayerUUID: testPlayer, Version: 1, SourceNodeID: nodeA,
		OwnerNodeID: nodeA, SessionEpoch: 1, SnapshotChecksum: checksumOf(snapshot), SnapshotSize: int64(len(snapshot)),
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	rewritePlayerSessionDB(t, directory, func(tx *bolt.Tx) error {
		if err := tx.Bucket([]byte("player_data")).Put([]byte(testPlayer), encoded); err != nil {
			return err
		}
		return tx.Bucket([]byte("player_data_snapshots")).Put([]byte(testPlayer), snapshot)
	})
	reopened, err := session.Open(directory)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	got, gotSnapshot, err := reopened.GetPlayerData(ctx, nodeA, testPlayer, 1)
	if err != nil || got.RegionWorld != "" || !bytes.Equal(gotSnapshot, snapshot) {
		t.Fatalf("backward-compatible GetPlayerData = %+v, %q, %v", got, gotSnapshot, err)
	}
	_, err = reopened.Takeover(ctx, nodeB, testPlayer, 1, playerRegion, takeoverLease(nodeB))
	fence := requirePlayerDataFence(t, err, "region_missing")
	if fence.Version != 1 || fence.OwnerNodeID != nodeA || fence.SessionEpoch != 1 || fence.State != session.ACTIVE {
		t.Fatalf("unexpected region-missing fence: %+v", fence)
	}
}

func TestTakeoverRejectsActiveTransferTombstone(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, []byte("before-transfer"), playerRegion)
	transferID := "0123456789abcdef0123456789abcdef"
	if _, err := store.Begin(ctx, nodeA, testPlayer, 1, nodeB, transferID); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	snapshot := []byte("transfer-snapshot")
	checksum := checksumOf(snapshot)
	if _, err := store.Seal(ctx, nodeA, testPlayer, transferID, 1, snapshot, checksum); err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if _, err := store.TargetReady(ctx, nodeB, testPlayer, transferID, 2, checksum); err != nil {
		t.Fatalf("TargetReady: %v", err)
	}
	if _, err := store.Commit(ctx, nodeA, testPlayer, transferID, 2, checksum); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	tombstone, err := store.JoinComplete(ctx, nodeB, testPlayer, transferID, 2, checksum)
	if err != nil || tombstone.State != session.ACTIVE || tombstone.OwnerNodeID != nodeB || tombstone.SourceNodeID != nodeA ||
		tombstone.TargetNodeID != nodeB || tombstone.TransferID != transferID || tombstone.TransferSourceEpoch != 1 {
		t.Fatalf("JoinComplete tombstone = %+v, %v", tombstone, err)
	}
	if _, err := store.Takeover(ctx, nodeC, testPlayer, 2, playerRegion, takeoverLease(nodeC)); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("takeover of ACTIVE transfer tombstone by another node error = %v, want ErrConflict", err)
	}
	if _, err := store.Takeover(ctx, nodeB, testPlayer, 2, playerRegion, takeoverLease(nodeB)); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("takeover of ACTIVE transfer tombstone by target error = %v, want ErrConflict", err)
	}
}

func TestAcquireFailsClosedAndClaimRecoversPairedData(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory)
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	first := []byte("paired-v1")
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, first, playerRegion)
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	rewritePlayerSessionDB(t, directory, func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("records")).Delete([]byte(testPlayer))
	})
	reopened, err := session.Open(directory)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	store = reopened
	if _, err := store.Query(ctx, nodeA, testPlayer); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("Query with missing session error = %v, want ErrNotFound", err)
	}
	for _, node := range []string{nodeA, nodeB} {
		_, err := store.Acquire(ctx, node, testPlayer)
		var missing *session.PlayerDataWithoutSessionError
		if !errors.As(err, &missing) || !errors.Is(err, session.ErrPlayerDataWithoutSession) {
			t.Fatalf("Acquire(%s) with player data but no session error = %v, want PlayerDataWithoutSessionError", node, err)
		}
		if missing.Version != 1 || missing.OwnerNodeID != nodeA || missing.SessionEpoch != 1 {
			t.Fatalf("unexpected Acquire conflict detail: %+v", missing)
		}
	}
	if _, _, err := store.GetPlayerData(ctx, nodeA, testPlayer, 1); err == nil {
		t.Fatal("GetPlayerData with missing session succeeded")
	} else {
		fence := requirePlayerDataFence(t, err, "session_missing")
		if fence.Version != 1 || fence.OwnerNodeID != "" || fence.SessionEpoch != 0 || fence.State != "" {
			t.Fatalf("unexpected session-missing fence: %+v", fence)
		}
	}
	query, err := store.QueryPlayerData(ctx, nodeC, testPlayer)
	if err != nil || query.HasSession || query.Record.Version != 1 || query.Record.RegionWorld != playerRegion.World {
		t.Fatalf("QueryPlayerData without session = %+v, %v", query, err)
	}
	wrongRegion := region.ID{World: "minecraft:overworld", X: 104, Z: 100}
	if _, err := store.Claim(ctx, nodeB, testPlayer, region.ID{}, takeoverLease(nodeB)); !errors.Is(err, session.ErrInvalidRequest) {
		t.Fatalf("claim without region error = %v, want ErrInvalidRequest", err)
	}
	if _, err := store.Claim(ctx, nodeB, testPlayer, playerRegion, expiredTakeoverLease(nodeB)); !errors.Is(err, session.ErrRegionLease) {
		t.Fatalf("claim with expired lease error = %v, want ErrRegionLease", err)
	}
	if _, err := store.Claim(ctx, nodeB, testPlayer, playerRegion, takeoverLease(nodeA)); !errors.Is(err, session.ErrRegionLease) {
		t.Fatalf("claim with foreign lease error = %v, want ErrRegionLease", err)
	}
	_, err = store.Claim(ctx, nodeB, testPlayer, wrongRegion, takeoverLease(nodeB))
	fence := requirePlayerDataFence(t, err, "region_mismatch")
	if fence.Version != 1 || fence.OwnerNodeID != "" || fence.SessionEpoch != 0 || fence.State != "" {
		t.Fatalf("unexpected claim region-mismatch fence: %+v", fence)
	}
	if _, err := store.Claim(ctx, nodeB, secondPlayer, playerRegion, takeoverLease(nodeB)); !errors.Is(err, session.ErrNotFound) {
		t.Fatalf("claim without player data error = %v, want ErrNotFound", err)
	}
	claimed, err := store.Claim(ctx, nodeB, testPlayer, playerRegion, takeoverLease(nodeB))
	if err != nil || claimed.State != session.ACTIVE || claimed.OwnerNodeID != nodeB || claimed.SessionEpoch != 1 || claimed.TransferID != "" {
		t.Fatalf("Claim = %+v, %v", claimed, err)
	}
	if _, err := store.Claim(ctx, nodeA, testPlayer, playerRegion, takeoverLease(nodeA)); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("repeated Claim error = %v, want ErrConflict", err)
	}
	query, err = store.QueryPlayerData(ctx, nodeC, testPlayer)
	if err != nil || !query.HasSession || query.Session.OwnerNodeID != nodeB || query.Session.SessionEpoch != 1 ||
		query.Session.State != session.ACTIVE || query.Record.OwnerNodeID != nodeA || query.Record.SessionEpoch != 1 {
		t.Fatalf("QueryPlayerData after claim = %+v, %v", query, err)
	}
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, 1, 1, []byte("old"), checksumOf([]byte("old")), playerRegion); err == nil {
		t.Fatal("pre-claim node wrote after claim")
	} else {
		requirePlayerDataFence(t, err, "not_owner")
	}
	second := []byte("paired-v2")
	secondRecord := putPlayerDataForTest(t, store, testPlayer, nodeB, 1, 1, second, playerRegion)
	if secondRecord.Version != 2 || secondRecord.OwnerNodeID != nodeB || secondRecord.SessionEpoch != 1 || secondRecord.PreviousVersion != 1 {
		t.Fatalf("unexpected post-claim record: %+v", secondRecord)
	}
	got, gotSnapshot, err := store.GetPlayerData(ctx, nodeB, testPlayer, 1)
	if err != nil || got.Version != 2 || !bytes.Equal(gotSnapshot, second) {
		t.Fatalf("GetPlayerData after claim = %+v, %q, %v", got, gotSnapshot, err)
	}
	if _, err := store.Acquire(ctx, nodeB, testPlayer); err != nil {
		t.Fatalf("idempotent Acquire after claim: %v", err)
	}
	if _, err := store.Acquire(ctx, nodeA, testPlayer); !errors.Is(err, session.ErrConflict) {
		t.Fatalf("Acquire by other node after claim error = %v, want ErrConflict", err)
	}
}

func TestConcurrentTakeoverHasOneWinner(t *testing.T) {
	store := openTestStore(t, t.TempDir())
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, []byte("concurrent-takeover"), playerRegion)
	const takers = 8
	start := make(chan struct{})
	type result struct {
		node   string
		record session.Record
		err    error
	}
	results := make(chan result, takers)
	var wait sync.WaitGroup
	for index := range takers {
		node := "taker-" + strconv.Itoa(index)
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			record, err := store.Takeover(ctx, node, testPlayer, 1, playerRegion, takeoverLease(node))
			results <- result{node: node, record: record, err: err}
		}()
	}
	close(start)
	wait.Wait()
	close(results)
	winner := ""
	conflicts := 0
	for outcome := range results {
		if outcome.err == nil {
			if winner != "" {
				t.Fatalf("multiple takeover winners: %s and %s", winner, outcome.node)
			}
			winner = outcome.node
			if outcome.record.OwnerNodeID != outcome.node || outcome.record.SessionEpoch != 2 || outcome.record.State != session.ACTIVE {
				t.Fatalf("unexpected takeover winner record: %+v", outcome.record)
			}
			continue
		}
		if !errors.Is(outcome.err, session.ErrConflict) {
			t.Fatalf("concurrent takeover by %s error = %v, want ErrConflict", outcome.node, outcome.err)
		}
		conflicts++
	}
	if winner == "" || conflicts != takers-1 {
		t.Fatalf("takeover results: winner=%q conflicts=%d, want 1/%d", winner, conflicts, takers-1)
	}
	sessionRecord, err := store.Query(ctx, winner, testPlayer)
	if err != nil || sessionRecord.OwnerNodeID != winner || sessionRecord.SessionEpoch != 2 {
		t.Fatalf("persisted session after concurrent takeover = %+v, %v", sessionRecord, err)
	}
	if _, err := store.PutPlayerData(ctx, nodeA, testPlayer, 1, 1, []byte("late"), checksumOf([]byte("late")), playerRegion); err == nil {
		t.Fatal("old owner wrote after concurrent takeover")
	} else {
		requirePlayerDataFence(t, err, "not_owner")
	}
}

func TestPlayerDataTakeoverSurvivesRestart(t *testing.T) {
	directory := t.TempDir()
	store := openTestStore(t, directory)
	ctx := context.Background()
	acquireForTest(t, store, nodeA, testPlayer)
	first := []byte("takeover-restart-v1")
	putPlayerDataForTest(t, store, testPlayer, nodeA, 1, 0, first, playerRegion)
	if _, err := store.Takeover(ctx, nodeB, testPlayer, 1, playerRegion, takeoverLease(nodeB)); err != nil {
		t.Fatalf("Takeover before restart: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := session.Open(directory)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	sessionRecord, err := reopened.Query(ctx, nodeB, testPlayer)
	if err != nil || sessionRecord.OwnerNodeID != nodeB || sessionRecord.SessionEpoch != 2 || sessionRecord.State != session.ACTIVE {
		t.Fatalf("session after restart = %+v, %v", sessionRecord, err)
	}
	got, gotSnapshot, err := reopened.GetPlayerData(ctx, nodeB, testPlayer, 2)
	if err != nil || got.Version != 1 || !bytes.Equal(gotSnapshot, first) {
		t.Fatalf("GetPlayerData after takeover restart = %+v, %q, %v", got, gotSnapshot, err)
	}
	if _, _, err := reopened.GetPlayerData(ctx, nodeA, testPlayer, 1); err == nil {
		t.Fatal("old owner read after takeover restart")
	} else {
		requirePlayerDataFence(t, err, "not_owner")
	}
	if _, err := reopened.PutPlayerData(ctx, nodeA, testPlayer, 1, 1, []byte("old"), checksumOf([]byte("old")), playerRegion); err == nil {
		t.Fatal("old owner wrote after takeover restart")
	} else {
		requirePlayerDataFence(t, err, "not_owner")
	}
	if _, err := reopened.Takeover(ctx, nodeC, testPlayer, 2, playerRegion, takeoverLease(nodeC)); err != nil {
		t.Fatalf("second Takeover after restart: %v", err)
	}
	if _, err := reopened.PutPlayerData(ctx, nodeB, testPlayer, 2, 1, []byte("stale"), checksumOf([]byte("stale")), playerRegion); err == nil {
		t.Fatal("fenced owner wrote after second takeover")
	} else {
		requirePlayerDataFence(t, err, "not_owner")
	}
	second := []byte("takeover-restart-v2")
	secondRecord := putPlayerDataForTest(t, reopened, testPlayer, nodeC, 3, 1, second, playerRegion)
	if secondRecord.Version != 2 || secondRecord.OwnerNodeID != nodeC || secondRecord.SessionEpoch != 3 || secondRecord.PreviousVersion != 1 {
		t.Fatalf("unexpected record after restarted takeover: %+v", secondRecord)
	}
}
