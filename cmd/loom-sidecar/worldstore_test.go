package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"net"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	worldStoreTestMaxPayloadBytes  = 4 << 20
	worldStoreTestMaxSnapshotBytes = 64 << 20
)

func TestWorldStorePrimaryRestartProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process WorldStore restart test in short mode")
	}
	directory := t.TempDir()
	binaries := t.TempDir()
	coordinatorBinary := buildCommand(t, binaries, "./cmd/loom-coordinator", "loom-coordinator")
	sidecarBinary := buildCommand(t, binaries, "./cmd/loom-sidecar", "loom-sidecar")

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	nodeA, nodeB := "worldstore-source-"+suffix, "worldstore-target-"+suffix
	identityA := filepath.Join(directory, "source.key")
	identityB := filepath.Join(directory, "target.key")
	identityCoordinator := filepath.Join(directory, "coordinator.key")
	peerA := newPeerIdentity(t, identityA)
	peerB := newPeerIdentity(t, identityB)
	peerCoordinator := newPeerIdentity(t, identityCoordinator)
	leaseDirectory := filepath.Join(directory, "authority-store")
	journalDirectory := filepath.Join(directory, "world-store-journal")

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)

	startPrimary := func(listen string) (*childProcess, string) {
		t.Helper()
		// The advertised address includes the authenticated peer; the bind address does not.
		bind, _, _ := strings.Cut(listen, "/p2p/")
		primary := startCommand(t, coordinatorBinary,
			"serve-region-authority",
			"--store", leaseDirectory,
			"--world-store", journalDirectory,
			"--identity", identityCoordinator,
			"--listen", bind,
			"--allow-worker", nodeA+"="+peerA,
			"--allow-worker", nodeB+"="+peerB,
		)
		var info struct {
			NodeID          string   `json:"node_id"`
			ListenAddresses []string `json:"listen_addresses"`
		}
		primary.readStartup(t, &info)
		if info.NodeID != peerCoordinator {
			t.Fatalf("coordinator reported peer %q, want %q", info.NodeID, peerCoordinator)
		}
		if len(info.ListenAddresses) != 1 {
			t.Fatalf("coordinator reported %d listen addresses, want 1: %v", len(info.ListenAddresses), info.ListenAddresses)
		}
		address := info.ListenAddresses[0]
		if !strings.HasPrefix(address, "/ip4/127.0.0.1/udp/") || strings.Contains(address, "/udp/0/") {
			t.Fatalf("coordinator did not listen on a loopback ephemeral port: %s", address)
		}
		if listen != "/ip4/127.0.0.1/udp/0/quic-v1" && address != listen {
			t.Fatalf("restarted coordinator listened at %q, want original address %q", address, listen)
		}
		return primary, address
	}

	primary, authorityAddress := startPrimary("/ip4/127.0.0.1/udp/0/quic-v1")
	t.Logf("coordinator listening at %s", authorityAddress)

	startSidecar := func(nodeID, identity, wantPeer string) (*childProcess, string) {
		t.Helper()
		sidecar := startCommand(t, sidecarBinary,
			"--identity", identity,
			"--node-id", nodeID,
			"--authority", authorityAddress,
			"--checkpoint-store", filepath.Join(directory, nodeID+"-checkpoints"),
			"--allow-worker", nodeA+"="+peerA,
			"--allow-worker", nodeB+"="+peerB,
			"--grpc", "127.0.0.1:0",
			"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		)
		var info struct {
			NodeID          string   `json:"node_id"`
			GRPCAddress     string   `json:"grpc_address"`
			ListenAddresses []string `json:"listen_addresses"`
		}
		sidecar.readStartup(t, &info)
		if info.NodeID != wantPeer {
			t.Fatalf("%s reported peer %q, want %q", nodeID, info.NodeID, wantPeer)
		}
		host, port, err := net.SplitHostPort(info.GRPCAddress)
		if err != nil || host != "127.0.0.1" || port == "0" {
			t.Fatalf("%s did not report a loopback ephemeral gRPC address: %q (%v)", nodeID, info.GRPCAddress, err)
		}
		if len(info.ListenAddresses) != 1 {
			t.Fatalf("%s reported invalid checkpoint listen addresses: %v", nodeID, info.ListenAddresses)
		}
		t.Logf("%s gRPC listening at %s", nodeID, info.GRPCAddress)
		return sidecar, info.GRPCAddress
	}
	sidecarA, addressA := startSidecar(nodeA, identityA, peerA)
	sidecarB, addressB := startSidecar(nodeB, identityB, peerB)
	regionsA := dialRegionService(t, addressA)
	regionsB := dialRegionService(t, addressB)

	var dropFirstReceipt atomic.Bool
	worldStoreA := dialWorldStoreService(t, addressA, grpc.WithUnaryInterceptor(
		func(ctx context.Context, method string, request, reply any, connection *grpc.ClientConn, invoker grpc.UnaryInvoker, options ...grpc.CallOption) error {
			err := invoker(ctx, method, request, reply, connection, options...)
			if method == worldstorev1.WorldStoreService_CommitChunk_FullMethodName && err == nil && dropFirstReceipt.CompareAndSwap(false, true) {
				return status.Error(codes.Unavailable, "test dropped the durable commit receipt")
			}
			return err
		},
	))
	worldStoreB := dialWorldStoreService(t, addressB)

	leaseDuration := 30 * time.Second
	id := &regionv1.Region{World: "minecraft:overworld", X: 12, Z: -34}
	first, err := regionsA.Acquire(ctx, &regionv1.AcquireRequest{
		NodeId: nodeA, Region: id, LeaseDurationMs: leaseDuration.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("source acquire: %v", err)
	}
	if first.GetEpoch() != 1 || first.GetOwner() != nodeA || first.GetState() != "leader" || first.GetLeaseExpiresAt() == nil {
		t.Fatalf("unexpected source lease: %v", first)
	}

	chunk := &worldstorev1.Chunk{Region: id, X: 100, Z: -270}
	payloadOne := []byte("complete chunk version one")
	payloadTwo := bytes.Repeat([]byte{0x5a}, worldStoreTestMaxPayloadBytes)
	newWrite := func(nodeID string, epoch, previousSequence uint64, operation byte, payload []byte) *worldstorev1.CommitChunkRequest {
		return &worldstorev1.CommitChunkRequest{
			NodeId: nodeID, Chunk: chunk, Epoch: epoch,
			OperationId: bytes.Repeat([]byte{operation}, 16), PreviousSequence: previousSequence, Payload: payload,
		}
	}
	firstWrite := newWrite(nodeA, first.GetEpoch(), 0, 1, payloadOne)

	// The interceptor invokes the real RPC before dropping its successful reply.
	// Thus the primary has acknowledged durable storage before it is killed.
	receipt, err := worldStoreA.CommitChunk(ctx, firstWrite)
	if status.Code(err) != codes.Unavailable || receipt != nil || !dropFirstReceipt.Load() {
		t.Fatalf("first commit receipt was not dropped after a successful RPC: receipt=%v, err=%v", receipt, err)
	}

	killedPID := primary.command.Process.Pid
	if err := primary.command.Process.Kill(); err != nil {
		t.Fatalf("kill primary pid %d: %v", killedPID, err)
	}
	select {
	case <-primary.finished:
		if primary.exitErr == nil {
			t.Fatal("primary exited cleanly after SIGKILL")
		}
		t.Logf("killed primary pid %d after seq1 was acknowledged", killedPID)
	case <-time.After(10 * time.Second):
		t.Fatalf("primary pid %d did not exit after SIGKILL", killedPID)
	}

	primary, _ = startPrimary(authorityAddress)
	if !sidecarA.running() || !sidecarB.running() {
		t.Fatal("a sidecar exited during primary restart")
	}

	// A successful retry is also the explicit readiness check: the same
	// operation must recover its original durable receipt, not append seq2.
	retryDeadline := time.Now().Add(20 * time.Second)
	for {
		attemptCtx, cancelAttempt := context.WithTimeout(ctx, 2*time.Second)
		receipt, err = worldStoreA.CommitChunk(attemptCtx, firstWrite)
		cancelAttempt()
		if err == nil {
			break
		}
		code := status.Code(err)
		if code != codes.Unavailable && code != codes.DeadlineExceeded && code != codes.Canceled {
			t.Fatalf("same operation failed after primary restart: %v", err)
		}
		if !primary.running() {
			t.Fatalf("restarted primary exited while reconnecting: %v\nstderr:\n%s", primary.exitErr, primary.stderr.String())
		}
		if time.Now().After(retryDeadline) {
			t.Fatalf("sidecars did not reconnect to the restarted primary: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("wait for primary reconnect: %v", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
	requireWorldStoreReceipt(t, receipt, firstWrite, 1)

	secondWrite := newWrite(nodeA, first.GetEpoch(), 1, 2, payloadTwo)
	receipt, err = worldStoreA.CommitChunk(ctx, secondWrite)
	if err != nil {
		t.Fatalf("commit seq2: %v", err)
	}
	requireWorldStoreReceipt(t, receipt, secondWrite, 2)

	changedPayload := proto.Clone(firstWrite).(*worldstorev1.CommitChunkRequest)
	changedPayload.Payload = []byte("same operation ID with different bytes")
	if _, err := worldStoreA.CommitChunk(ctx, changedPayload); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("changed payload reused an operation ID: %v", err)
	}
	wrongPrevious := newWrite(nodeA, first.GetEpoch(), 1, 3, []byte("stale predecessor"))
	if _, err := worldStoreA.CommitChunk(ctx, wrongPrevious); status.Code(err) != codes.Aborted {
		t.Fatalf("commit with stale previous sequence: %v", err)
	}
	forgedNode := newWrite(nodeB, first.GetEpoch(), 2, 4, []byte("forged node ID"))
	if _, err := worldStoreA.CommitChunk(ctx, forgedNode); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("source sidecar accepted a forged node ID: %v", err)
	}
	withoutLease := newWrite(nodeB, first.GetEpoch(), 2, 5, []byte("target has no lease"))
	if _, err := worldStoreB.CommitChunk(ctx, withoutLease); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("target committed without holding the lease: %v", err)
	}

	// Do not release or shorten A's original grant. B may acquire only after
	// the expiry persisted by the original primary has actually passed.
	wait := time.Until(first.GetLeaseExpiresAt().AsTime().Add(500 * time.Millisecond))
	if wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatalf("wait for source lease expiry: %v", ctx.Err())
		}
	}
	second, err := regionsB.Acquire(ctx, &regionv1.AcquireRequest{
		NodeId: nodeB, Region: id, LeaseDurationMs: leaseDuration.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("target acquire after source expiry: %v", err)
	}
	if second.GetEpoch() != first.GetEpoch()+1 || second.GetOwner() != nodeB || second.GetState() != "leader" {
		t.Fatalf("unexpected target lease after source expiry: %v", second)
	}

	staleSource := newWrite(nodeA, first.GetEpoch(), 2, 6, []byte("stale source epoch"))
	if _, err := worldStoreA.CommitChunk(ctx, staleSource); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old source epoch was accepted after target acquisition: %v", err)
	}

	readRequest := &worldstorev1.ReadChunkRequest{NodeId: nodeB, Chunk: chunk, Epoch: second.GetEpoch()}
	stored, err := worldStoreB.ReadChunk(ctx, readRequest)
	if err != nil {
		t.Fatalf("target read recovered journal: %v", err)
	}
	if !bytes.Equal(stored.GetPayload(), payloadTwo) {
		t.Fatalf("target read payload differs from seq2: got %d bytes, want %d", len(stored.GetPayload()), len(payloadTwo))
	}
	requireWorldStoreReceipt(t, stored.GetReceipt(), secondWrite, 2)
	repeated, err := worldStoreB.ReadChunk(ctx, readRequest)
	if err != nil {
		t.Fatalf("target repeated read: %v", err)
	}
	if !proto.Equal(stored, repeated) || repeated.GetReceipt().GetSequence() != 2 {
		t.Fatalf("repeated read appended or changed the journal: first seq=%d, second seq=%d", stored.GetReceipt().GetSequence(), repeated.GetReceipt().GetSequence())
	}

	// A complete snapshot shares the Region sequence with chunk writes, but has
	// its own predecessor chain and a payload limit above the single-chunk cap.
	snapshotPayload := bytes.Repeat([]byte{0x6b}, worldStoreTestMaxPayloadBytes+1)
	snapshotWrite := &worldstorev1.CommitRegionSnapshotRequest{
		NodeId: nodeB, Region: id, Epoch: second.GetEpoch(), OperationId: bytes.Repeat([]byte{9}, 16),
		PreviousSequence: 0, ChunkCount: 64, PayloadFormat: "moonrise-region-checkpoint-v1", Payload: snapshotPayload,
	}
	snapshotReceipt, err := worldStoreB.CommitRegionSnapshot(ctx, snapshotWrite)
	if err != nil {
		t.Fatalf("commit full-Region snapshot: %v", err)
	}
	requireRegionSnapshotReceipt(t, snapshotReceipt, snapshotWrite, 3)
	snapshotReceipt, err = worldStoreB.CommitRegionSnapshot(ctx, snapshotWrite)
	if err != nil {
		t.Fatalf("exact full-Region snapshot retry: %v", err)
	}
	requireRegionSnapshotReceipt(t, snapshotReceipt, snapshotWrite, 3)

	changedSnapshot := proto.Clone(snapshotWrite).(*worldstorev1.CommitRegionSnapshotRequest)
	changedSnapshot.Payload = bytes.Repeat([]byte{0x6c}, len(snapshotPayload))
	if _, err := worldStoreB.CommitRegionSnapshot(ctx, changedSnapshot); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("changed snapshot reused an operation ID: %v", err)
	}
	wrongSnapshotPrevious := proto.Clone(snapshotWrite).(*worldstorev1.CommitRegionSnapshotRequest)
	wrongSnapshotPrevious.OperationId = bytes.Repeat([]byte{10}, 16)
	wrongSnapshotPrevious.PreviousSequence = 1
	if _, err := worldStoreB.CommitRegionSnapshot(ctx, wrongSnapshotPrevious); status.Code(err) != codes.Aborted {
		t.Fatalf("snapshot with stale predecessor was accepted: %v", err)
	}
	staleSnapshot := proto.Clone(snapshotWrite).(*worldstorev1.CommitRegionSnapshotRequest)
	staleSnapshot.NodeId = nodeA
	staleSnapshot.Epoch = first.GetEpoch()
	staleSnapshot.OperationId = bytes.Repeat([]byte{11}, 16)
	staleSnapshot.PreviousSequence = 3
	if _, err := worldStoreA.CommitRegionSnapshot(ctx, staleSnapshot); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old source epoch committed a snapshot: %v", err)
	}

	snapshotRead := &worldstorev1.ReadLatestRegionSnapshotRequest{NodeId: nodeB, Region: id, Epoch: second.GetEpoch()}
	storedSnapshot, err := worldStoreB.ReadLatestRegionSnapshot(ctx, snapshotRead)
	if err != nil {
		t.Fatalf("read full-Region snapshot: %v", err)
	}
	if !bytes.Equal(storedSnapshot.GetPayload(), snapshotPayload) {
		t.Fatalf("snapshot read returned %d bytes, want %d", len(storedSnapshot.GetPayload()), len(snapshotPayload))
	}
	requireRegionSnapshotReceipt(t, storedSnapshot.GetReceipt(), snapshotWrite, 3)
	repeatedSnapshot, err := worldStoreB.ReadLatestRegionSnapshot(ctx, snapshotRead)
	if err != nil || !proto.Equal(storedSnapshot, repeatedSnapshot) {
		t.Fatalf("repeated snapshot read changed the result: repeated=%v, err=%v", repeatedSnapshot, err)
	}

	// CommitBatch commits multiple chunk payload kinds in one Region transaction.
	batchFirst := &worldstorev1.CommitBatchEntry{
		Chunk:            &worldstorev1.Chunk{Region: id, X: 101, Z: -270, Type: worldstorev1.ChunkType_ENTITY_DATA},
		OperationId:      bytes.Repeat([]byte{12}, 16),
		PreviousSequence: 0,
		Payload:          []byte("batch entity payload"),
	}
	batchSecond := &worldstorev1.CommitBatchEntry{
		Chunk:            &worldstorev1.Chunk{Region: id, X: 102, Z: -270, Type: worldstorev1.ChunkType_POI_DATA},
		OperationId:      bytes.Repeat([]byte{13}, 16),
		PreviousSequence: 0,
		Payload:          []byte("batch poi payload"),
	}
	batchWrite := &worldstorev1.CommitBatchRequest{NodeId: nodeB, Region: id, Epoch: second.GetEpoch(),
		Entries: []*worldstorev1.CommitBatchEntry{batchFirst, batchSecond}}
	batchReceipts, err := worldStoreB.CommitBatch(ctx, batchWrite)
	if err != nil || len(batchReceipts.GetReceipts()) != 2 {
		t.Fatalf("commit batch: %+v, %v", batchReceipts, err)
	}
	requireBatchReceipt(t, batchReceipts.GetReceipts()[0], batchFirst, second.GetEpoch(), 4)
	requireBatchReceipt(t, batchReceipts.GetReceipts()[1], batchSecond, second.GetEpoch(), 5)
	retriedBatch, err := worldStoreB.CommitBatch(ctx, batchWrite)
	if err != nil || !proto.Equal(retriedBatch, batchReceipts) {
		t.Fatalf("exact batch retry: %+v, %v", retriedBatch, err)
	}
	forgedBatch := proto.Clone(batchWrite).(*worldstorev1.CommitBatchRequest)
	forgedBatch.NodeId = nodeA
	if _, err := worldStoreB.CommitBatch(ctx, forgedBatch); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("target sidecar accepted a forged batch node ID: %v", err)
	}
	staleBatch := proto.Clone(batchWrite).(*worldstorev1.CommitBatchRequest)
	staleBatch.NodeId = nodeA
	staleBatch.Epoch = first.GetEpoch()
	staleBatch.Entries[0].OperationId = bytes.Repeat([]byte{14}, 16)
	staleBatch.Entries[1].OperationId = bytes.Repeat([]byte{15}, 16)
	if _, err := worldStoreA.CommitBatch(ctx, staleBatch); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale batch epoch was accepted: %v", err)
	}

	primary.stop(t)
	if primary.exitErr != nil {
		t.Fatalf("coordinator did not stop cleanly: %v", primary.exitErr)
	}
	if !sidecarA.running() || !sidecarB.running() {
		t.Fatal("a sidecar exited with the coordinator")
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("test context ended before no-fallback checks: %v", err)
	}

	noFallbackWrite := newWrite(nodeB, second.GetEpoch(), 2, 7, []byte("must not use a local fallback"))
	writeCtx, cancelWrite := context.WithTimeout(ctx, 5*time.Second)
	receipt, err = worldStoreB.CommitChunk(writeCtx, noFallbackWrite)
	cancelWrite()
	if err == nil {
		t.Fatalf("sidecar committed without the primary by using a fallback: %v", receipt)
	}
	t.Logf("sidecar correctly refused a commit without the primary: %v", err)

	readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
	stored, err = worldStoreB.ReadChunk(readCtx, readRequest)
	cancelRead()
	if err == nil {
		t.Fatalf("sidecar read %d bytes without the primary by using a fallback", len(stored.GetPayload()))
	}
	t.Logf("sidecar correctly refused a read without the primary: %v", err)

	snapshotCtx, cancelSnapshot := context.WithTimeout(ctx, 5*time.Second)
	storedSnapshot, err = worldStoreB.ReadLatestRegionSnapshot(snapshotCtx, snapshotRead)
	cancelSnapshot()
	if err == nil {
		t.Fatalf("sidecar read a %d-byte snapshot without the primary by using a fallback", len(storedSnapshot.GetPayload()))
	}
	t.Logf("sidecar correctly refused a snapshot read without the primary: %v", err)

	if !sidecarA.running() || !sidecarB.running() {
		t.Fatal("a sidecar exited while reporting the missing primary")
	}
	for _, process := range []*childProcess{sidecarA, sidecarB} {
		process.stop(t)
		if process.exitErr != nil {
			t.Errorf("%s did not stop cleanly: %v", process.name, process.exitErr)
		}
	}
}

func dialWorldStoreService(t *testing.T, address string, additional ...grpc.DialOption) worldstorev1.WorldStoreServiceClient {
	t.Helper()
	options := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithNoProxy(),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(worldStoreTestMaxSnapshotBytes+64<<10),
			grpc.MaxCallSendMsgSize(worldStoreTestMaxSnapshotBytes+64<<10),
		),
	}
	options = append(options, additional...)
	connection, err := grpc.NewClient(address, options...)
	if err != nil {
		t.Fatalf("dial WorldStore %s: %v", address, err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return worldstorev1.NewWorldStoreServiceClient(connection)
}

func requireWorldStoreReceipt(t *testing.T, receipt *worldstorev1.ChunkReceipt, request *worldstorev1.CommitChunkRequest, sequence uint64) {
	t.Helper()
	checksum := sha256.Sum256(request.GetPayload())
	if receipt.GetSequence() != sequence ||
		receipt.GetWrittenEpoch() != request.GetEpoch() ||
		!proto.Equal(receipt.GetChunk(), request.GetChunk()) ||
		!bytes.Equal(receipt.GetOperationId(), request.GetOperationId()) ||
		!bytes.Equal(receipt.GetChecksum(), checksum[:]) {
		t.Fatalf("unexpected WorldStore receipt: got %v, want sequence=%d, epoch=%d, operation=%x, checksum=%x",
			receipt, sequence, request.GetEpoch(), request.GetOperationId(), checksum)
	}
}

func requireBatchReceipt(t *testing.T, receipt *worldstorev1.ChunkReceipt, entry *worldstorev1.CommitBatchEntry,
	epoch, sequence uint64) {
	t.Helper()
	checksum := sha256.Sum256(entry.GetPayload())
	if receipt.GetSequence() != sequence || receipt.GetWrittenEpoch() != epoch ||
		!proto.Equal(receipt.GetChunk(), entry.GetChunk()) ||
		!bytes.Equal(receipt.GetOperationId(), entry.GetOperationId()) ||
		!bytes.Equal(receipt.GetChecksum(), checksum[:]) {
		t.Fatalf("unexpected WorldStore batch receipt: got %v, want sequence=%d, epoch=%d, operation=%x, checksum=%x",
			receipt, sequence, epoch, entry.GetOperationId(), checksum)
	}
}

func requireRegionSnapshotReceipt(t *testing.T, receipt *worldstorev1.RegionSnapshotReceipt,
	request *worldstorev1.CommitRegionSnapshotRequest, sequence uint64) {
	t.Helper()
	checksum := sha256.Sum256(request.GetPayload())
	if receipt.GetSequence() != sequence || receipt.GetWrittenEpoch() != request.GetEpoch() ||
		!proto.Equal(receipt.GetRegion(), request.GetRegion()) ||
		!bytes.Equal(receipt.GetOperationId(), request.GetOperationId()) ||
		!bytes.Equal(receipt.GetChecksum(), checksum[:]) || receipt.GetWriterNodeId() != request.GetNodeId() ||
		receipt.GetChunkCount() != 64 {
		t.Fatalf("unexpected Region snapshot receipt: got %v, want sequence=%d, epoch=%d, writer=%s",
			receipt, sequence, request.GetEpoch(), request.GetNodeId())
	}
}
