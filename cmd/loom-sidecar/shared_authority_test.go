package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/checkpoint"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/transport"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestSharedRegionAuthorityProcesses(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping multi-process shared authority smoke test in short mode")
	}
	directory := t.TempDir()
	binaries := t.TempDir()
	coordinatorBinary := buildCommand(t, binaries, "./cmd/loom-coordinator", "loom-coordinator")
	sidecarBinary := buildCommand(t, binaries, "./cmd/loom-sidecar", "loom-sidecar")

	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	nodeA, nodeB := "smoke-source-"+suffix, "smoke-target-"+suffix
	peerA := newPeerIdentity(t, filepath.Join(directory, "source.key"))
	peerB := newPeerIdentity(t, filepath.Join(directory, "target.key"))
	peerCoordinator := newPeerIdentity(t, filepath.Join(directory, "coordinator.key"))

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)

	coordinator := startCommand(t, coordinatorBinary,
		"serve-region-authority",
		"--store", filepath.Join(directory, "authority-store"),
		"--identity", filepath.Join(directory, "coordinator.key"),
		"--listen", "/ip4/127.0.0.1/udp/0/quic-v1",
		"--allow-worker", nodeA+"="+peerA,
		"--allow-worker", nodeB+"="+peerB,
	)
	var coordinatorInfo struct {
		NodeID          string   `json:"node_id"`
		ListenAddresses []string `json:"listen_addresses"`
	}
	coordinator.readStartup(t, &coordinatorInfo)
	if coordinatorInfo.NodeID != peerCoordinator {
		t.Fatalf("coordinator reported peer %q, want %q", coordinatorInfo.NodeID, peerCoordinator)
	}
	if len(coordinatorInfo.ListenAddresses) != 1 {
		t.Fatalf("coordinator reported %d listen addresses, want 1: %v", len(coordinatorInfo.ListenAddresses), coordinatorInfo.ListenAddresses)
	}
	authorityAddress := coordinatorInfo.ListenAddresses[0]
	if !strings.HasPrefix(authorityAddress, "/ip4/127.0.0.1/udp/") || strings.Contains(authorityAddress, "/udp/0/") {
		t.Fatalf("coordinator did not listen on a loopback ephemeral port: %s", authorityAddress)
	}
	t.Logf("coordinator listening at %s", authorityAddress)

	startSidecar := func(nodeID, identity, wantPeer string) (*childProcess, string, string) {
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
		return sidecar, info.GRPCAddress, info.ListenAddresses[0]
	}
	sidecarA, addressA, checkpointAddressA := startSidecar(nodeA, filepath.Join(directory, "source.key"), peerA)
	sidecarB, addressB, _ := startSidecar(nodeB, filepath.Join(directory, "target.key"), peerB)
	clientA := dialRegionService(t, addressA)
	clientB := dialRegionService(t, addressB)
	checkpointsA := dialCheckpointService(t, addressA)
	checkpointsB := dialCheckpointService(t, addressB)

	// Keep the source drain window short so the smoke test stays bounded. The
	// target grant must outlive the multi-megabyte checkpoint and receipt round trip.
	sourceLease := 3 * time.Second
	targetLease := time.Minute
	id := &regionv1.Region{World: "minecraft:overworld", X: 12, Z: -34}
	renewTarget := func(purpose string, epoch uint64) {
		t.Helper()
		renewCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		defer cancel()
		for {
			renewed, err := clientB.Renew(renewCtx, &regionv1.RenewRequest{
				NodeId: nodeB, Region: id, Epoch: epoch, LeaseDurationMs: targetLease.Milliseconds(),
			})
			if err == nil && renewed.GetOwner() == nodeB && renewed.GetEpoch() == epoch && renewed.GetState() == "leader" {
				return
			}
			if !retryableLeaseRenewal(err) || renewCtx.Err() != nil {
				t.Fatalf("%s: %v, %v", purpose, renewed, err)
			}
			select {
			case <-time.After(100 * time.Millisecond):
			case <-renewCtx.Done():
				t.Fatalf("%s: %v, %v", purpose, renewed, renewCtx.Err())
			}
		}
	}
	first, err := clientA.Acquire(ctx, &regionv1.AcquireRequest{NodeId: nodeA, Region: id, LeaseDurationMs: sourceLease.Milliseconds()})
	if err != nil {
		t.Fatalf("source acquire: %v", err)
	}
	if first.GetEpoch() != 1 || first.GetOwner() != nodeA || first.GetState() != "leader" {
		t.Fatalf("unexpected source lease: %v", first)
	}
	if lease, err := clientB.Acquire(ctx, &regionv1.AcquireRequest{NodeId: nodeB, Region: id, LeaseDurationMs: targetLease.Milliseconds()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("target acquired an active Region: %v, %v", lease, err)
	}

	prepared, err := clientA.PrepareTransfer(ctx, &regionv1.TransferRequest{
		NodeId:          nodeA,
		Region:          id,
		Epoch:           first.GetEpoch(),
		TargetNodeId:    nodeB,
		LeaseDurationMs: targetLease.Milliseconds(),
	})
	if err != nil {
		t.Fatalf("source prepare: %v", err)
	}
	handoff := prepared.GetTransfer()
	if handoff.GetFormatVersion() != region.FormatVersion || handoff.GetEpoch() != first.GetEpoch()+1 ||
		handoff.GetSource() != nodeA || handoff.GetTarget() != nodeB || handoff.GetActivated() {
		t.Fatalf("unexpected prepared handoff: %v", handoff)
	}
	if handoff.GetSnapshot() != nil || handoff.GetAuthority() == nil {
		t.Fatalf("shared authority handoff must be metadata-only: %v", handoff)
	}
	drainUntil := handoff.GetAuthority().GetDrainUntil()
	if drainUntil == nil {
		t.Fatal("prepared handoff has no drain deadline")
	}
	checkpointPayload := bytes.Repeat([]byte{0x4c}, 5<<20)
	checkpointMetadata, err := checkpointsA.PutCheckpoint(ctx, &regionv1.PutCheckpointRequest{
		NodeId: nodeA, Region: id, Epoch: first.GetEpoch(), TargetNodeId: nodeB, Payload: checkpointPayload,
	})
	if err != nil {
		t.Fatalf("source checkpoint write: %v", err)
	}

	joined, err := clientB.JoinTransfer(ctx, &regionv1.TransferResponse{NodeId: nodeB, Transfer: handoff})
	if err != nil {
		t.Fatalf("target join: %v", err)
	}
	joinedTransfer := joined.GetTransfer()
	if joinedTransfer.GetActivated() || joinedTransfer.GetEpoch() != handoff.GetEpoch() ||
		joinedTransfer.GetSource() != nodeA || joinedTransfer.GetTarget() != nodeB ||
		joinedTransfer.GetSnapshot() != nil || joinedTransfer.GetAuthority() == nil {
		t.Fatalf("unexpected joined handoff: %v", joinedTransfer)
	}
	checkpoint, err := checkpointsB.GetCheckpoint(ctx, &regionv1.GetCheckpointRequest{
		NodeId: nodeB, CheckpointId: checkpointMetadata.GetId(), SourceNodeId: nodeA, SourceAddress: checkpointAddressA,
		Region: id, Epoch: first.GetEpoch(),
	})
	if err != nil || !bytes.Equal(checkpoint.GetPayload(), checkpointPayload) {
		t.Fatalf("target checkpoint fetch failed: %v, %v", checkpoint, err)
	}

	// The state tests cover the exact activation boundary; leave a generous
	// real-time margin instead of asserting early-activation behavior here.
	wait := time.Until(drainUntil.AsTime().Add(500 * time.Millisecond))
	if wait > 15*time.Second {
		t.Fatalf("unexpected transfer drain window: %s", wait)
	}
	if wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatalf("wait for transfer drain: %v", ctx.Err())
		}
	}

	activated, err := clientB.ActivateTransfer(ctx, &regionv1.TransferResponse{NodeId: nodeB, Transfer: joinedTransfer})
	if err != nil {
		t.Fatalf("target activate: %v", err)
	}
	activatedTransfer := activated.GetTransfer()
	if !activatedTransfer.GetActivated() || activatedTransfer.GetEpoch() != handoff.GetEpoch() ||
		activatedTransfer.GetSource() != nodeA || activatedTransfer.GetTarget() != nodeB ||
		activatedTransfer.GetSnapshot() != nil || activatedTransfer.GetAuthority() == nil {
		t.Fatalf("unexpected activated handoff: %v", activatedTransfer)
	}
	if _, err := clientA.Renew(ctx, &regionv1.RenewRequest{NodeId: nodeA, Region: id, Epoch: first.GetEpoch(), LeaseDurationMs: sourceLease.Milliseconds()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old source retained lease rights: %v", err)
	}
	renewTarget("target could not renew after activation", activatedTransfer.GetEpoch())

	// The target activation envelope names node B; the source must not reuse it.
	if _, err := clientA.CompleteTransfer(ctx, activated); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("source reused the target activation envelope: %v", err)
	}
	completion := &regionv1.TransferResponse{NodeId: nodeA, Transfer: activatedTransfer, CheckpointId: checkpointMetadata.GetId()}
	if _, err := clientA.CompleteTransfer(ctx, completion); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("source completed before the target restore receipt: %v", err)
	}
	if _, err := clientA.CompleteTransfer(ctx, &regionv1.TransferResponse{NodeId: nodeA, Transfer: activatedTransfer}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("legacy completion without checkpoint ID was accepted: %v", err)
	}
	receipt, err := checkpointsB.ConfirmRestored(ctx, &regionv1.CheckpointReceiptRequest{
		NodeId: nodeB, CheckpointId: checkpointMetadata.GetId(), SourceNodeId: nodeA, SourceAddress: checkpointAddressA,
		TargetNodeId: nodeB, Region: id, Epoch: first.GetEpoch(), Checksum: checkpointMetadata.GetChecksum(),
	})
	if err != nil || !receipt.GetRestored() {
		t.Fatalf("target restore receipt failed: %v, %v", receipt, err)
	}
	completed, err := clientA.CompleteTransfer(ctx, completion)
	if err != nil {
		t.Fatalf("source complete: %v", err)
	}
	if completed.GetOwner() != nodeB || completed.GetEpoch() != activatedTransfer.GetEpoch() || completed.GetState() != "leader" {
		t.Fatalf("unexpected completed lease: %v", completed)
	}
	// Renew immediately before the contention point so the source is rejected
	// because the target owns a live lease, not because the grant expired.
	renewTarget("target lease was not live before the final acquisition", completed.GetEpoch())
	if lease, err := clientA.Acquire(ctx, &regionv1.AcquireRequest{NodeId: nodeA, Region: id, LeaseDurationMs: targetLease.Milliseconds()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("source acquired the transferred Region: %v, %v", lease, err)
	}

	if !sidecarA.running() || !sidecarB.running() {
		t.Fatal("a sidecar exited before the coordinator was stopped")
	}
	coordinator.stop(t)
	if err := coordinator.exitErr; err != nil {
		t.Fatalf("coordinator did not stop cleanly: %v", err)
	}
	if !sidecarA.running() || !sidecarB.running() {
		t.Fatal("a sidecar exited with the coordinator")
	}
	fresh := &regionv1.Region{World: "minecraft:overworld", X: id.GetX() + 1, Z: id.GetZ() - 1}
	for _, candidate := range []struct {
		name    string
		nodeID  string
		process *childProcess
		client  regionv1.RegionServiceClient
	}{
		{"source", nodeA, sidecarA, clientA},
		{"target", nodeB, sidecarB, clientB},
	} {
		attemptCtx, cancelAttempt := context.WithTimeout(ctx, 10*time.Second)
		lease, err := candidate.client.Acquire(attemptCtx, &regionv1.AcquireRequest{
			NodeId:          candidate.nodeID,
			Region:          fresh,
			LeaseDurationMs: targetLease.Milliseconds(),
		})
		cancelAttempt()
		if err == nil {
			t.Fatalf("%s sidecar granted a new Region without the coordinator: %v", candidate.name, lease)
		}
		if !candidate.process.running() {
			t.Fatalf("%s sidecar exited instead of reporting the missing authority", candidate.name)
		}
		t.Logf("%s sidecar correctly refused a new Region without the coordinator: %v", candidate.name, err)
	}
	for _, process := range []*childProcess{sidecarA, sidecarB} {
		process.stop(t)
		if process.exitErr != nil {
			t.Errorf("%s did not stop cleanly: %v", process.name, process.exitErr)
		}
	}
}

// retryableLeaseRenewal distinguishes transient authority transport failures
// from a lease that has already expired and must not be revived by a retry.
func retryableLeaseRenewal(err error) bool {
	converted := status.Convert(err)
	if strings.Contains(converted.Message(), region.ErrLeaseExpired.Error()) {
		return false
	}
	return converted.Code() == codes.DeadlineExceeded || converted.Code() == codes.Unavailable
}

type childProcess struct {
	name     string
	command  *exec.Cmd
	stdout   io.ReadCloser
	stderr   bytes.Buffer
	finished chan struct{}
	exitErr  error
	stopOnce sync.Once
}

func startCommand(t *testing.T, executable string, arguments ...string) *childProcess {
	t.Helper()
	command := exec.Command(executable, arguments...)
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatalf("start %s: %v", filepath.Base(executable), err)
	}
	process := &childProcess{name: filepath.Base(executable), command: command, stdout: stdout, finished: make(chan struct{})}
	command.Stderr = &process.stderr
	if err := command.Start(); err != nil {
		_ = stdout.Close()
		t.Fatalf("start %s: %v", process.name, err)
	}
	go func() {
		process.exitErr = command.Wait()
		close(process.finished)
	}()
	t.Cleanup(func() { process.stop(t) })
	return process
}

func (process *childProcess) readStartup(t *testing.T, value any) {
	t.Helper()
	decoded := make(chan error, 1)
	go func() {
		decoded <- json.NewDecoder(process.stdout).Decode(value)
	}()
	select {
	case err := <-decoded:
		if err != nil {
			process.stop(t)
			t.Fatalf("%s did not report startup: %v\nstderr:\n%s", process.name, err, process.stderr.String())
		}
	case <-process.finished:
		t.Fatalf("%s exited before reporting startup: %v\nstderr:\n%s", process.name, process.exitErr, process.stderr.String())
	case <-time.After(30 * time.Second):
		process.stop(t)
		t.Fatalf("%s did not report startup within 30s\nstderr:\n%s", process.name, process.stderr.String())
	}
}

func (process *childProcess) running() bool {
	select {
	case <-process.finished:
		return false
	default:
		return true
	}
}

func (process *childProcess) stop(t *testing.T) {
	t.Helper()
	process.stopOnce.Do(func() {
		select {
		case <-process.finished:
			return
		default:
		}
		_ = process.command.Process.Signal(syscall.SIGTERM)
		select {
		case <-process.finished:
			if process.exitErr != nil {
				t.Errorf("%s did not stop cleanly: %v\nstderr:\n%s", process.name, process.exitErr, process.stderr.String())
			}
		case <-time.After(10 * time.Second):
			_ = process.command.Process.Kill()
			<-process.finished
			t.Errorf("%s did not stop within 10s\nstderr:\n%s", process.name, process.stderr.String())
		}
	})
}

func buildCommand(t *testing.T, outputDirectory, packagePath, name string) string {
	t.Helper()
	output := filepath.Join(outputDirectory, name)
	command := exec.Command("go", "build", "-o", output, packagePath)
	command.Dir = moduleRoot(t)
	if combined, err := command.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v\n%s", packagePath, err, combined)
	}
	return output
}

func moduleRoot(t *testing.T) string {
	t.Helper()
	directory, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(directory, "go.mod")); err == nil {
			return directory
		}
		parent := filepath.Dir(directory)
		if parent == directory {
			t.Fatal("could not find go.mod above the test working directory")
		}
		directory = parent
	}
}

func newPeerIdentity(t *testing.T, path string) string {
	t.Helper()
	key, err := transport.LoadOrCreateIdentity(path)
	if err != nil {
		t.Fatal(err)
	}
	peerID, err := transport.NodeIDFromIdentity(key)
	if err != nil {
		t.Fatal(err)
	}
	return peerID
}

func dialCheckpointService(t *testing.T, address string) regionv1.CheckpointServiceClient {
	t.Helper()
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(checkpoint.MaxPayloadBytes+64<<10)))
	if err != nil {
		t.Fatalf("dial %s: %v", address, err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return regionv1.NewCheckpointServiceClient(connection)
}

func dialRegionService(t *testing.T, address string) regionv1.RegionServiceClient {
	t.Helper()
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithNoProxy())
	if err != nil {
		t.Fatalf("dial %s: %v", address, err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return regionv1.NewRegionServiceClient(connection)
}
