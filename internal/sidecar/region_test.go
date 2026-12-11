package sidecar

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/region"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
)

func TestRegionLeaseAndTransferOverGRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	directory := t.TempDir()
	id := &regionv1.Region{World: "world", X: 2, Z: -3}
	source := newRegionClient(t, ctx, "node-a", filepath.Join(directory, "source"))
	target := newRegionClient(t, ctx, "node-b", filepath.Join(directory, "target"))

	lease, err := source.Acquire(ctx, &regionv1.AcquireRequest{NodeId: "node-a", Region: id, LeaseDurationMs: 30000})
	if err != nil {
		t.Fatal(err)
	}
	if lease.GetEpoch() != 1 || lease.GetState() != "leader" || lease.GetOwner() != "node-a" {
		t.Fatalf("unexpected lease: %v", lease)
	}
	renewed, err := source.Renew(ctx, &regionv1.RenewRequest{NodeId: "node-a", Region: id, Epoch: lease.GetEpoch(), LeaseDurationMs: 30000})
	if err != nil || renewed.GetEpoch() != 1 || !renewed.GetLeaseExpiresAt().AsTime().After(lease.GetLeaseExpiresAt().AsTime()) {
		t.Fatalf("unexpected renewed lease: %v, %v", renewed, err)
	}
	// The target is an isolated test replica. Production workers must use a
	// shared authority; independent local stores cannot fence each other.
	for x := -1; x <= 1; x++ {
		for z := -1; z <= 1; z++ {
			neighbor := &regionv1.Region{World: "world", X: int32(x), Z: int32(z)}
			if _, err := source.Acquire(ctx, &regionv1.AcquireRequest{NodeId: "node-a", Region: neighbor, LeaseDurationMs: 30000}); err != nil {
				t.Fatal(err)
			}
		}
	}

	prepared, err := source.PrepareTransfer(ctx, &regionv1.TransferRequest{NodeId: "node-a", Region: id, Epoch: 1, TargetNodeId: "node-b", LeaseDurationMs: 30000})
	if err != nil {
		t.Fatal(err)
	}
	if prepared.GetTransfer().GetEpoch() != 2 || prepared.GetTransfer().GetSnapshot().GetState() != "standby" {
		t.Fatalf("unexpected transfer: %v", prepared)
	}
	joined, err := target.JoinTransfer(ctx, &regionv1.TransferResponse{NodeId: "node-b", Transfer: prepared.GetTransfer()})
	if err != nil {
		t.Fatal(err)
	}
	activated, err := target.ActivateTransfer(ctx, joined)
	if err != nil {
		t.Fatal(err)
	}
	if !activated.GetTransfer().GetActivated() {
		t.Fatal("target transfer was not activated")
	}
	if _, err := source.Renew(ctx, &regionv1.RenewRequest{NodeId: "node-a", Region: id, Epoch: 1, LeaseDurationMs: 30000}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old source must be fenced: %v", err)
	}
	if _, err := source.AbortTransfer(ctx, activated); err == nil {
		t.Fatal("activated transfer must not abort")
	}
	if _, err := source.CompleteTransfer(ctx, activated); err != nil {
		t.Fatal(err)
	}
	released, err := target.Release(ctx, &regionv1.ReleaseRequest{NodeId: "node-b", Region: id, Epoch: 2})
	if err != nil || released.GetState() != "standby" {
		t.Fatalf("unexpected release: %v, %v", released, err)
	}
}

func TestRegionErrorDistinguishesLeaseExpiryFromStaleWrites(t *testing.T) {
	if code := status.Code(regionError(region.ErrLeaseExpired)); code != codes.DeadlineExceeded {
		t.Fatalf("lease expiry mapped to %s", code)
	}
	for _, err := range []error{region.ErrStaleEpoch, region.ErrNotOwner} {
		if code := status.Code(regionError(err)); code != codes.FailedPrecondition {
			t.Fatalf("stale write error %v mapped to %s", err, code)
		}
	}
}

func TestRegionValidationAndCorruptTransfer(t *testing.T) {
	ctx := context.Background()
	client := newRegionClient(t, ctx, "node-a", t.TempDir())
	id := &regionv1.Region{World: "world"}
	if _, err := client.Acquire(ctx, &regionv1.AcquireRequest{NodeId: "node-a", Region: id, LeaseDurationMs: 999}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected bounded lease validation: %v", err)
	}
	if _, err := client.Acquire(ctx, &regionv1.AcquireRequest{NodeId: "node-a", Region: &regionv1.Region{World: "../world"}, LeaseDurationMs: 1000}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected world path validation: %v", err)
	}
	lease, err := client.Acquire(ctx, &regionv1.AcquireRequest{NodeId: "node-a", Region: id, LeaseDurationMs: 1000})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := client.PrepareTransfer(ctx, &regionv1.TransferRequest{NodeId: "node-a", Region: id, Epoch: lease.GetEpoch(), TargetNodeId: "node-b", LeaseDurationMs: 10000})
	if err != nil {
		t.Fatal(err)
	}
	prepared.Transfer.Snapshot.Chunks = map[string][]byte{"chunk-a": []byte("modified")}
	if _, err := client.JoinTransfer(ctx, &regionv1.TransferResponse{NodeId: "node-b", Transfer: prepared.GetTransfer()}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected checksum rejection: %v", err)
	}
}

func newRegionClient(t *testing.T, ctx context.Context, nodeID, directory string) regionv1.RegionServiceClient {
	t.Helper()
	store, err := region.NewFileStore(directory)
	if err != nil {
		t.Fatal(err)
	}
	worker, err := region.NewWorker(nodeID, store)
	if err != nil {
		t.Fatal(err)
	}
	service, err := NewRegionService(func(string) (*region.Worker, error) { return worker, nil })
	if err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	regionv1.RegisterRegionServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	connection, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := regionv1.NewRegionServiceClient(connection)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		for x := -1; x <= 1; x++ {
			for z := -1; z <= 1; z++ {
				_, _ = client.Release(ctx, &regionv1.ReleaseRequest{NodeId: nodeID, Region: &regionv1.Region{World: "world", X: int32(x), Z: int32(z)}, Epoch: 2})
			}
		}
	})
	return client
}
