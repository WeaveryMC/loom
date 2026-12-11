package authority_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTwoWorkersOverLibp2p(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p integration in short mode")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	coordinator := newAuthorityNode(t, ctx, filepath.Join(directory, "coordinator.key"))
	nodeA := newAuthorityNode(t, ctx, filepath.Join(directory, "a.key"))
	nodeB := newAuthorityNode(t, ctx, filepath.Join(directory, "b.key"))
	unknown := newAuthorityNode(t, ctx, filepath.Join(directory, "unknown.key"))
	members, err := authority.NewMembership(map[string]string{"node-a": nodeA.NodeID(), "node-b": nodeB.NodeID()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := authority.NewMembership(map[string]string{"node-a": nodeA.NodeID(), "node-b": nodeA.NodeID()}); err == nil {
		t.Fatal("allowlist must reject two worker IDs for the same peer")
	}
	store, err := authority.NewStore(filepath.Join(directory, "authority"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	authorityService, err := authority.NewService(store)
	if err != nil {
		t.Fatal(err)
	}
	service, err := sidecar.NewAuthorityService(authorityService, members)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := authority.NewListener(coordinator, members)
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	regionv1.RegisterRegionServiceServer(grpcServer, service)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	address := coordinator.ListenAddresses()[0]
	clientA := newAuthorityClient(t, nodeA, address)
	clientB := newAuthorityClient(t, nodeB, address)
	clientUnknown := newAuthorityClient(t, unknown, address)
	id := &regionv1.Region{World: "minecraft:overworld", X: 2, Z: -3}
	acquireA := &regionv1.AcquireRequest{NodeId: "node-a", Region: id, LeaseDurationMs: 3000}
	acquireB := &regionv1.AcquireRequest{NodeId: "node-b", Region: id, LeaseDurationMs: 10000}
	_, err = clientA.Acquire(ctx, acquireB)
	checkAuthorityCode(t, "claim another allowed peer's node ID", err, codes.PermissionDenied)
	_, err = clientUnknown.Acquire(ctx, acquireA)
	checkAuthorityCode(t, "unknown peer claiming an allowlisted ID", err, codes.Unavailable)

	first, err := clientA.Acquire(ctx, acquireA)
	if err != nil || first.GetEpoch() != 1 || first.GetOwner() != "node-a" || first.GetState() != "leader" {
		t.Fatalf("unexpected first lease: %v, %v", first, err)
	}
	if _, err := clientA.AuthorizeWrite(ctx, &regionv1.AuthorizeWriteRequest{NodeId: "node-a", Region: id, Epoch: first.GetEpoch()}); err != nil {
		t.Fatalf("current writer was not authorized: %v", err)
	}
	if _, err := clientB.AuthorizeWrite(ctx, &regionv1.AuthorizeWriteRequest{NodeId: "node-b", Region: id, Epoch: first.GetEpoch()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("other worker was authorized: %v", err)
	}
	_, err = clientB.Acquire(ctx, acquireB)
	checkAuthorityCode(t, "acquire while another worker holds the lease", err, codes.FailedPrecondition)

	prepare := &regionv1.TransferRequest{NodeId: "node-a", Region: id, Epoch: first.GetEpoch(), TargetNodeId: "node-unknown", LeaseDurationMs: 10000}
	_, err = clientA.PrepareTransfer(ctx, prepare)
	checkAuthorityCode(t, "prepare for unallowlisted target", err, codes.InvalidArgument)
	prepare.TargetNodeId = "node-b"
	prepared, err := clientA.PrepareTransfer(ctx, prepare)
	if err != nil {
		t.Fatal(err)
	}
	plan := prepared.GetTransfer()
	metadata := plan.GetAuthority()
	if plan.GetSnapshot() != nil || !proto.Equal(metadata.GetRegion(), id) ||
		!proto.Equal(metadata.GetDrainUntil(), first.GetLeaseExpiresAt()) || plan.GetEpoch() != 2 || plan.GetActivated() {
		t.Fatalf("unexpected metadata-only handoff: %v", plan)
	}
	renewA := &regionv1.RenewRequest{NodeId: "node-a", Region: id, Epoch: first.GetEpoch(), LeaseDurationMs: 10000}
	_, err = clientA.Renew(ctx, renewA)
	checkAuthorityCode(t, "source renew after prepare", err, codes.FailedPrecondition)

	join := &regionv1.TransferResponse{NodeId: "node-b", Transfer: plan}
	withSnapshot := proto.CloneOf(join)
	withSnapshot.Transfer.Snapshot = &regionv1.RegionSnapshot{Region: id}
	_, err = clientB.JoinTransfer(ctx, withSnapshot)
	checkAuthorityCode(t, "join carrying replica data", err, codes.InvalidArgument)
	joined, err := clientB.JoinTransfer(ctx, join)
	if err != nil {
		t.Fatal(err)
	}
	forged := proto.CloneOf(joined)
	forged.Transfer.Activated = true
	forged.Transfer.Authority.DrainUntil = timestamppb.New(time.Unix(0, 0))
	_, err = clientB.ActivateTransfer(ctx, forged)
	checkAuthorityCode(t, "activate before the persisted drain deadline", err, codes.FailedPrecondition)

	timer := time.NewTimer(time.Until(metadata.GetDrainUntil().AsTime()))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	activated, err := clientB.ActivateTransfer(ctx, joined)
	if err != nil || !activated.GetTransfer().GetActivated() || activated.GetTransfer().GetEpoch() != 2 {
		t.Fatalf("activation after drain: %v, %v", activated, err)
	}
	if _, err := clientB.AuthorizeWrite(ctx, &regionv1.AuthorizeWriteRequest{NodeId: "node-b", Region: id, Epoch: 2}); err != nil {
		t.Fatalf("activated writer was not authorized: %v", err)
	}
	if _, err := clientA.AuthorizeWrite(ctx, &regionv1.AuthorizeWriteRequest{NodeId: "node-a", Region: id, Epoch: 1}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("old writer was authorized after activation: %v", err)
	}
	_, err = clientA.CompleteTransfer(ctx, activated)
	checkAuthorityCode(t, "source reusing the target's response envelope", err, codes.PermissionDenied)
	completion := &regionv1.TransferResponse{NodeId: "node-a", Transfer: activated.GetTransfer()}
	_, err = clientA.AbortTransfer(ctx, completion)
	checkAuthorityCode(t, "abort after activation", err, codes.FailedPrecondition)
	completed, err := clientA.CompleteTransfer(ctx, completion)
	if err != nil || completed.GetOwner() != "node-b" || completed.GetEpoch() != 2 || completed.GetState() != "leader" {
		t.Fatalf("completion must preserve the target lease: %v, %v", completed, err)
	}
	_, err = clientA.Renew(ctx, renewA)
	checkAuthorityCode(t, "old worker renewing a stale epoch", err, codes.FailedPrecondition)
	renewed, err := clientB.Renew(ctx, &regionv1.RenewRequest{NodeId: "node-b", Region: id, Epoch: 2, LeaseDurationMs: 10000})
	if err != nil || renewed.GetOwner() != "node-b" || renewed.GetEpoch() != 2 {
		t.Fatalf("target could not renew: %v, %v", renewed, err)
	}
}

func newAuthorityNode(t *testing.T, ctx context.Context, identity string) transport.Transport {
	t.Helper()
	node, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: identity, ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func newAuthorityClient(t *testing.T, node transport.Transport, address string) regionv1.RegionServiceClient {
	t.Helper()
	connection, err := authority.Dial(node, address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	return regionv1.NewRegionServiceClient(connection)
}

func checkAuthorityCode(t *testing.T, operation string, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("%s: got %v (%v), want %v", operation, got, err, want)
	}
}

func TestAuthorityRequiresTransport(t *testing.T) {
	if _, err := authority.NewListener(nil, nil); err == nil {
		t.Fatal("expected missing transport and membership error")
	}
	if _, err := authority.Dial(nil, "peer"); err == nil {
		t.Fatal("expected missing transport error")
	}
	if _, err := sidecar.NewAuthorityService(nil, nil); err == nil {
		t.Fatal("expected missing authority and membership error")
	}
	if _, err := authority.NewMembership(nil); err == nil {
		t.Fatal("expected empty allowlist error")
	}
}
