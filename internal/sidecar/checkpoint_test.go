package sidecar_test

import (
	"bytes"
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/checkpoint"
	"github.com/WeaveryMC/loom/internal/sidecar"
	"github.com/WeaveryMC/loom/internal/transport"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestCheckpointTransferOverAuthenticatedLibp2p(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p checkpoint integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	nodeA := newCheckpointNode(t, ctx, filepath.Join(directory, "a.key"))
	nodeB := newCheckpointNode(t, ctx, filepath.Join(directory, "b.key"))
	members, err := authority.NewMembership(map[string]string{"node-a": nodeA.NodeID(), "node-b": nodeB.NodeID()})
	if err != nil {
		t.Fatal(err)
	}
	storeA := newCheckpointStore(t, filepath.Join(directory, "store-a"))
	storeB := newCheckpointStore(t, filepath.Join(directory, "store-b"))
	localA, err := sidecar.NewLocalCheckpointService("node-a", storeA, members, nodeA)
	if err != nil {
		t.Fatal(err)
	}
	remoteA, err := sidecar.NewPeerCheckpointService("node-a", storeA, members, nodeA)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := authority.NewProtocolListener(nodeA, members, sidecar.CheckpointProtocol)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	regionv1.RegisterCheckpointServiceServer(server, remoteA)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)

	region := &regionv1.Region{World: "minecraft:overworld", X: 2, Z: -3}
	payload := bytes.Repeat([]byte{0x5a}, 5<<20) // Exceed grpc-go's default 4 MiB receive limit.
	metadata, err := localA.PutCheckpoint(ctx, &regionv1.PutCheckpointRequest{
		NodeId: "node-a", Region: region, Epoch: 1, TargetNodeId: "node-b", Payload: payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	if metadata.GetId() == "" || metadata.GetSourceNodeId() != "node-a" || metadata.GetTargetNodeId() != "node-b" {
		t.Fatalf("unexpected checkpoint metadata: %v", metadata)
	}
	if _, err := remoteA.PutCheckpoint(ctx, &regionv1.PutCheckpointRequest{NodeId: "node-a"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("remote write was not rejected: %v", err)
	}
	localB, err := sidecar.NewLocalCheckpointService("node-b", storeB, members, nodeB)
	if err != nil {
		t.Fatal(err)
	}
	receiptRequest := &regionv1.CheckpointReceiptRequest{
		NodeId: "node-b", CheckpointId: metadata.GetId(), SourceNodeId: "node-a", SourceAddress: nodeA.ListenAddresses()[0],
		TargetNodeId: "node-b", Region: region, Epoch: 1, Checksum: metadata.GetChecksum(),
	}
	if _, err := localB.ConfirmRestored(ctx, receiptRequest); status.Code(err) != codes.NotFound {
		t.Fatalf("target confirmed before fetching and verifying the payload: %v", err)
	}
	statusRequest := &regionv1.CheckpointReceiptRequest{
		NodeId: "node-a", CheckpointId: metadata.GetId(), SourceNodeId: "node-a", TargetNodeId: "node-b", Region: region, Epoch: 1,
	}
	if _, err := localA.CheckpointStatus(ctx, statusRequest); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("source observed an unconfirmed restore: %v", err)
	}
	forged := &regionv1.CheckpointReceiptRequest{
		NodeId: "node-a", CheckpointId: metadata.GetId(), SourceNodeId: "node-a", TargetNodeId: "node-b", Region: region, Epoch: 1,
	}
	if _, err := localA.ConfirmRestored(ctx, forged); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("source forged a target restore receipt: %v", err)
	}
	if _, err := remoteA.CheckpointStatus(ctx, statusRequest); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("remote checkpoint status was not rejected: %v", err)
	}
	request := &regionv1.GetCheckpointRequest{
		NodeId: "node-b", CheckpointId: metadata.GetId(), SourceNodeId: "node-a",
		SourceAddress: nodeA.ListenAddresses()[0], Region: region, Epoch: 1,
	}
	response, err := localB.GetCheckpoint(ctx, request)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(response.GetPayload(), payload) {
		t.Fatalf("unexpected checkpoint payload: got %d bytes", len(response.GetPayload()))
	}
	if response.GetMetadata().GetSourceNodeId() != "node-a" || response.GetMetadata().GetTargetNodeId() != "node-b" {
		t.Fatalf("unexpected fetched metadata: %v", response.GetMetadata())
	}
	missingChecksum := proto.Clone(receiptRequest).(*regionv1.CheckpointReceiptRequest)
	missingChecksum.Checksum = ""
	if _, err := localB.ConfirmRestored(ctx, missingChecksum); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("receipt without a payload checksum was accepted: %v", err)
	}
	wrongChecksum := proto.Clone(receiptRequest).(*regionv1.CheckpointReceiptRequest)
	wrongChecksum.Checksum = "0000000000000000000000000000000000000000000000000000000000000000"
	if _, err := localB.ConfirmRestored(ctx, wrongChecksum); status.Code(err) != codes.NotFound {
		t.Fatalf("receipt for different payload bytes was accepted: %v", err)
	}
	confirmed, err := localB.ConfirmRestored(ctx, receiptRequest)
	if err != nil {
		t.Fatal(err)
	}
	if !confirmed.GetRestored() || confirmed.GetRestoredAt() == nil {
		t.Fatalf("target receipt was not returned: %v", confirmed)
	}
	server.Stop()
	repeated, err := localB.ConfirmRestored(ctx, receiptRequest)
	if err != nil || !repeated.GetRestoredAt().AsTime().Equal(confirmed.GetRestoredAt().AsTime()) {
		t.Fatalf("receipt forwarding was not idempotent: %v %v", repeated, err)
	}
	sourceStatus, err := localA.CheckpointStatus(ctx, statusRequest)
	if err != nil || !sourceStatus.GetRestored() || !sourceStatus.GetRestoredAt().AsTime().Equal(confirmed.GetRestoredAt().AsTime()) {
		t.Fatalf("source did not persist the authenticated target receipt: %v %v", sourceStatus, err)
	}
	wrongTarget := &regionv1.CheckpointReceiptRequest{
		NodeId: "node-b", CheckpointId: metadata.GetId(), SourceNodeId: "node-a", TargetNodeId: "node-a", Region: region, Epoch: 1,
		Checksum: metadata.GetChecksum(),
	}
	if _, err := localB.ConfirmRestored(ctx, wrongTarget); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("wrong receipt target was accepted: %v", err)
	}
	request.SourceAddress = ""
	if _, err := localB.GetCheckpoint(ctx, request); err != nil {
		t.Fatalf("local checkpoint reread failed: %v", err)
	}
	request.SourceNodeId = "node-b"
	request.SourceAddress = nodeA.ListenAddresses()[0]
	if _, err := localB.GetCheckpoint(ctx, request); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("wrong source was not rejected: %v", err)
	}
}

func TestCheckpointRejectsUnknownPeer(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping libp2p checkpoint integration")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	directory := t.TempDir()
	nodeA := newCheckpointNode(t, ctx, filepath.Join(directory, "a.key"))
	nodeB := newCheckpointNode(t, ctx, filepath.Join(directory, "b.key"))
	nodeC := newCheckpointNode(t, ctx, filepath.Join(directory, "c.key"))
	members, err := authority.NewMembership(map[string]string{"node-a": nodeA.NodeID(), "node-b": nodeB.NodeID()})
	if err != nil {
		t.Fatal(err)
	}
	storeA := newCheckpointStore(t, filepath.Join(directory, "store-a"))
	localA, err := sidecar.NewLocalCheckpointService("node-a", storeA, members, nodeA)
	if err != nil {
		t.Fatal(err)
	}
	remoteA, err := sidecar.NewPeerCheckpointService("node-a", storeA, members, nodeA)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := authority.NewProtocolListener(nodeA, members, sidecar.CheckpointProtocol)
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	regionv1.RegisterCheckpointServiceServer(server, remoteA)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	region := &regionv1.Region{World: "minecraft:overworld", X: 2, Z: -3}
	metadata, err := localA.PutCheckpoint(ctx, &regionv1.PutCheckpointRequest{NodeId: "node-a", Region: region, Epoch: 1, TargetNodeId: "node-b", Payload: []byte("data")})
	if err != nil {
		t.Fatal(err)
	}
	storeC := newCheckpointStore(t, filepath.Join(directory, "store-c"))
	localC, err := sidecar.NewLocalCheckpointService("node-c", storeC, members, nodeC)
	if err != nil {
		t.Fatal(err)
	}
	_, err = localC.GetCheckpoint(ctx, &regionv1.GetCheckpointRequest{NodeId: "node-c", CheckpointId: metadata.GetId(), SourceNodeId: "node-a", SourceAddress: nodeA.ListenAddresses()[0], Region: region, Epoch: 1})
	if err == nil {
		t.Fatal("unknown checkpoint peer was allowed to fetch")
	}
}

func newCheckpointNode(t *testing.T, ctx context.Context, identity string) transport.Transport {
	t.Helper()
	node, err := transport.NewLibp2p(ctx, transport.Config{IdentityPath: identity, ListenAddresses: []string{"/ip4/127.0.0.1/udp/0/quic-v1"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func newCheckpointStore(t *testing.T, root string) *checkpoint.Store {
	t.Helper()
	store, err := checkpoint.NewStore(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}
