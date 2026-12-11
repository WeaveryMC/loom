package sidecar

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/checkpoint"
	"github.com/WeaveryMC/loom/internal/region"
	"github.com/WeaveryMC/loom/internal/transport"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type recordingRegionClient struct {
	regionv1.RegionServiceClient
	completions int
}

func (client *recordingRegionClient) CompleteTransfer(context.Context, *regionv1.TransferResponse, ...grpc.CallOption) (*regionv1.LeaseResponse, error) {
	client.completions++
	return &regionv1.LeaseResponse{Epoch: 2, Owner: "node-b", State: "leader"}, nil
}

func TestRegionProxyRequiresPlanBoundRestoreReceipt(t *testing.T) {
	ctx := context.Background()
	store, err := checkpoint.NewStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	upstream := &recordingRegionClient{}
	members := newProxyMembership(t, true)
	proxy, err := NewRegionProxy("node-a", upstream, store, members)
	if err != nil {
		t.Fatal(err)
	}
	regionID := region.ID{World: "minecraft:overworld", X: 2, Z: -3}
	metadata, err := store.Write(ctx, checkpoint.Metadata{
		FormatVersion: checkpoint.FormatVersion, Region: regionID, Epoch: 1, Source: "node-a", Target: "node-b",
	}, []byte("checkpoint"))
	if err != nil {
		t.Fatal(err)
	}
	request := &regionv1.TransferResponse{
		NodeId: "node-a", CheckpointId: metadata.ID,
		Transfer: &regionv1.Transfer{
			FormatVersion: region.FormatVersion, Epoch: 2, Source: "node-a", Target: "node-b",
			Authority: &regionv1.AuthorityTransfer{Region: regionToProto(regionID)},
		},
	}
	if _, err := proxy.CompleteTransfer(ctx, request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("completion without a target receipt returned %v", err)
	}
	if upstream.completions != 0 {
		t.Fatal("unconfirmed completion reached the shared authority")
	}
	query := checkpoint.Query{
		ID: metadata.ID, Source: metadata.Source, Target: metadata.Target, Region: metadata.Region, Epoch: metadata.Epoch, Checksum: metadata.Checksum,
	}
	if _, _, err := store.ConfirmRestored(ctx, query); err != nil {
		t.Fatal(err)
	}
	if _, err := proxy.CompleteTransfer(ctx, request); err != nil {
		t.Fatalf("confirmed completion was rejected: %v", err)
	}
	if upstream.completions != 1 {
		t.Fatalf("confirmed completion forwarded %d times", upstream.completions)
	}
	wrong := proto.Clone(request).(*regionv1.TransferResponse)
	wrong.Transfer.Target = "node-c"
	if _, err := proxy.CompleteTransfer(ctx, wrong); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("receipt was reused for a non-allowlisted plan target: %v", err)
	}
	if upstream.completions != 1 {
		t.Fatal("mismatched plan reached the shared authority")
	}
	restricted, err := NewRegionProxy("node-a", upstream, store, newProxyMembership(t, false))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restricted.CompleteTransfer(ctx, request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("completion succeeded after the target left the allowlist: %v", err)
	}
	if upstream.completions != 1 {
		t.Fatal("non-allowlisted completion reached the shared authority")
	}
	withoutID := proto.Clone(request).(*regionv1.TransferResponse)
	withoutID.CheckpointId = ""
	if _, err := proxy.CompleteTransfer(ctx, withoutID); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("legacy completion without checkpoint ID returned %v", err)
	}
}

func newProxyMembership(t *testing.T, includeTarget bool) *authority.Membership {
	t.Helper()
	workers := make(map[string]string)
	for _, nodeID := range []string{"node-a", "node-b"} {
		if nodeID == "node-b" && !includeTarget {
			continue
		}
		key, err := transport.LoadOrCreateIdentity(filepath.Join(t.TempDir(), nodeID+".key"))
		if err != nil {
			t.Fatal(err)
		}
		peerID, err := transport.NodeIDFromIdentity(key)
		if err != nil {
			t.Fatal(err)
		}
		workers[nodeID] = peerID
	}
	members, err := authority.NewMembership(workers)
	if err != nil {
		t.Fatal(err)
	}
	return members
}

func TestRegionProxyCompletionRequiresCheckpointStore(t *testing.T) {
	proxy, err := NewRegionProxy("node-a", &recordingRegionClient{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	request := &regionv1.TransferResponse{NodeId: "node-a"}
	if _, err := proxy.CompleteTransfer(context.Background(), request); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("completion without a checkpoint store returned %v", err)
	}
}
