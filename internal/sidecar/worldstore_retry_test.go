package sidecar

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type retryChunkClient struct {
	worldstorev1.WorldStoreServiceClient
	calls      int
	err        error
	failAlways bool
	onFirst    func()
}

func (client *retryChunkClient) CommitChunk(_ context.Context, _ *worldstorev1.CommitChunkRequest, _ ...grpc.CallOption) (*worldstorev1.ChunkReceipt, error) {
	client.calls++
	if client.calls == 1 && client.onFirst != nil {
		client.onFirst()
	}
	if client.err != nil && (client.failAlways || client.calls == 1) {
		return nil, client.err
	}
	return &worldstorev1.ChunkReceipt{}, nil
}

type successChunkClient struct {
	worldstorev1.WorldStoreServiceClient
	calls int
}

func (client *successChunkClient) CommitChunk(_ context.Context, _ *worldstorev1.CommitChunkRequest, _ ...grpc.CallOption) (*worldstorev1.ChunkReceipt, error) {
	client.calls++
	return &worldstorev1.ChunkReceipt{}, nil
}

func chunkRequest() *worldstorev1.CommitChunkRequest {
	region := &regionv1.Region{World: "minecraft:overworld", X: 0, Z: 0}
	return &worldstorev1.CommitChunkRequest{
		NodeId: "node-a", Chunk: &worldstorev1.Chunk{Region: region, X: 0, Z: 0, Type: worldstorev1.ChunkType_CHUNK_DATA},
		Epoch: 1, OperationId: bytes.Repeat([]byte{7}, 16), Payload: []byte("payload"),
	}
}

func TestCommitChunkRetriesUnavailableWithSameRequest(t *testing.T) {
	client := &retryChunkClient{err: status.Error(codes.Unavailable, "transport closed")}
	proxy, err := NewWorldStoreProxy("node-a", client, WithAuthorityTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	request := chunkRequest()
	if _, err := proxy.CommitChunk(context.Background(), request); err != nil {
		t.Fatalf("CommitChunk returned %v", err)
	}
	if client.calls != 2 {
		t.Fatalf("CommitChunk calls = %d, want 2 (same operation ID retry)", client.calls)
	}
}

func TestCommitCircuitDoesNotOpenOnDeadlineOrCanceled(t *testing.T) {
	for _, code := range []codes.Code{codes.DeadlineExceeded, codes.Canceled} {
		client := &retryChunkClient{err: status.Error(code, "caller deadline"), failAlways: true}
		proxy, err := NewWorldStoreProxy("node-a", client, WithAuthorityTimeout(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			if _, err := proxy.CommitChunk(context.Background(), chunkRequest()); err == nil {
				t.Fatalf("CommitChunk succeeded with %s upstream", code)
			}
		}
		if client.calls != 2 {
			t.Fatalf("%s opened the circuit: upstream calls = %d, want 2", code, client.calls)
		}
	}
}

func TestCommitChunkRetryUsesSwappedUpstream(t *testing.T) {
	newClient := &successChunkClient{}
	oldClient := &retryChunkClient{err: status.Error(codes.Unavailable, "old path closed")}
	var proxy *WorldStoreProxy
	oldClient.onFirst = func() { proxy.SetUpstream(newClient) }
	var err error
	proxy, err = NewWorldStoreProxy("node-a", oldClient, WithAuthorityTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := proxy.CommitChunk(context.Background(), chunkRequest()); err != nil {
		t.Fatalf("CommitChunk returned %v", err)
	}
	if oldClient.calls != 1 || newClient.calls != 1 {
		t.Fatalf("calls old=%d new=%d, want old=1 new=1", oldClient.calls, newClient.calls)
	}
}

func TestCommitChunkDoesNotRetryCanceled(t *testing.T) {
	client := &retryChunkClient{err: status.Error(codes.Canceled, "parent deadline")}
	proxy, err := NewWorldStoreProxy("node-a", client, WithAuthorityTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = proxy.CommitChunk(context.Background(), chunkRequest())
	if client.calls != 1 {
		t.Fatalf("CommitChunk calls = %d, want 1 for canceled parent", client.calls)
	}
}

func TestCommitCircuitFailsFastAfterTransportFailure(t *testing.T) {
	client := &retryChunkClient{err: status.Error(codes.Unavailable, "transport closed"), failAlways: true}
	proxy, err := NewWorldStoreProxy("node-a", client, WithAuthorityTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := proxy.CommitChunk(context.Background(), chunkRequest()); err == nil {
			t.Fatal("CommitChunk succeeded with always-unavailable upstream")
		}
	}
	if client.calls != 2 {
		t.Fatalf("upstream calls = %d, want 2 (first call's retry only; second call must fail fast)", client.calls)
	}
}

func TestCommitChunkUnknownResultCanRetrySameOperation(t *testing.T) {
	client := &retryChunkClient{err: errors.New("not used")}
	client.err = status.Error(codes.Unavailable, "ambiguous transport failure")
	proxy, err := NewWorldStoreProxy("node-a", client, WithAuthorityTimeout(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	// The same operation ID is safe because the authority's idempotency scope
	// is (Region, Writer, OperationID); a committed first attempt returns its
	// original receipt on retry.
	if _, err := proxy.CommitChunk(context.Background(), chunkRequest()); err != nil {
		t.Fatalf("CommitChunk returned %v", err)
	}
	if client.calls != 2 {
		t.Fatalf("CommitChunk calls = %d, want 2", client.calls)
	}
}
