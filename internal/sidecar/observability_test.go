package sidecar

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WeaveryMC/loom/internal/worldstore"
	playerv1 "github.com/WeaveryMC/loom/proto/loom/player/v1"
	regionv1 "github.com/WeaveryMC/loom/proto/loom/region/v1"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type blockingRegionClient struct {
	regionv1.RegionServiceClient
	calls atomic.Int32
}

func (client *blockingRegionClient) Acquire(ctx context.Context, _ *regionv1.AcquireRequest, _ ...grpc.CallOption) (*regionv1.LeaseResponse, error) {
	client.calls.Add(1)
	<-ctx.Done()
	return nil, status.FromContextError(ctx.Err()).Err()
}

type blockingWorldStoreClient struct {
	worldstorev1.WorldStoreServiceClient
	calls atomic.Int32
}

func (client *blockingWorldStoreClient) CommitBatch(ctx context.Context, _ *worldstorev1.CommitBatchRequest, _ ...grpc.CallOption) (*worldstorev1.CommitBatchResponse, error) {
	client.calls.Add(1)
	<-ctx.Done()
	return nil, status.FromContextError(ctx.Err()).Err()
}

type unusedPlayerSessionClient struct {
	playerv1.PlayerSessionServiceClient
}

func TestAuthorityProxyTimeoutDefaultsAndValidation(t *testing.T) {
	if DefaultAuthorityTimeout < 15*time.Second {
		t.Fatalf("default authority timeout = %s, must not undercut the 15s JVM acceptance deadline", DefaultAuthorityTimeout)
	}
	regionProxy, err := NewRegionProxy("node-a", &recordingRegionClient{}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if regionProxy.timeout != DefaultAuthorityTimeout || regionProxy.observer != nil {
		t.Fatalf("unexpected default region proxy: timeout=%s observer=%v", regionProxy.timeout, regionProxy.observer)
	}
	worldStoreProxy, err := NewWorldStoreProxy("node-a", &blockingWorldStoreClient{})
	if err != nil {
		t.Fatal(err)
	}
	if worldStoreProxy.timeout != DefaultAuthorityTimeout {
		t.Fatalf("unexpected default world-store timeout: %s", worldStoreProxy.timeout)
	}
	playerProxy, err := NewPlayerSessionProxy("node-a", &unusedPlayerSessionClient{})
	if err != nil {
		t.Fatal(err)
	}
	if playerProxy.timeout != DefaultAuthorityTimeout {
		t.Fatalf("unexpected default player-session timeout: %s", playerProxy.timeout)
	}
	for _, timeout := range []time.Duration{0, -time.Second} {
		if _, err := NewRegionProxy("node-a", &recordingRegionClient{}, nil, nil, WithAuthorityTimeout(timeout)); err == nil {
			t.Fatalf("region proxy accepted timeout %s", timeout)
		}
		if _, err := NewWorldStoreProxy("node-a", &blockingWorldStoreClient{}, WithAuthorityTimeout(timeout)); err == nil {
			t.Fatalf("world-store proxy accepted timeout %s", timeout)
		}
		if _, err := NewPlayerSessionProxy("node-a", &unusedPlayerSessionClient{}, WithAuthorityTimeout(timeout)); err == nil {
			t.Fatalf("player-session proxy accepted timeout %s", timeout)
		}
	}
}

func TestRegionProxyTimeoutAndObservability(t *testing.T) {
	var records bytes.Buffer
	logf := func(format string, args ...any) {
		_, _ = fmt.Fprintf(&records, format+"\n", args...)
	}
	observer := NewUpstreamObserver("node-a", 25*time.Millisecond, func() []string { return []string{"relay"} }, logf)
	client := &blockingRegionClient{}
	proxy, err := NewRegionProxy("node-a", client, nil, nil,
		WithAuthorityTimeout(25*time.Millisecond), WithUpstreamObserver(observer))
	if err != nil {
		t.Fatal(err)
	}
	if proxy.timeout != 25*time.Millisecond || observer.Timeout() != 25*time.Millisecond {
		t.Fatalf("timeout was not applied: proxy=%s observer=%s", proxy.timeout, observer.Timeout())
	}
	started := time.Now()
	_, err = proxy.Acquire(context.Background(), &regionv1.AcquireRequest{
		NodeId: "node-a", Region: &regionv1.Region{World: "minecraft:overworld", X: 12, Z: -34}, LeaseDurationMs: 1000,
	})
	elapsed := time.Since(started)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("Acquire timeout error = %v, want DeadlineExceeded", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("configured 25ms proxy timeout took %s", elapsed)
	}
	if client.calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", client.calls.Load())
	}
	text := records.String()
	for _, want := range []string{
		"LOOM_SIDECAR_AUTHORITY", "event=timeout", "operation=Region.Acquire", "node=node-a",
		"code=DeadlineExceeded", "timeout_ms=25", "paths=relay",
		"calls=1", "failures=1", "timeouts=1", "unavailable=0",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("observer log %q is missing %q", text, want)
		}
	}
}

func TestWorldStoreCommitBatchTimeoutAndObservability(t *testing.T) {
	var records bytes.Buffer
	logf := func(format string, args ...any) {
		_, _ = fmt.Fprintf(&records, format+"\n", args...)
	}
	observer := NewUpstreamObserver("node-a", 20*time.Millisecond, func() []string { return []string{"relay"} }, logf)
	client := &blockingWorldStoreClient{}
	proxy, err := NewWorldStoreProxy("node-a", client,
		WithAuthorityTimeout(20*time.Millisecond), WithUpstreamObserver(observer))
	if err != nil {
		t.Fatal(err)
	}
	region := &regionv1.Region{World: "minecraft:overworld", X: 12, Z: -34}
	request := &worldstorev1.CommitBatchRequest{
		NodeId: "node-a", Region: region, Epoch: 1,
		Entries: []*worldstorev1.CommitBatchEntry{{
			Chunk:       &worldstorev1.Chunk{Region: region, X: 12 << worldstore.RegionShift, Z: -34 << worldstore.RegionShift, Type: worldstorev1.ChunkType_CHUNK_DATA},
			OperationId: bytes.Repeat([]byte{1}, 16), Payload: []byte("x"),
		}},
	}
	started := time.Now()
	_, err = proxy.CommitBatch(context.Background(), request)
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("CommitBatch timeout error = %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("configured 20ms proxy timeout took %s", elapsed)
	}
	if client.calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", client.calls.Load())
	}
	text := records.String()
	for _, want := range []string{
		"LOOM_SIDECAR_AUTHORITY", "event=timeout", "operation=WorldStore.CommitBatch",
		"code=DeadlineExceeded", "timeout_ms=20", "paths=relay", "timeouts=1",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("observer log %q is missing %q", text, want)
		}
	}
}

func TestUpstreamObserverSlowAndRoutineErrors(t *testing.T) {
	var records bytes.Buffer
	logf := func(format string, args ...any) {
		_, _ = fmt.Fprintf(&records, format+"\n", args...)
	}
	observer := NewUpstreamObserver("node-a", 10*time.Millisecond, func() []string { return []string{"direct", "relay"} }, logf)
	observer.Observe("Region.Acquire", time.Now().Add(-20*time.Millisecond), nil)
	if text := records.String(); !strings.Contains(text, "event=slow") || !strings.Contains(text, "code=OK") ||
		!strings.Contains(text, "paths=direct,relay") || !strings.Contains(text, "slow=1") {
		t.Fatalf("unexpected slow log: %q", text)
	}
	records.Reset()
	observer.Observe("Region.Acquire", time.Now(), status.Error(codes.FailedPrecondition, "fenced"))
	if records.Len() != 0 {
		t.Fatalf("routine fencing rejection was logged: %q", records.String())
	}
	observer.Observe("Region.Acquire", time.Now(), status.Error(codes.Unavailable, "down"))
	if text := records.String(); !strings.Contains(text, "event=failure") || !strings.Contains(text, "code=Unavailable") ||
		!strings.Contains(text, "unavailable=1") || !strings.Contains(text, "failures=2") || !strings.Contains(text, "calls=3") {
		t.Fatalf("unexpected unavailable log: %q", text)
	}
}
