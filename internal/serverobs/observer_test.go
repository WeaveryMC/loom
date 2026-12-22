package serverobs

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func TestObserverLogsStartEndPathAndSlowStack(t *testing.T) {
	var records bytes.Buffer
	observer := New("worldstore-data", 2*time.Millisecond, func(format string, args ...any) {
		_, _ = fmt.Fprintf(&records, format+"\n", args...)
	})
	interceptor := observer.UnaryInterceptor()
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(pathMetadataKey, "direct"))
	info := &grpc.UnaryServerInfo{FullMethod: "/loom/worldstore/0.2.0/CommitChunk"}
	_, err := interceptor(ctx, struct{}{}, info, func(context.Context, any) (any, error) {
		time.Sleep(20 * time.Millisecond)
		return struct{}{}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	text := records.String()
	for _, want := range []string{"LOOM_COORDINATOR_RPC event=start", "LOOM_COORDINATOR_RPC event=end", "path=direct", "server=worldstore-data", "LOOM_COORDINATOR_SLOW_STACK", "in_flight=true"} {
		if !strings.Contains(text, want) {
			t.Fatalf("logs missing %q: %s", want, text)
		}
	}
	if observer.Active() != 0 || observer.MaxActive() != 1 {
		t.Fatalf("active=%d max=%d", observer.Active(), observer.MaxActive())
	}
}
