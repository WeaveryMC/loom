package sidecar

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestUpstreamObserverSelectedPathAndRPC(t *testing.T) {
	var records bytes.Buffer
	observer := NewUpstreamObserver("node-a", time.Second, func() []string { return []string{"direct", "relay"} }, func(format string, args ...any) {
		_, _ = fmt.Fprintf(&records, format+"\n", args...)
	})
	observer.SetSelectedPath(func() string { return "direct" })
	if _, err := callUpstream(context.Background(), time.Second, observer, "WorldStore.CommitChunk", func(context.Context) (int, error) {
		return 1, nil
	}); err != nil {
		t.Fatal(err)
	}
	text := records.String()
	for _, want := range []string{"LOOM_SIDECAR_TRANSPORT event=path_change", "current=direct", "LOOM_SIDECAR_RPC event=end", "path=direct", "max_active=1"} {
		if !strings.Contains(text, want) {
			t.Fatalf("logs missing %q: %s", want, text)
		}
	}
}

func TestUpstreamObserverTracksActiveCalls(t *testing.T) {
	observer := NewUpstreamObserver("node-a", time.Second, nil, func(string, ...any) {})
	start := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})
	go func() {
		start <- struct{}{}
		_, _ = callUpstream(context.Background(), time.Second, observer, "WorldStore.CommitChunk", func(context.Context) (int, error) {
			<-release
			return 1, nil
		})
		done <- struct{}{}
	}()
	go func() {
		start <- struct{}{}
		_, _ = callUpstream(context.Background(), time.Second, observer, "WorldStore.CommitChunk", func(context.Context) (int, error) {
			<-release
			return 1, nil
		})
		done <- struct{}{}
	}()
	<-start
	<-start
	deadline := time.Now().Add(time.Second)
	for observer.maxActive.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	close(release)
	<-done
	<-done
	if got := observer.maxActive.Load(); got != 2 {
		t.Fatalf("max_active = %d, want 2", got)
	}
	if got := observer.active.Load(); got != 0 {
		t.Fatalf("active = %d, want 0", got)
	}
}
