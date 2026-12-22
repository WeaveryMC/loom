// Package serverobs provides lightweight structured observability for the
// coordinator's loopback/libp2p gRPC servers.
package serverobs

import (
	"context"
	"log"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const pathMetadataKey = "x-loom-connection-path"

// Observer logs start/end for every unary RPC and dumps all-goroutine stacks
// when a call exceeds SlowThreshold. It adds no locks to the RPC hot path.
type Observer struct {
	server        string
	slowThreshold time.Duration
	logf          func(string, ...any)
	logMu         sync.Mutex
	active        atomic.Int64
	maxActive     atomic.Int64
}

func (observer *Observer) logLine(format string, args ...any) {
	observer.logMu.Lock()
	observer.logf(format, args...)
	observer.logMu.Unlock()
}

func New(server string, slowThreshold time.Duration, logf func(string, ...any)) *Observer {
	if server == "" {
		server = "grpc"
	}
	if slowThreshold <= 0 {
		slowThreshold = 5 * time.Second
	}
	if logf == nil {
		logf = log.Printf
	}
	return &Observer{server: server, slowThreshold: slowThreshold, logf: logf}
}

// Active returns the current in-flight unary handler count.
func (observer *Observer) Active() int64 { return observer.active.Load() }

// MaxActive returns the high-water mark since startup.
func (observer *Observer) MaxActive() int64 { return observer.maxActive.Load() }

func (observer *Observer) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, request any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		active := observer.active.Add(1)
		for {
			maximum := observer.maxActive.Load()
			if active <= maximum || observer.maxActive.CompareAndSwap(maximum, active) {
				break
			}
		}
		path, caller := requestPath(ctx)
		started := time.Now()
		observer.logLine("LOOM_COORDINATOR_RPC event=start server=%s method=%s peer=%s path=%s active=%d max_active=%d",
			observer.server, info.FullMethod, caller, path, active, observer.maxActive.Load())
		done := make(chan struct{})
		var closeOnce sync.Once
		closeDone := func() { closeOnce.Do(func() { close(done) }) }
		defer closeDone()
		go func() {
			timer := time.NewTimer(observer.slowThreshold)
			defer timer.Stop()
			select {
			case <-done:
				return
			case <-timer.C:
				buffer := make([]byte, 512<<10)
				n := runtime.Stack(buffer, true)
				observer.logLine("LOOM_COORDINATOR_SLOW_STACK server=%s method=%s peer=%s path=%s in_flight=true elapsed_ms=%d threshold_ms=%d stack=%s",
					observer.server, info.FullMethod, caller, path, time.Since(started).Milliseconds(), observer.slowThreshold.Milliseconds(),
					strings.TrimSpace(string(buffer[:n])))
			}
		}()
		response, err := handler(ctx, request)
		closeDone()
		duration := time.Since(started)
		remaining := observer.active.Add(-1)
		code := codes.OK
		if err != nil {
			code = status.Code(err)
		}
		observer.logLine("LOOM_COORDINATOR_RPC event=end server=%s method=%s peer=%s path=%s code=%s duration_ms=%d active=%d max_active=%d",
			observer.server, info.FullMethod, caller, path, code.String(), duration.Milliseconds(), remaining, observer.maxActive.Load())
		return response, err
	}
}

func requestPath(ctx context.Context) (string, string) {
	path := "unknown"
	if incoming, ok := metadata.FromIncomingContext(ctx); ok {
		if values := incoming.Get(pathMetadataKey); len(values) > 0 && values[0] != "" {
			path = values[0]
		}
	}
	caller := "unknown"
	if remote, ok := peer.FromContext(ctx); ok && remote.Addr != nil {
		caller = remote.Addr.String()
	}
	return path, caller
}
