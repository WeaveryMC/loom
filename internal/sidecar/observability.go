package sidecar

import (
	"context"
	"errors"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DefaultAuthorityTimeout is the default per-RPC deadline for sidecar proxies
// forwarding to the shared coordinator authority. It intentionally exceeds the
// JVM default rpc-timeout-millis (2000ms) and the 15s M3 acceptance setting so
// the sidecar does not abort a still-relevant authority call before the JVM
// client boundary; 30s matches the other sidecar peer timeouts.
const DefaultAuthorityTimeout = 30 * time.Second

// ProxyOption configures a sidecar -> coordinator proxy. Existing callers that
// pass no options keep the default 30s timeout and no observer.
type ProxyOption func(*proxyOptions)

type proxyOptions struct {
	timeout  time.Duration
	observer *UpstreamObserver
}

// WithAuthorityTimeout overrides the per-RPC deadline for a sidecar proxy.
// The timeout must be positive. The old fixed value was 5s.
func WithAuthorityTimeout(timeout time.Duration) ProxyOption {
	return func(options *proxyOptions) {
		options.timeout = timeout
	}
}

// WithUpstreamObserver attaches minimal timeout/failure/slow-call observability
// to authority proxy calls.
func WithUpstreamObserver(observer *UpstreamObserver) ProxyOption {
	return func(options *proxyOptions) {
		options.observer = observer
	}
}

func resolveProxyOptions(options []ProxyOption) (proxyOptions, error) {
	resolved := proxyOptions{timeout: DefaultAuthorityTimeout}
	for _, option := range options {
		if option != nil {
			option(&resolved)
		}
	}
	if resolved.timeout <= 0 {
		return proxyOptions{}, errors.New("authority timeout must be positive")
	}
	return resolved, nil
}

// UpstreamObserver records minimal counters and emits structured log lines for
// sidecar -> coordinator authority calls. It never changes the gRPC protocol or
// payloads; connection paths are sampled only when an event is emitted.
type UpstreamObserver struct {
	nodeID          string
	timeout         time.Duration
	connectionPaths func() []string
	logf            func(string, ...any)
	slowThreshold   time.Duration

	calls            atomic.Uint64
	failures         atomic.Uint64
	timeouts         atomic.Uint64
	unavailable      atomic.Uint64
	slow             atomic.Uint64
	maxDurationNanos atomic.Int64
}

// NewUpstreamObserver creates an observer for one sidecar node and timeout.
// paths may be nil; logf may be nil to use log.Printf.
func NewUpstreamObserver(nodeID string, timeout time.Duration, paths func() []string, logf func(string, ...any)) *UpstreamObserver {
	if logf == nil {
		logf = log.Printf
	}
	if paths == nil {
		paths = func() []string { return nil }
	}
	if nodeID == "" {
		nodeID = "unknown"
	}
	threshold := timeout / 2
	if threshold > time.Second {
		threshold = time.Second
	}
	if threshold < time.Millisecond {
		threshold = time.Millisecond
	}
	return &UpstreamObserver{
		nodeID: nodeID, timeout: timeout, connectionPaths: paths, logf: logf, slowThreshold: threshold,
	}
}

// Timeout returns the configured upstream timeout.
func (observer *UpstreamObserver) Timeout() time.Duration {
	if observer == nil {
		return 0
	}
	return observer.timeout
}

// Observe records one upstream call. It logs timeouts, transport/internal
// failures, client cancellations, and slow successful calls with cumulative
// counters and the current connection path(s). Routine protocol rejections
// (for example FAILED_PRECONDITION/ABORTED fencing errors) are counted as
// failures but not logged to avoid noisy sidecar logs.
func (observer *UpstreamObserver) Observe(operation string, started time.Time, err error) {
	if observer == nil {
		return
	}
	duration := time.Since(started)
	observer.recordDuration(duration)
	observer.calls.Add(1)
	if err != nil {
		observer.failures.Add(1)
		code := status.Code(err)
		if errors.Is(err, context.DeadlineExceeded) {
			code = codes.DeadlineExceeded
		} else if errors.Is(err, context.Canceled) {
			code = codes.Canceled
		}
		timeout := code == codes.DeadlineExceeded
		if timeout {
			observer.timeouts.Add(1)
		}
		if code == codes.Unavailable {
			observer.unavailable.Add(1)
		}
		event := "failure"
		if timeout {
			event = "timeout"
		}
		if abnormalAuthorityCode(code) {
			observer.emit(event, operation, code, duration)
		}
		return
	}
	if duration >= observer.slowThreshold {
		observer.slow.Add(1)
		observer.emit("slow", operation, codes.OK, duration)
	}
}

func (observer *UpstreamObserver) recordDuration(duration time.Duration) {
	nanos := duration.Nanoseconds()
	for {
		current := observer.maxDurationNanos.Load()
		if nanos <= current || observer.maxDurationNanos.CompareAndSwap(current, nanos) {
			return
		}
	}
}

func abnormalAuthorityCode(code codes.Code) bool {
	switch code {
	case codes.DeadlineExceeded, codes.Unavailable, codes.Canceled, codes.Internal,
		codes.Unknown, codes.ResourceExhausted, codes.DataLoss:
		return true
	default:
		return false
	}
}

func (observer *UpstreamObserver) emit(event, operation string, code codes.Code, duration time.Duration) {
	paths := observer.connectionPaths()
	pathText := strings.Join(paths, ",")
	if pathText == "" {
		pathText = "none"
	}
	observer.logf("LOOM_SIDECAR_AUTHORITY event=%s operation=%s node=%s code=%s duration_ms=%d timeout_ms=%d paths=%s calls=%d failures=%d timeouts=%d unavailable=%d slow=%d max_ms=%d",
		event, operation, observer.nodeID, code.String(), duration.Milliseconds(), observer.timeout.Milliseconds(),
		pathText, observer.calls.Load(), observer.failures.Load(), observer.timeouts.Load(),
		observer.unavailable.Load(), observer.slow.Load(), time.Duration(observer.maxDurationNanos.Load()).Milliseconds())
}

// callUpstream applies the configured timeout and records observability around
// one proxy RPC.
func callUpstream[R any](ctx context.Context, timeout time.Duration, observer *UpstreamObserver, operation string, call func(context.Context) (R, error)) (R, error) {
	started := time.Now()
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	result, err := call(ctx)
	observer.Observe(operation, started, err)
	return result, err
}
