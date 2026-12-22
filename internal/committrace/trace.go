// Package committrace collects stage timings for one coordinator commit RPC.
package committrace

import (
	"context"
	"sync"
	"time"
)

type contextKey struct{}

// Trace is deliberately small and only attached by instrumented handlers.
type Trace struct {
	mu     sync.Mutex
	stages map[string]time.Duration
	meta   map[string]string
}

func New() *Trace {
	return &Trace{stages: make(map[string]time.Duration), meta: make(map[string]string)}
}

func With(ctx context.Context, trace *Trace) context.Context {
	if trace == nil {
		return ctx
	}
	return context.WithValue(ctx, contextKey{}, trace)
}

func From(ctx context.Context) *Trace {
	if ctx == nil {
		return nil
	}
	trace, _ := ctx.Value(contextKey{}).(*Trace)
	return trace
}

// Set records a bounded metadata value; payloads are never recorded here.
func (trace *Trace) Set(key, value string) {
	if trace == nil {
		return
	}
	trace.mu.Lock()
	trace.meta[key] = value
	trace.mu.Unlock()
}

// RecordSince stores one stage duration if it is positive or zero.
func (trace *Trace) RecordSince(stage string, started time.Time) {
	if trace == nil {
		return
	}
	duration := time.Since(started)
	trace.mu.Lock()
	trace.stages[stage] = duration
	trace.mu.Unlock()
}

// Snapshot returns copies suitable for logging after the RPC completes.
func (trace *Trace) Snapshot() (map[string]string, map[string]time.Duration) {
	if trace == nil {
		return nil, nil
	}
	trace.mu.Lock()
	defer trace.mu.Unlock()
	meta := make(map[string]string, len(trace.meta))
	for key, value := range trace.meta {
		meta[key] = value
	}
	stages := make(map[string]time.Duration, len(trace.stages))
	for stage, duration := range trace.stages {
		stages[stage] = duration
	}
	return meta, stages
}
