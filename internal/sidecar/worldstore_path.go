package sidecar

import (
	"context"
	"log"
	"time"

	"github.com/WeaveryMC/loom/internal/authority"
	"github.com/WeaveryMC/loom/internal/transport"
	worldstorev1 "github.com/WeaveryMC/loom/proto/loom/worldstore/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

// shouldRebuildWorldStorePath reports whether a new data connection should be
// opened to prefer an available direct path over the current relay path.
func shouldRebuildWorldStorePath(current string, paths []string) bool {
	if current == "direct" {
		return false
	}
	for _, path := range paths {
		if path == "direct" {
			return true
		}
	}
	return false
}

func waitForConnectionReady(ctx context.Context, connection *grpc.ClientConn, timeout time.Duration) bool {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	connection.Connect()
	for {
		state := connection.GetState()
		if state == connectivity.Ready {
			return true
		}
		if !connection.WaitForStateChange(waitCtx, state) {
			return false
		}
	}
}

// MaintainWorldStorePath performs make-before-break path migration for one
// WorldStore data connection. When the transport reports a direct peer
// connection while the current gRPC connection is on relay (or unknown), it
// opens a fresh connection, waits for it to become ready, and swaps the proxy's
// upstream only if that connection actually selected direct. The old connection
// is kept for in-flight RPCs until grace expires.
//
// Keepalive/reconnect itself is handled by gRPC; this loop only prefers a
// healthy direct path when the swarm offers one.
func MaintainWorldStorePath(
	ctx context.Context,
	node transport.Transport,
	address string,
	proxy *WorldStoreProxy,
	tracker *authority.PathTracker,
	current *grpc.ClientConn,
	dial func() (*grpc.ClientConn, worldstorev1.WorldStoreServiceClient, error),
	interval, readyTimeout, grace time.Duration,
	logf func(string, ...any),
) {
	if node == nil || proxy == nil || tracker == nil || current == nil || dial == nil {
		return
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}
	if readyTimeout <= 0 {
		readyTimeout = 5 * time.Second
	}
	if grace <= 0 {
		grace = 60 * time.Second
	}
	if logf == nil {
		logf = log.Printf
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var retryAfter time.Time
	defer func() {
		if current != nil {
			_ = current.Close()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if time.Now().Before(retryAfter) {
			continue
		}
		paths, err := node.ConnectionPaths(address)
		if err != nil || !shouldRebuildWorldStorePath(tracker.Path(), paths) {
			continue
		}
		logf("LOOM_SIDECAR_TRANSPORT event=path_switch_begin node=%s current=%s direct_available=true", proxy.nodeID, tracker.Path())
		next, client, err := dial()
		if err != nil {
			logf("LOOM_SIDECAR_TRANSPORT event=path_switch_failed node=%s error=%q", proxy.nodeID, err.Error())
			retryAfter = time.Now().Add(30 * time.Second)
			continue
		}
		if !waitForConnectionReady(ctx, next, readyTimeout) || tracker.Path() != "direct" {
			logf("LOOM_SIDECAR_TRANSPORT event=path_switch_declined node=%s selected=%s direct_available=true", proxy.nodeID, tracker.Path())
			_ = next.Close()
			retryAfter = time.Now().Add(30 * time.Second)
			continue
		}
		proxy.SetUpstream(client)
		old := current
		current = next
		logf("LOOM_SIDECAR_TRANSPORT event=path_switch_complete node=%s path=direct grace=%s", proxy.nodeID, grace)
		go func(retired *grpc.ClientConn) {
			timer := time.NewTimer(grace)
			defer timer.Stop()
			select {
			case <-ctx.Done():
			case <-timer.C:
			}
			_ = retired.Close()
		}(old)
	}
}
