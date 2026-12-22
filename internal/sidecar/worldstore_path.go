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
	observer *UpstreamObserver,
	tracker *authority.PathTracker,
	current *grpc.ClientConn,
	dial func() (*grpc.ClientConn, *authority.PathTracker, worldstorev1.WorldStoreServiceClient, error),
	interval, readyTimeout, grace, retryCooldown time.Duration,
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
	if retryCooldown <= 0 {
		retryCooldown = 30 * time.Second
	}
	if logf == nil {
		logf = log.Printf
	}
	currentTracker := tracker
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
		if err != nil || !shouldRebuildWorldStorePath(currentTracker.Path(), paths) {
			continue
		}
		logf("LOOM_SIDECAR_TRANSPORT event=path_switch_begin node=%s current=%s direct_available=true", proxy.nodeID, currentTracker.Path())
		next, nextTracker, client, err := dial()
		if err != nil {
			logf("LOOM_SIDECAR_TRANSPORT event=path_switch_failed node=%s error=%q", proxy.nodeID, err.Error())
			retryAfter = time.Now().Add(retryCooldown)
			continue
		}
		if nextTracker == nil || !waitForConnectionReady(ctx, next, readyTimeout) || nextTracker.Path() != "direct" {
			selected := "unknown"
			if nextTracker != nil {
				selected = nextTracker.Path()
			}
			logf("LOOM_SIDECAR_TRANSPORT event=path_switch_declined node=%s selected=%s direct_available=true", proxy.nodeID, selected)
			_ = next.Close()
			retryAfter = time.Now().Add(retryCooldown)
			continue
		}
		proxy.SetUpstream(client)
		if observer != nil {
			observer.SetSelectedPath(nextTracker.Path)
		}
		old := current
		current = next
		currentTracker = nextTracker
		logf("LOOM_SIDECAR_TRANSPORT event=path_switch_complete node=%s path=direct grace=%s", proxy.nodeID, grace)
		if observer != nil {
			observer.observePathChange()
		}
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
