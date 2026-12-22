package gameingress

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/WeaveryMC/loom/internal/gametunnel"
	"github.com/WeaveryMC/loom/internal/transport"
)

func (server *Server) acceptLoop(routeID string, listener net.Listener) {
	for {
		connection, err := listener.Accept()
		if err != nil {
			if server.ctx != nil && server.ctx.Err() != nil {
				return
			}
			if errors.Is(err, net.ErrClosed) {
				return
			}
			server.logf("LOOM_GAME_INGRESS event=accept_error route=%s", routeID)
			if server.ctx != nil {
				select {
				case <-server.ctx.Done():
					return
				case <-time.After(50 * time.Millisecond):
				}
			}
			continue
		}
		server.mu.Lock()
		server.nextConn++
		key := server.nextConn
		server.activeConns[key] = connection
		server.mu.Unlock()
		go server.handlePlayer(routeID, key, connection)
	}
}

func (server *Server) handlePlayer(routeID string, activeKey uint64, connection net.Conn) {
	startedAt := server.now()
	connectionID := newConnectionID()
	remote := connection.RemoteAddr().String()
	remoteIP := hostOnly(connection.RemoteAddr())
	defer func() {
		server.mu.Lock()
		delete(server.activeConns, activeKey)
		server.mu.Unlock()
		_ = connection.Close()
	}()
	if tcpConnection, ok := connection.(*net.TCPConn); ok {
		_ = tcpConnection.SetNoDelay(true)
	}
	target, err := server.selectTarget(routeID, startedAt)
	if err != nil {
		server.logf("LOOM_GAME_INGRESS event=reject route=%s connection_id=%s remote=%s reason=route_unavailable detail=%q", routeID, connectionID, remote, err.Error())
		return
	}
	reservation, rejectReason := server.reserve(routeID, remoteIP, target.nodeID)
	if rejectReason != "" {
		server.logf("LOOM_GAME_INGRESS event=reject route=%s node=%s connection_id=%s remote=%s reason=%s", routeID, target.nodeID, connectionID, remote, rejectReason)
		return
	}
	defer reservation.release()
	server.logf("LOOM_GAME_INGRESS event=connection_start route=%s node=%s connection_id=%s remote=%s", routeID, target.nodeID, connectionID, remote)
	stream, err := server.openDataStream(target)
	if err != nil {
		server.logf("LOOM_GAME_INGRESS event=reject route=%s node=%s connection_id=%s remote=%s reason=stream_open_failed", routeID, target.nodeID, connectionID, remote)
		return
	}
	defer func() { _ = stream.Close() }()
	header := gametunnel.DataHeader{
		ProtocolVersion:  gametunnel.ProtocolVersion,
		RouteID:          routeID,
		NodeID:           target.nodeID,
		ConnectionID:     connectionID,
		ObservedAtMillis: server.now().UnixMilli(),
	}
	if err := server.writeDataHeader(stream, header); err != nil {
		server.logf("LOOM_GAME_INGRESS event=reject route=%s node=%s connection_id=%s remote=%s reason=header_write_failed", routeID, target.nodeID, connectionID, remote)
		_ = stream.Reset()
		return
	}
	bytesUp, bytesDown, copyErr := proxyBidirectional(connection, stream)
	reason := "eof"
	if copyErr != nil {
		reason = "copy_error"
	}
	server.logf("LOOM_GAME_INGRESS event=connection route=%s node=%s connection_id=%s remote=%s bytes_up=%d bytes_down=%d duration_ms=%d reason=%s",
		routeID, target.nodeID, connectionID, remote, bytesUp, bytesDown, server.now().Sub(startedAt).Milliseconds(), reason)
}

func (server *Server) openDataStream(target *routeTarget) (transport.Stream, error) {
	var lastErr error
	for _, peerAddress := range target.peerAddresses {
		ctx, cancel := context.WithTimeout(server.ctx, server.options.StreamOpenTimeout)
		stream, err := server.node.OpenStream(ctx, peerAddress, gametunnel.DataProtocol)
		cancel()
		if err == nil {
			return stream, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		lastErr = errors.New("no node addresses")
	}
	return nil, lastErr
}

func (server *Server) writeDataHeader(stream transport.Stream, header gametunnel.DataHeader) error {
	if peerStream, ok := stream.(transport.PeerStream); ok {
		if err := peerStream.SetWriteDeadline(server.now().Add(server.options.StreamOpenTimeout)); err != nil {
			return err
		}
		defer func() { _ = peerStream.SetWriteDeadline(time.Time{}) }()
	}
	return gametunnel.WriteJSONLine(stream, header, gametunnel.MaxDataHeaderBytes)
}

type connectionReservation struct {
	server  *Server
	routeID string
	ip      string
	nodeID  string
}

func (server *Server) reserve(routeID, ip, nodeID string) (*connectionReservation, string) {
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.options.MaxConnections > 0 && server.activeTotal >= server.options.MaxConnections {
		return nil, "max_connections"
	}
	if server.options.MaxConnectionsPerIP > 0 && server.activeByIP[ip] >= server.options.MaxConnectionsPerIP {
		return nil, "max_connections_per_ip"
	}
	if server.options.MaxConnectionsPerRoute > 0 && server.activeByRoute[routeID] >= server.options.MaxConnectionsPerRoute {
		return nil, "max_connections_per_route"
	}
	if server.options.MaxConnectionsPerNode > 0 && server.activeByNode[nodeID] >= server.options.MaxConnectionsPerNode {
		return nil, "max_connections_per_node"
	}
	server.activeTotal++
	server.activeByIP[ip]++
	server.activeByRoute[routeID]++
	server.activeByNode[nodeID]++
	return &connectionReservation{server: server, routeID: routeID, ip: ip, nodeID: nodeID}, ""
}

func (reservation *connectionReservation) release() {
	server := reservation.server
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.activeTotal > 0 {
		server.activeTotal--
	}
	decrementCount(server.activeByIP, reservation.ip)
	decrementCount(server.activeByRoute, reservation.routeID)
	decrementCount(server.activeByNode, reservation.nodeID)
}

func decrementCount(counts map[string]int, key string) {
	if counts[key] > 1 {
		counts[key]--
		return
	}
	delete(counts, key)
}

func hostOnly(address net.Addr) string {
	if address == nil {
		return ""
	}
	host, _, err := net.SplitHostPort(address.String())
	if err != nil {
		return address.String()
	}
	return host
}

type closeWriter interface {
	CloseWrite() error
}

type copyResult struct {
	direction string
	bytes     int64
	err       error
}

// proxyBidirectional copies raw TCP in both directions and preserves half-close:
// an EOF from one side calls CloseWrite on the other while the reverse copy
// continues. Any copy error aborts both sides.
func proxyBidirectional(player net.Conn, stream transport.Stream) (int64, int64, error) {
	var (
		abortOnce sync.Once
		abort     = func() {
			abortOnce.Do(func() {
				_ = player.Close()
				_ = stream.Reset()
			})
		}
		results = make(chan copyResult, 2)
	)
	go func() {
		written, err := io.Copy(stream, player)
		if err == nil {
			err = stream.CloseWrite()
		}
		results <- copyResult{direction: "up", bytes: written, err: err}
		if err != nil {
			abort()
		}
	}()
	go func() {
		written, err := io.Copy(player, stream)
		if err == nil {
			if closeWriter, ok := player.(closeWriter); ok {
				err = closeWriter.CloseWrite()
			} else {
				err = player.Close()
			}
		}
		results <- copyResult{direction: "down", bytes: written, err: err}
		if err != nil {
			abort()
		}
	}()
	var bytesUp, bytesDown int64
	var firstErr error
	for index := 0; index < 2; index++ {
		result := <-results
		if result.direction == "up" {
			bytesUp = result.bytes
		} else {
			bytesDown = result.bytes
		}
		if result.err != nil && firstErr == nil {
			firstErr = fmt.Errorf("%s copy: %w", result.direction, result.err)
		}
	}
	return bytesUp, bytesDown, firstErr
}
